package filter_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/scholzj/go-kafka-protocol/api/metadata"
	"github.com/scholzj/go-kafka-protocol/messages"
	"github.com/scholzj/go-kafka-protocol/protocol"
	"github.com/scholzj/proksy"
	"github.com/scholzj/proksy/filter"
)

// testHarness wires client <-> engine <-> broker over in-memory pipes.
type testHarness struct {
	client net.Conn
	broker net.Conn
}

func newTestHarness(t *testing.T, e *proksy.Engine) *testHarness {
	t.Helper()
	clientConn, clientTest := net.Pipe()
	brokerConn, brokerTest := net.Pipe()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = e.Proxy(ctx, clientConn, brokerConn)
		close(done)
	}()

	deadline := time.Now().Add(5 * time.Second)
	_ = clientTest.SetDeadline(deadline)
	_ = brokerTest.SetDeadline(deadline)

	t.Cleanup(func() {
		cancel()
		_ = clientTest.Close()
		_ = brokerTest.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("Proxy did not return after cancel")
		}
	})
	return &testHarness{client: clientTest, broker: brokerTest}
}

func metadataRequestBytes(t *testing.T, correlationID int32, version int16) []byte {
	t.Helper()
	clientID := "test"
	req := protocol.Request{
		RequestHeader: protocol.RequestHeader{
			ApiKey:        messages.Metadata,
			ApiVersion:    version,
			CorrelationId: correlationID,
			ClientId:      &clientID,
		},
		Body: bytes.NewBuffer([]byte{0x00}),
	}
	var buf bytes.Buffer
	if err := req.Write(&buf); err != nil {
		t.Fatalf("frame metadata request: %v", err)
	}
	return buf.Bytes()
}

func metadataResponseBytes(t *testing.T, correlationID int32, version int16, brokers []metadata.MetadataResponseBroker) []byte {
	t.Helper()
	bs := brokers
	resp := &metadata.MetadataResponse{
		ApiVersion:   version,
		Brokers:      &bs,
		ControllerId: 1,
		Topics:       &[]metadata.MetadataResponseTopic{},
	}
	var body bytes.Buffer
	if err := resp.Write(&body); err != nil {
		t.Fatalf("encode metadata response body: %v", err)
	}
	out := protocol.Response{
		ResponseHeader: protocol.ResponseHeader{ApiKey: messages.Metadata, ApiVersion: version, CorrelationId: correlationID},
		Body:           &body,
	}
	var buf bytes.Buffer
	if err := out.Write(&buf); err != nil {
		t.Fatalf("frame metadata response: %v", err)
	}
	return buf.Bytes()
}

func decodeMetadataResponse(t *testing.T, c net.Conn, version int16) *metadata.MetadataResponse {
	t.Helper()
	sizeBuf := make([]byte, 4)
	if _, err := io.ReadFull(c, sizeBuf); err != nil {
		t.Fatalf("read response size: %v", err)
	}
	size := int(sizeBuf[0])<<24 | int(sizeBuf[1])<<16 | int(sizeBuf[2])<<8 | int(sizeBuf[3])
	payload := make([]byte, size)
	if _, err := io.ReadFull(c, payload); err != nil {
		t.Fatalf("read response payload: %v", err)
	}
	r := bytes.NewReader(payload)
	if _, err := protocol.ReadInt32(r); err != nil { // correlationId
		t.Fatalf("read correlationId: %v", err)
	}
	bodyBuf := &bytes.Buffer{}
	if _, err := io.Copy(bodyBuf, r); err != nil {
		t.Fatalf("read body: %v", err)
	}
	resp := &metadata.MetadataResponse{}
	wire := protocol.Response{
		ResponseHeader: protocol.ResponseHeader{ApiKey: messages.Metadata, ApiVersion: version},
		Body:           bodyBuf,
	}
	if err := resp.Read(&wire); err != nil {
		t.Fatalf("decode metadata response: %v", err)
	}
	return resp
}

func TestHostRewriteRewritesMetadataBrokers(t *testing.T) {
	const version int16 = 1

	// Resolver maps node 1 -> localhost:19092 and leaves any other node unmapped.
	e := proksy.NewEngine(filter.HostRewrite(func(nodeID int32) (string, int32, bool) {
		if nodeID == 1 {
			return "localhost", 19092, true
		}
		return "", 0, false
	}))

	h := newTestHarness(t, e)

	// Drive the request so the engine records the correlation it needs to decode the response.
	req := metadataRequestBytes(t, 100, version)
	go func() { _, _ = h.client.Write(req) }()
	if _, err := io.ReadFull(h.broker, make([]byte, len(req))); err != nil {
		t.Fatalf("broker read request: %v", err)
	}

	internal := "internal-broker.svc"
	go func() {
		_, _ = h.broker.Write(metadataResponseBytes(t, 100, version, []metadata.MetadataResponseBroker{
			{NodeId: 1, Host: &internal, Port: 9092},
		}))
	}()

	got := decodeMetadataResponse(t, h.client, version)
	if got.Brokers == nil || len(*got.Brokers) != 1 {
		t.Fatalf("expected 1 broker, got %+v", got.Brokers)
	}
	b := (*got.Brokers)[0]
	if b.Host == nil || *b.Host != "localhost" {
		t.Errorf("broker Host = %v, want localhost", b.Host)
	}
	if b.Port != 19092 {
		t.Errorf("broker Port = %d, want 19092", b.Port)
	}
}

func TestHostRewriteLeavesUnmappedNodeUnchanged(t *testing.T) {
	const version int16 = 1

	// Resolver maps nothing, so the advertised address must be forwarded unchanged.
	e := proksy.NewEngine(filter.HostRewrite(func(int32) (string, int32, bool) {
		return "", 0, false
	}))

	h := newTestHarness(t, e)

	req := metadataRequestBytes(t, 1, version)
	go func() { _, _ = h.client.Write(req) }()
	if _, err := io.ReadFull(h.broker, make([]byte, len(req))); err != nil {
		t.Fatalf("broker read request: %v", err)
	}

	internal := "internal-broker.svc"
	go func() {
		_, _ = h.broker.Write(metadataResponseBytes(t, 1, version, []metadata.MetadataResponseBroker{
			{NodeId: 7, Host: &internal, Port: 9092},
		}))
	}()

	got := decodeMetadataResponse(t, h.client, version)
	b := (*got.Brokers)[0]
	if b.Host == nil || *b.Host != internal || b.Port != 9092 {
		t.Errorf("unmapped broker should be unchanged, got %v:%d", b.Host, b.Port)
	}
}
