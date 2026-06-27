package proksy

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/scholzj/go-kafka-protocol/api/apiversions"
	"github.com/scholzj/go-kafka-protocol/messages"
	"github.com/scholzj/go-kafka-protocol/protocol"
)

// harness wires a client <-> engine <-> broker pair of in-memory pipes and runs the engine's Proxy
// in the background. The returned conns are the test's "client" and "broker" ends.
type harness struct {
	client net.Conn
	broker net.Conn
	cancel context.CancelFunc
	done   chan struct{}
}

func newHarness(t *testing.T, e *Engine) *harness {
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
	for _, c := range []net.Conn{clientTest, brokerTest} {
		_ = c.SetDeadline(deadline)
	}

	h := &harness{client: clientTest, broker: brokerTest, cancel: cancel, done: done}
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
	return h
}

// apiVersionsRequestBytes frames an ApiVersions (key 18) v3 request with an opaque body. The engine
// treats the body as opaque on pass-through, so its exact contents do not matter here.
func apiVersionsRequestBytes(t *testing.T, correlationID int32, body []byte) []byte {
	t.Helper()
	clientID := "proksy-test"
	req := protocol.Request{
		RequestHeader: protocol.RequestHeader{
			ApiKey:        messages.ApiVersions,
			ApiVersion:    3,
			CorrelationId: correlationID,
			ClientId:      &clientID,
		},
		Body: bytes.NewBuffer(body),
	}
	var buf bytes.Buffer
	if err := req.Write(&buf); err != nil {
		t.Fatalf("frame request: %v", err)
	}
	return buf.Bytes()
}

// apiVersionsResponseBytes builds a real, decodable ApiVersions v3 response.
func apiVersionsResponseBytes(t *testing.T, correlationID int32, errorCode int16) []byte {
	t.Helper()
	resp := &apiversions.ApiVersionsResponse{
		ApiVersion: 3,
		ErrorCode:  errorCode,
		ApiKeys: &[]apiversions.ApiVersionsResponseApiKey{
			{ApiKey: messages.ApiVersions, MinVersion: 0, MaxVersion: 3},
		},
	}
	var body bytes.Buffer
	if err := resp.Write(&body); err != nil {
		t.Fatalf("encode response body: %v", err)
	}
	out := protocol.Response{
		ResponseHeader: protocol.ResponseHeader{
			ApiKey:        messages.ApiVersions,
			ApiVersion:    3,
			CorrelationId: correlationID,
		},
		Body: &body,
	}
	var buf bytes.Buffer
	if err := out.Write(&buf); err != nil {
		t.Fatalf("frame response: %v", err)
	}
	return buf.Bytes()
}

// decodeApiVersionsResponse parses framed response bytes (ApiVersions header is always v0, so the
// frame is just size + correlationId + body) back into a struct.
func decodeApiVersionsResponse(t *testing.T, frame []byte) *apiversions.ApiVersionsResponse {
	t.Helper()
	r := bytes.NewReader(frame)
	size, err := protocol.ReadInt32(r)
	if err != nil {
		t.Fatalf("read size: %v", err)
	}
	body := io.LimitReader(r, int64(size))
	if _, err := protocol.ReadInt32(body); err != nil { // correlationId
		t.Fatalf("read correlationId: %v", err)
	}
	bodyBuf := &bytes.Buffer{}
	if _, err := io.Copy(bodyBuf, body); err != nil {
		t.Fatalf("read body: %v", err)
	}
	resp := &apiversions.ApiVersionsResponse{}
	wire := protocol.Response{
		ResponseHeader: protocol.ResponseHeader{ApiKey: messages.ApiVersions, ApiVersion: 3},
		Body:           bodyBuf,
	}
	if err := resp.Read(&wire); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	return resp
}

func TestPassThroughIsByteIdentical(t *testing.T) {
	e := NewEngine()

	reqBytes := apiVersionsRequestBytes(t, 7, []byte{0x00, 0xAB, 0xCD})
	respBytes := apiVersionsResponseBytes(t, 7, 0)

	h := newHarness(t, e)

	// Client sends a request; broker should receive the exact same bytes.
	go func() { _, _ = h.client.Write(reqBytes) }()
	gotReq := make([]byte, len(reqBytes))
	if _, err := io.ReadFull(h.broker, gotReq); err != nil {
		t.Fatalf("broker read request: %v", err)
	}
	if !bytes.Equal(gotReq, reqBytes) {
		t.Errorf("forwarded request not byte-identical:\n got %x\nwant %x", gotReq, reqBytes)
	}

	// Broker replies; client should receive the exact same bytes.
	go func() { _, _ = h.broker.Write(respBytes) }()
	gotResp := make([]byte, len(respBytes))
	if _, err := io.ReadFull(h.client, gotResp); err != nil {
		t.Fatalf("client read response: %v", err)
	}
	if !bytes.Equal(gotResp, respBytes) {
		t.Errorf("forwarded response not byte-identical:\n got %x\nwant %x", gotResp, respBytes)
	}
}

func TestResponseFilterModifiesBody(t *testing.T) {
	const wantErr int16 = 42
	e := NewEngine(OnResponseOf(messages.ApiVersions,
		func(ctx *Context, r *apiversions.ApiVersionsResponse) (Action, error) {
			r.ErrorCode = wantErr
			return Pass, nil
		}))

	h := newHarness(t, e)

	// Send a request first so the engine records the correlation needed to decode the response.
	reqBytes := apiVersionsRequestBytes(t, 11, nil)
	go func() { _, _ = h.client.Write(reqBytes) }()
	if _, err := io.ReadFull(h.broker, make([]byte, len(reqBytes))); err != nil {
		t.Fatalf("broker read request: %v", err)
	}

	// Broker replies with ErrorCode 0; the filter should rewrite it.
	go func() { _, _ = h.broker.Write(apiVersionsResponseBytes(t, 11, 0)) }()

	frame := readFrame(t, h.client)
	got := decodeApiVersionsResponse(t, frame)
	if got.ErrorCode != wantErr {
		t.Errorf("ErrorCode = %d, want %d (filter did not modify the forwarded body)", got.ErrorCode, wantErr)
	}
}

func TestRequestDropIsNotForwardedAndDoesNotLeak(t *testing.T) {
	ctxCh := make(chan *Context, 1)
	e := NewEngine(RequestFilterFunc(func(ctx *Context, msg *RequestMessage) (Action, error) {
		select {
		case ctxCh <- ctx:
		default:
		}
		return Drop, nil
	}))

	h := newHarness(t, e)

	// Send a request that the only filter drops.
	go func() { _, _ = h.client.Write(apiVersionsRequestBytes(t, 1, nil)) }()

	// Wait until the filter has actually run (handing us the connection's Context safely).
	captured := <-ctxCh

	// The broker must not receive the dropped request.
	_ = h.broker.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if n, err := h.broker.Read(make([]byte, 16)); err == nil {
		t.Fatalf("broker unexpectedly received %d bytes for a dropped request", n)
	}
	// And the drop must not leave a dangling correlation entry (Store.Set runs only on forward).
	if got := captured.Store.Len(); got != 0 {
		t.Errorf("dropped request leaked a correlation entry: Store.Len() = %d", got)
	}
}

func TestResponseCloseTearsDownConnection(t *testing.T) {
	e := NewEngine(ResponseFilterFunc(func(ctx *Context, msg *ResponseMessage) (Action, error) {
		return Close, nil
	}))

	h := newHarness(t, e)

	reqBytes := apiVersionsRequestBytes(t, 5, nil)
	go func() { _, _ = h.client.Write(reqBytes) }()
	if _, err := io.ReadFull(h.broker, make([]byte, len(reqBytes))); err != nil {
		t.Fatalf("broker read request: %v", err)
	}

	go func() { _, _ = h.broker.Write(apiVersionsResponseBytes(t, 5, 0)) }()

	// After Close, the engine tears down: the client side should hit EOF rather than a response.
	_ = h.client.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := h.client.Read(make([]byte, 16)); err == nil {
		t.Error("expected client connection to be closed after Close action")
	}
}

// readFrame reads one length-prefixed Kafka frame (4-byte size + payload) from c.
func readFrame(t *testing.T, c net.Conn) []byte {
	t.Helper()
	sizeBuf := make([]byte, 4)
	if _, err := io.ReadFull(c, sizeBuf); err != nil {
		t.Fatalf("read frame size: %v", err)
	}
	size := int(sizeBuf[0])<<24 | int(sizeBuf[1])<<16 | int(sizeBuf[2])<<8 | int(sizeBuf[3])
	payload := make([]byte, size)
	if _, err := io.ReadFull(c, payload); err != nil {
		t.Fatalf("read frame payload: %v", err)
	}
	return append(sizeBuf, payload...)
}
