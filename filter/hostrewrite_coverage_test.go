package filter_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/scholzj/go-kafka-protocol/api/describecluster"
	"github.com/scholzj/go-kafka-protocol/api/fetch"
	"github.com/scholzj/go-kafka-protocol/api/findcoordinator"
	"github.com/scholzj/go-kafka-protocol/api/metadata"
	"github.com/scholzj/go-kafka-protocol/api/produce"
	"github.com/scholzj/go-kafka-protocol/api/shareacknowledge"
	"github.com/scholzj/go-kafka-protocol/api/sharefetch"
	"github.com/scholzj/go-kafka-protocol/apis"
	"github.com/scholzj/go-kafka-protocol/messages"
	"github.com/scholzj/go-kafka-protocol/protocol"
	"github.com/scholzj/proksy"
	"github.com/scholzj/proksy/filter"
)

// localhostResolver maps node 1 -> localhost:19092 and leaves every other node unmapped.
func localhostResolver(nodeID int32) (string, int32, bool) {
	if nodeID == 1 {
		return "localhost", 19092, true
	}
	return "", 0, false
}

// genericRequestBytes frames an opaque request for the given API key/version. HostRewrite is a
// response filter, so the request body is never decoded; it exists only to populate the engine's
// correlation store with {apiKey, version} so the response can be decoded back.
func genericRequestBytes(t *testing.T, apiKey, version int16, correlationID int32) []byte {
	t.Helper()
	clientID := "test"
	req := protocol.Request{
		RequestHeader: protocol.RequestHeader{
			ApiKey:        apiKey,
			ApiVersion:    version,
			CorrelationId: correlationID,
			ClientId:      &clientID,
		},
		Body: bytes.NewBuffer([]byte{0x00}),
	}
	var buf bytes.Buffer
	if err := req.Write(&buf); err != nil {
		t.Fatalf("frame request: %v", err)
	}
	return buf.Bytes()
}

// frameResponseBody encodes a typed response body and frames it as a wire response.
func frameResponseBody(t *testing.T, apiKey, version int16, correlationID int32, body protocol.ResponseBody) []byte {
	t.Helper()
	var bodyBuf bytes.Buffer
	if err := body.Write(&bodyBuf); err != nil {
		t.Fatalf("encode response body: %v", err)
	}
	out := protocol.Response{
		ResponseHeader: protocol.ResponseHeader{ApiKey: apiKey, ApiVersion: version, CorrelationId: correlationID},
		Body:           &bodyBuf,
	}
	var buf bytes.Buffer
	if err := out.Write(&buf); err != nil {
		t.Fatalf("frame response: %v", err)
	}
	return buf.Bytes()
}

// readClientFrame reads one length-prefixed frame from the client side of the harness.
func readClientFrame(t *testing.T, c io.Reader) []byte {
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

// roundTrip drives a request/response pair of the given API through the harness and returns the raw
// framed bytes the client receives, plus the body decoded into the codec's typed struct.
func roundTrip(t *testing.T, e *proksy.Engine, apiKey, version int16, correlationID int32, respBody protocol.ResponseBody) ([]byte, protocol.ResponseBody) {
	t.Helper()
	h := newTestHarness(t, e)

	req := genericRequestBytes(t, apiKey, version, correlationID)
	go func() { _, _ = h.client.Write(req) }()
	if _, err := io.ReadFull(h.broker, make([]byte, len(req))); err != nil {
		t.Fatalf("broker read request: %v", err)
	}

	respBytes := frameResponseBody(t, apiKey, version, correlationID, respBody)
	go func() { _, _ = h.broker.Write(respBytes) }()

	frame := readClientFrame(t, h.client)

	// Decode the body the client received: strip size + correlationId + (flexible) header tags.
	r := bytes.NewReader(frame[4:])
	if _, err := protocol.ReadInt32(r); err != nil {
		t.Fatalf("read correlationId: %v", err)
	}
	if apis.ResponseHeaderVersion(apiKey, version) >= 1 {
		if _, err := protocol.ReadRawTaggedFields(r); err != nil {
			t.Fatalf("read header tagged fields: %v", err)
		}
	}
	bodyBuf := &bytes.Buffer{}
	if _, err := io.Copy(bodyBuf, r); err != nil {
		t.Fatalf("read body: %v", err)
	}
	decoded, ok := messages.NewResponseBody(apiKey)
	if !ok {
		t.Fatalf("no response body for api %d", apiKey)
	}
	wire := protocol.Response{ResponseHeader: protocol.ResponseHeader{ApiKey: apiKey, ApiVersion: version}, Body: bodyBuf}
	if err := decoded.Read(&wire); err != nil {
		t.Fatalf("decode response body: %v", err)
	}
	return frame, decoded
}

func ptr(s string) *string { return &s }

func TestHostRewriteFindCoordinatorV3SingleHost(t *testing.T) {
	const version int16 = 3
	e := proksy.NewEngine(filter.HostRewrite(localhostResolver))
	body := &findcoordinator.FindCoordinatorResponse{
		ApiVersion: version, NodeId: 1, Host: ptr("internal.svc"), Port: 9092, ErrorMessage: ptr(""),
	}
	_, decoded := roundTrip(t, e, messages.FindCoordinator, version, 1, body)
	got := decoded.(*findcoordinator.FindCoordinatorResponse)
	if got.Host == nil || *got.Host != "localhost" || got.Port != 19092 {
		t.Errorf("FindCoordinator v3 host = %v:%d, want localhost:19092", got.Host, got.Port)
	}
}

func TestHostRewriteFindCoordinatorV4Coordinators(t *testing.T) {
	const version int16 = 4
	e := proksy.NewEngine(filter.HostRewrite(localhostResolver))
	body := &findcoordinator.FindCoordinatorResponse{
		ApiVersion: version,
		Coordinators: &[]findcoordinator.FindCoordinatorResponseCoordinator{
			{Key: ptr("group-1"), NodeId: 1, Host: ptr("internal.svc"), Port: 9092, ErrorMessage: ptr("")},
		},
	}
	_, decoded := roundTrip(t, e, messages.FindCoordinator, version, 1, body)
	got := decoded.(*findcoordinator.FindCoordinatorResponse)
	c := (*got.Coordinators)[0]
	if c.Host == nil || *c.Host != "localhost" || c.Port != 19092 {
		t.Errorf("FindCoordinator v4 coordinator host = %v:%d, want localhost:19092", c.Host, c.Port)
	}
}

func TestHostRewriteDescribeClusterBrokers(t *testing.T) {
	const version int16 = 1
	e := proksy.NewEngine(filter.HostRewrite(localhostResolver))
	body := &describecluster.DescribeClusterResponse{
		ApiVersion:   version,
		ClusterId:    ptr("test-cluster"),
		EndpointType: 1, // brokers
		Brokers: &[]describecluster.DescribeClusterResponseBroker{
			{BrokerId: 1, Host: ptr("internal.svc"), Port: 9092},
		},
	}
	_, decoded := roundTrip(t, e, messages.DescribeCluster, version, 1, body)
	got := decoded.(*describecluster.DescribeClusterResponse)
	b := (*got.Brokers)[0]
	if b.Host == nil || *b.Host != "localhost" || b.Port != 19092 {
		t.Errorf("DescribeCluster broker host = %v:%d, want localhost:19092", b.Host, b.Port)
	}
}

func TestHostRewriteDescribeClusterControllerEndpointUnchanged(t *testing.T) {
	const version int16 = 1
	e := proksy.NewEngine(filter.HostRewrite(localhostResolver))
	body := &describecluster.DescribeClusterResponse{
		ApiVersion:   version,
		ClusterId:    ptr("test-cluster"),
		EndpointType: 2, // controllers: must be left alone
		Brokers: &[]describecluster.DescribeClusterResponseBroker{
			{BrokerId: 1, Host: ptr("internal.svc"), Port: 9092},
		},
	}
	_, decoded := roundTrip(t, e, messages.DescribeCluster, version, 1, body)
	got := decoded.(*describecluster.DescribeClusterResponse)
	b := (*got.Brokers)[0]
	if b.Host == nil || *b.Host != "internal.svc" || b.Port != 9092 {
		t.Errorf("controller endpoint should be unchanged, got %v:%d", b.Host, b.Port)
	}
}

func TestHostRewriteProduceNodeEndpoints(t *testing.T) {
	const version int16 = 12
	e := proksy.NewEngine(filter.HostRewrite(localhostResolver))
	body := &produce.ProduceResponse{
		ApiVersion: version,
		Responses:  &[]produce.ProduceResponseResponse{},
		NodeEndpoints: &[]produce.ProduceResponseNodeEndpoint{
			{NodeId: 1, Host: ptr("internal.svc"), Port: 9092},
		},
	}
	_, decoded := roundTrip(t, e, messages.Produce, version, 1, body)
	got := decoded.(*produce.ProduceResponse)
	ep := (*got.NodeEndpoints)[0]
	if ep.Host == nil || *ep.Host != "localhost" || ep.Port != 19092 {
		t.Errorf("Produce NodeEndpoint host = %v:%d, want localhost:19092", ep.Host, ep.Port)
	}
}

func TestHostRewriteFetchNodeEndpoints(t *testing.T) {
	const version int16 = 17
	e := proksy.NewEngine(filter.HostRewrite(localhostResolver))
	body := &fetch.FetchResponse{
		ApiVersion: version,
		Responses:  &[]fetch.FetchResponseResponse{},
		NodeEndpoints: &[]fetch.FetchResponseNodeEndpoint{
			{NodeId: 1, Host: ptr("internal.svc"), Port: 9092},
		},
	}
	_, decoded := roundTrip(t, e, messages.Fetch, version, 1, body)
	got := decoded.(*fetch.FetchResponse)
	ep := (*got.NodeEndpoints)[0]
	if ep.Host == nil || *ep.Host != "localhost" || ep.Port != 19092 {
		t.Errorf("Fetch NodeEndpoint host = %v:%d, want localhost:19092", ep.Host, ep.Port)
	}
}

func TestHostRewriteShareFetchNodeEndpoints(t *testing.T) {
	const version int16 = 1
	e := proksy.NewEngine(filter.HostRewrite(localhostResolver))
	body := &sharefetch.ShareFetchResponse{
		ApiVersion: version,
		Responses:  &[]sharefetch.ShareFetchResponseResponse{},
		NodeEndpoints: &[]sharefetch.ShareFetchResponseNodeEndpoint{
			{NodeId: 1, Host: ptr("internal.svc"), Port: 9092},
		},
	}
	_, decoded := roundTrip(t, e, messages.ShareFetch, version, 1, body)
	got := decoded.(*sharefetch.ShareFetchResponse)
	ep := (*got.NodeEndpoints)[0]
	if ep.Host == nil || *ep.Host != "localhost" || ep.Port != 19092 {
		t.Errorf("ShareFetch NodeEndpoint host = %v:%d, want localhost:19092", ep.Host, ep.Port)
	}
}

func TestHostRewriteShareAcknowledgeNodeEndpoints(t *testing.T) {
	const version int16 = 1
	e := proksy.NewEngine(filter.HostRewrite(localhostResolver))
	body := &shareacknowledge.ShareAcknowledgeResponse{
		ApiVersion: version,
		Responses:  &[]shareacknowledge.ShareAcknowledgeResponseResponse{},
		NodeEndpoints: &[]shareacknowledge.ShareAcknowledgeResponseNodeEndpoint{
			{NodeId: 1, Host: ptr("internal.svc"), Port: 9092},
		},
	}
	_, decoded := roundTrip(t, e, messages.ShareAcknowledge, version, 1, body)
	got := decoded.(*shareacknowledge.ShareAcknowledgeResponse)
	ep := (*got.NodeEndpoints)[0]
	if ep.Host == nil || *ep.Host != "localhost" || ep.Port != 19092 {
		t.Errorf("ShareAcknowledge NodeEndpoint host = %v:%d, want localhost:19092", ep.Host, ep.Port)
	}
}

func TestHostRewriteSentinelNodeIdSkipped(t *testing.T) {
	const version int16 = 12
	// A resolver that would rewrite any node it is asked about. A sentinel (negative) node ID must
	// never be passed to it, so its address must come through unchanged.
	resolveCalled := false
	e := proksy.NewEngine(filter.HostRewrite(func(int32) (string, int32, bool) {
		resolveCalled = true
		return "localhost", 19092, true
	}))
	body := &produce.ProduceResponse{
		ApiVersion: version,
		Responses:  &[]produce.ProduceResponseResponse{},
		NodeEndpoints: &[]produce.ProduceResponseNodeEndpoint{
			{NodeId: -1, Host: ptr("internal.svc"), Port: 9092},
		},
	}
	_, decoded := roundTrip(t, e, messages.Produce, version, 1, body)
	got := decoded.(*produce.ProduceResponse)
	ep := (*got.NodeEndpoints)[0]
	if ep.Host == nil || *ep.Host != "internal.svc" || ep.Port != 9092 {
		t.Errorf("sentinel node endpoint should be unchanged, got %v:%d", ep.Host, ep.Port)
	}
	if resolveCalled {
		t.Error("resolver must not be called for a sentinel (negative) node ID")
	}
}

func TestHostRewriteNoChangeIsByteIdentical(t *testing.T) {
	const version int16 = 1
	// Nothing maps, so the filter must forward the response byte-for-byte unchanged.
	e := proksy.NewEngine(filter.HostRewrite(func(int32) (string, int32, bool) {
		return "", 0, false
	}))

	h := newTestHarness(t, e)

	req := genericRequestBytes(t, messages.Metadata, version, 1)
	go func() { _, _ = h.client.Write(req) }()
	if _, err := io.ReadFull(h.broker, make([]byte, len(req))); err != nil {
		t.Fatalf("broker read request: %v", err)
	}

	want := metadataResponseBytes(t, 1, version, []metadata.MetadataResponseBroker{
		{NodeId: 7, Host: ptr("internal.svc"), Port: 9092},
	})
	go func() { _, _ = h.broker.Write(want) }()

	got := readClientFrame(t, h.client)
	if !bytes.Equal(got, want) {
		t.Errorf("unmapped response not byte-identical:\n got %x\nwant %x", got, want)
	}
}

func TestHostRewriteDecodeFailureFailsOpen(t *testing.T) {
	const version int16 = 1
	e := proksy.NewEngine(filter.HostRewrite(localhostResolver))

	h := newTestHarness(t, e)

	req := genericRequestBytes(t, messages.Metadata, version, 1)
	go func() { _, _ = h.client.Write(req) }()
	if _, err := io.ReadFull(h.broker, make([]byte, len(req))); err != nil {
		t.Fatalf("broker read request: %v", err)
	}

	// A Metadata frame whose body is garbage: the filter cannot decode it and must forward it raw
	// rather than tearing the connection down.
	garbage := &bytes.Buffer{}
	garbage.Write([]byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF})
	out := protocol.Response{
		ResponseHeader: protocol.ResponseHeader{ApiKey: messages.Metadata, ApiVersion: version, CorrelationId: 1},
		Body:           garbage,
	}
	var buf bytes.Buffer
	if err := out.Write(&buf); err != nil {
		t.Fatalf("frame response: %v", err)
	}
	want := buf.Bytes()
	go func() { _, _ = h.broker.Write(want) }()

	got := readClientFrame(t, h.client)
	if !bytes.Equal(got, want) {
		t.Errorf("undecodable response should fail open byte-identical:\n got %x\nwant %x", got, want)
	}
}
