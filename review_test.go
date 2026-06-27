package proksy

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/scholzj/go-kafka-protocol/messages"
	"github.com/scholzj/go-kafka-protocol/protocol"
)

// metadataV12RequestBytes frames a flexible (v12) Metadata request with an opaque body. No filter
// decodes the body on pass-through, so its contents are irrelevant; the point is to populate the
// correlation store with {Metadata, 12} so a flexible response can be decoded back.
func metadataV12RequestBytes(t *testing.T, correlationID int32) []byte {
	t.Helper()
	clientID := "proksy-test"
	req := protocol.Request{
		RequestHeader: protocol.RequestHeader{
			ApiKey:        messages.Metadata,
			ApiVersion:    12,
			CorrelationId: correlationID,
			ClientId:      &clientID,
		},
		Body: bytes.NewBuffer([]byte{0x01, 0x00}),
	}
	var buf bytes.Buffer
	if err := req.Write(&buf); err != nil {
		t.Fatalf("frame metadata request: %v", err)
	}
	return buf.Bytes()
}

// TestFlexibleResponseHeaderTagsPreserved verifies that a flexible response carrying header tagged
// fields round-trips byte-identically: the engine must preserve and re-emit RawTaggedFields rather
// than dropping them. (Metadata v9+ uses a v1 response header, which carries tagged fields.)
func TestFlexibleResponseHeaderTagsPreserved(t *testing.T) {
	e := NewEngine() // no filters: pure pass-through

	h := newHarness(t, e)

	const cid int32 = 77
	req := metadataV12RequestBytes(t, cid)
	go func() { _, _ = h.client.Write(req) }()
	if _, err := io.ReadFull(h.broker, make([]byte, len(req))); err != nil {
		t.Fatalf("broker read request: %v", err)
	}

	// A flexible response with a non-empty header tagged field and an opaque body.
	resp := protocol.Response{
		ResponseHeader: protocol.ResponseHeader{
			ApiKey:          messages.Metadata,
			ApiVersion:      12,
			CorrelationId:   cid,
			RawTaggedFields: []protocol.TaggedField{{Tag: 7, Field: []byte{0xDE, 0xAD}}},
		},
		Body: bytes.NewBuffer([]byte{0xAA, 0xBB, 0xCC}),
	}
	var respBytes bytes.Buffer
	if err := resp.Write(&respBytes); err != nil {
		t.Fatalf("frame response: %v", err)
	}
	want := respBytes.Bytes()

	go func() { _, _ = h.broker.Write(want) }()
	got := readFrame(t, h.client)
	if !bytes.Equal(got, want) {
		t.Errorf("flexible response not byte-identical (header tagged fields dropped?):\n got %x\nwant %x", got, want)
	}
}

// TestReadFrameBytesRejectsTruncation checks that a frame whose declared size exceeds the bytes
// actually delivered is reported as an error instead of being accepted as a valid shorter frame.
func TestReadFrameBytesRejectsTruncation(t *testing.T) {
	// Size prefix says 100 bytes, but only 10 follow.
	data := append([]byte{0, 0, 0, 100}, make([]byte, 10)...)
	if _, err := readFrameBytes(bytes.NewReader(data), 0); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("truncated frame: got err %v, want io.ErrUnexpectedEOF", err)
	}
}

// TestReadFrameBytesEnforcesMaxSize checks the configurable frame-size cap rejects an oversized
// declared length before allocating, while a frame at the limit is still accepted.
func TestReadFrameBytesEnforcesMaxSize(t *testing.T) {
	oversized := []byte{0, 0, 0, 10} // declares 10 bytes
	if _, err := readFrameBytes(bytes.NewReader(oversized), 5); err == nil || !strings.Contains(err.Error(), "exceeds configured limit") {
		t.Errorf("oversized frame: got err %v, want a limit error", err)
	}

	// A frame exactly at the limit is fine.
	atLimit := []byte{0, 0, 0, 4, 0xAA, 0xBB, 0xCC, 0xDD}
	framed, err := readFrameBytes(bytes.NewReader(atLimit), 4)
	if err != nil {
		t.Fatalf("frame at limit rejected: %v", err)
	}
	if !bytes.Equal(framed, atLimit) {
		t.Errorf("frame at limit corrupted: got %x want %x", framed, atLimit)
	}
}

// TestReadResponseRejectsTruncatedFrame checks the response path surfaces a truncated frame rather
// than re-framing a short body as a valid response.
func TestReadResponseRejectsTruncatedFrame(t *testing.T) {
	store := NewCorrelationStore()
	store.Set(1, protocol.RequestHeader{ApiKey: messages.ApiVersions, ApiVersion: 3})
	// Declares 50 bytes, delivers 4.
	data := append([]byte{0, 0, 0, 50}, 0, 0, 0, 1)
	if _, err := readResponse(bytes.NewReader(data), store, 0); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("truncated response: got err %v, want io.ErrUnexpectedEOF", err)
	}
}

// TestDuplicateCorrelationIdIsRejected checks that a second in-flight request reusing a correlation
// ID tears the connection down instead of silently overwriting the stored header.
func TestDuplicateCorrelationIdIsRejected(t *testing.T) {
	errCh := make(chan error, 1)
	e := NewEngine().WithErrorHandler(func(ctx *Context, dir Direction, err error) {
		select {
		case errCh <- err:
		default:
		}
	})

	h := newHarness(t, e)

	// Drain forwarded requests so synchronous pipe writes do not block; never reply.
	go func() { _, _ = io.Copy(io.Discard, h.broker) }()

	go func() {
		_, _ = h.client.Write(apiVersionsRequestBytes(t, 9, nil))
		_, _ = h.client.Write(apiVersionsRequestBytes(t, 9, nil))
	}()

	select {
	case err := <-errCh:
		if !strings.Contains(err.Error(), "duplicate in-flight correlationId") {
			t.Errorf("expected a duplicate-correlation error, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected duplicate correlation ID to close the connection")
	}
}

// TestUnsupportedAPIVersionFailsToDecode checks Decode refuses to decode a version outside the
// codec's supported range (so typed filters fail open and forward raw rather than dropping fields a
// newer version may carry).
func TestUnsupportedAPIVersionFailsToDecode(t *testing.T) {
	_, max, ok := messages.VersionRange(messages.ApiVersions)
	if !ok {
		t.Fatal("ApiVersions has no version range")
	}
	clientID := "x"
	req := &protocol.Request{
		RequestHeader: protocol.RequestHeader{ApiKey: messages.ApiVersions, ApiVersion: max + 1, CorrelationId: 1, ClientId: &clientID},
		Body:          bytes.NewBuffer(nil),
	}
	msg := newRequestMessage(req)
	if _, err := msg.Decode(); !errors.Is(err, ErrUnsupportedAPIVersion) {
		t.Errorf("Decode of version %d: got err %v, want ErrUnsupportedAPIVersion", max+1, err)
	}
}

type panicInterest struct{}

func (panicInterest) InterestedAPIKeys() []int16                          { panic("boom-interest") }
func (panicInterest) OnRequest(*Context, *RequestMessage) (Action, error) { return Pass, nil }

// TestInterestedAPIKeysPanicRecovered checks a panic in InterestedAPIKeys closes only the connection
// (with an error), rather than crashing the process.
func TestInterestedAPIKeysPanicRecovered(t *testing.T) {
	errCh := make(chan error, 1)
	e := NewEngine(panicInterest{}).WithErrorHandler(func(ctx *Context, dir Direction, err error) {
		select {
		case errCh <- err:
		default:
		}
	})

	h := newHarness(t, e)
	go func() { _, _ = h.client.Write(apiVersionsRequestBytes(t, 1, nil)) }()

	select {
	case err := <-errCh:
		if !strings.Contains(err.Error(), "InterestedAPIKeys panicked") {
			t.Errorf("expected an InterestedAPIKeys panic error, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected the panicking InterestedAPIKeys to surface an error")
	}
}

type panicOnOpen struct{}

func (panicOnOpen) OnConnOpen(*Context)  { panic("boom-open") }
func (panicOnOpen) OnConnClose(*Context) {}

// TestConnAwarePanicClosesConnection checks a panic in OnConnOpen does not crash the process and
// closes only that connection: the proxy never starts forwarding and the connection is torn down.
func TestConnAwarePanicClosesConnection(t *testing.T) {
	errCh := make(chan error, 1)
	e := NewEngine(panicOnOpen{}).WithErrorHandler(func(ctx *Context, dir Direction, err error) {
		select {
		case errCh <- err:
		default:
		}
	})
	h := newHarness(t, e)

	select {
	case err := <-errCh:
		if !strings.Contains(err.Error(), "OnConnOpen panicked") {
			t.Errorf("expected an OnConnOpen panic error, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected the OnConnOpen panic to surface an error")
	}

	// The connection must be torn down (and the process must not have crashed to reach here).
	_ = h.client.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := h.client.Read(make([]byte, 16)); err == nil {
		t.Error("expected connection to be closed after OnConnOpen panic")
	}
}

// TestErrorHandlerPanicRecovered checks that a panic inside the user error handler does not crash
// the process; the connection is still torn down.
func TestErrorHandlerPanicRecovered(t *testing.T) {
	e := NewEngine(RequestFilterFunc(func(ctx *Context, msg *RequestMessage) (Action, error) {
		return Close, errors.New("filter error")
	})).WithErrorHandler(func(ctx *Context, dir Direction, err error) {
		panic("boom-handler")
	})

	h := newHarness(t, e)
	go func() { _, _ = h.client.Write(apiVersionsRequestBytes(t, 1, nil)) }()

	// The connection must be torn down (and the process must not have crashed to get here).
	_ = h.client.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := h.client.Read(make([]byte, 16)); err == nil {
		t.Error("expected connection to be closed after error-handler panic")
	}
}
