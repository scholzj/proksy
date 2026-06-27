package proksy

import (
	"io"
	"strings"
	"testing"
	"time"
)

func TestFilterPanicIsRecoveredAndClosesConnection(t *testing.T) {
	errCh := make(chan error, 1)
	e := NewEngine(RequestFilterFunc(func(ctx *Context, msg *RequestMessage) (Action, error) {
		panic("boom")
	})).WithErrorHandler(func(ctx *Context, dir Direction, err error) {
		select {
		case errCh <- err:
		default:
		}
	})

	h := newHarness(t, e)

	go func() { _, _ = h.client.Write(apiVersionsRequestBytes(t, 1, nil)) }()

	// The panic must be turned into a connection error (not a process crash).
	select {
	case err := <-errCh:
		if !strings.Contains(err.Error(), "panicked") {
			t.Errorf("expected a panic error, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected the panicking filter to surface an error")
	}

	// And the connection must be torn down.
	_ = h.client.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := h.client.Read(make([]byte, 16)); err == nil {
		t.Error("expected connection to be closed after a filter panic")
	}
}

func TestResponseFilterPanicIsRecoveredAndClosesConnection(t *testing.T) {
	errCh := make(chan error, 1)
	e := NewEngine(ResponseFilterFunc(func(ctx *Context, msg *ResponseMessage) (Action, error) {
		panic("boom")
	})).WithErrorHandler(func(ctx *Context, dir Direction, err error) {
		select {
		case errCh <- err:
		default:
		}
	})

	h := newHarness(t, e)

	// Send a request first so the engine records the correlation needed to decode the response.
	reqBytes := apiVersionsRequestBytes(t, 1, nil)
	go func() { _, _ = h.client.Write(reqBytes) }()
	if _, err := io.ReadFull(h.broker, make([]byte, len(reqBytes))); err != nil {
		t.Fatalf("broker read request: %v", err)
	}

	// Broker replies; the response filter panics on it.
	go func() { _, _ = h.broker.Write(apiVersionsResponseBytes(t, 1, 0)) }()

	select {
	case err := <-errCh:
		if !strings.Contains(err.Error(), "panicked") {
			t.Errorf("expected a panic error, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected the panicking response filter to surface an error")
	}

	// And the connection must be torn down.
	_ = h.client.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := h.client.Read(make([]byte, 16)); err == nil {
		t.Error("expected connection to be closed after a response filter panic")
	}
}

func TestMaxPendingRequestsClosesConnection(t *testing.T) {
	errCh := make(chan error, 1)
	e := NewEngine().
		WithMaxPendingRequests(2).
		WithErrorHandler(func(ctx *Context, dir Direction, err error) {
			select {
			case errCh <- err:
			default:
			}
		})

	h := newHarness(t, e)

	// Drain whatever the engine forwards so synchronous pipe writes don't block, but never send a
	// response - so every forwarded request stays pending.
	go func() { _, _ = io.Copy(io.Discard, h.broker) }()

	go func() {
		for i := 0; i < 10; i++ {
			if _, err := h.client.Write(apiVersionsRequestBytes(t, int32(i), nil)); err != nil {
				return
			}
		}
	}()

	select {
	case err := <-errCh:
		if !strings.Contains(err.Error(), "pending request limit") {
			t.Errorf("expected a pending-limit error, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected the pending-request limit to close the connection")
	}
}
