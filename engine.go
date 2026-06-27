package proksy

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"

	"github.com/scholzj/go-kafka-protocol/apis"
	"github.com/scholzj/go-kafka-protocol/protocol"
)

// DefaultMaxFrameSize is the frame-size cap a freshly built Engine starts with. It matches the
// default of Kafka's own socket.request.max.bytes (100 MiB), so it does not reject any frame a stock
// broker would accept, while still bounding the buffer a single hostile or corrupt length prefix can
// make the proxy allocate. Override it with WithMaxFrameSize (including WithMaxFrameSize(0) to lift
// the cap entirely).
const DefaultMaxFrameSize = 100 << 20

// Engine is a configured proxy: an ordered chain of request and response filters plus policy. It is
// typically created once and reused for every accepted connection.
//
// Concurrency contract: configure the engine fully (the With* options) before the first Proxy/Serve
// call, then treat it as immutable. The With* setters mutate shared fields without synchronisation,
// so calling them concurrently with - or after - a Proxy in flight is a data race. Once configured,
// running many connections concurrently through one engine is safe. Because filter instances are
// shared across all of those connections, a filter that keeps state across calls must itself be safe
// for concurrent use; per-connection state belongs in the Context instead.
type Engine struct {
	requestFilters  []RequestFilter
	responseFilters []ResponseFilter
	connAware       []ConnAware
	logger          *slog.Logger
	onError         func(ctx *Context, dir Direction, err error)
	maxPending      int
	maxFrameSize    int
}

// NewEngine builds an Engine from the given filters. Each filter is registered for every interface
// it implements: a value implementing both RequestFilter and ResponseFilter is consulted in both
// directions, and one implementing ConnAware also receives lifecycle callbacks. Filter order is
// preserved per direction. Passing a value that implements none of the filter interfaces panics, as
// it is always a programming error.
func NewEngine(filters ...any) *Engine {
	e := &Engine{logger: slog.Default(), maxFrameSize: DefaultMaxFrameSize}
	for _, f := range filters {
		matched := false
		if rf, ok := f.(RequestFilter); ok {
			e.requestFilters = append(e.requestFilters, rf)
			matched = true
		}
		if rf, ok := f.(ResponseFilter); ok {
			e.responseFilters = append(e.responseFilters, rf)
			matched = true
		}
		if ca, ok := f.(ConnAware); ok {
			e.connAware = append(e.connAware, ca)
			matched = true
		}
		if !matched {
			panic(fmt.Sprintf("proksy: %T implements neither RequestFilter nor ResponseFilter", f))
		}
	}
	return e
}

// WithLogger sets the logger handed to filters via Context. Returns the engine for chaining.
func (e *Engine) WithLogger(l *slog.Logger) *Engine {
	if l != nil {
		e.logger = l
	}
	return e
}

// WithErrorHandler installs a callback invoked when a direction fails (a read/write/decode error or
// a filter error). The connection is always torn down afterwards; the handler is for logging,
// metrics, or alerting. Without one, errors are logged at error level. Returns the engine for
// chaining.
func (e *Engine) WithErrorHandler(fn func(ctx *Context, dir Direction, err error)) *Engine {
	e.onError = fn
	return e
}

// WithMaxPendingRequests bounds how many requests may be in flight (forwarded but not yet answered)
// on a single connection. When the limit is reached the connection is torn down with an error,
// rather than letting the correlation store grow without bound - which is the symptom of a broker
// that has stopped responding or a desynchronised stream. The default, 0, means unlimited. Returns
// the engine for chaining.
func (e *Engine) WithMaxPendingRequests(n int) *Engine {
	e.maxPending = n
	return e
}

// WithMaxFrameSize bounds the declared size of a single Kafka frame (request or response) that the
// proxy will buffer. A frame whose length prefix exceeds the limit tears the connection down rather
// than allocating the buffer, so a hostile or corrupt length field cannot drive an unbounded
// allocation. The default is DefaultMaxFrameSize; a value <= 0 lifts the cap entirely (unlimited).
// Returns the engine for chaining.
func (e *Engine) WithMaxFrameSize(n int) *Engine {
	if n < 0 {
		n = 0
	}
	e.maxFrameSize = n
	return e
}

// Proxy runs both directions of one connection until either side closes or the context is cancelled.
// The caller supplies an already-accepted client connection and an already-established broker
// connection; proxy does not care how the broker connection was made (plain TCP, TLS, a Kubernetes
// port-forward stream, ...). attrs seed per-connection values into the Context for filters. Proxy
// blocks until the connection is fully torn down.
//
// Per-direction errors (read/write/decode failures and filter errors) are delivered to the handler
// installed with WithErrorHandler, or logged when none is set; they are not returned. Proxy returns
// a non-nil error only for a failure that prevents it from running the connection at all. Today
// there is no such case, so it always returns nil, but callers should not rely on that and should
// observe connection errors through WithErrorHandler.
func (e *Engine) Proxy(parent context.Context, client net.Conn, broker io.ReadWriteCloser, attrs ...Attr) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	conn := &Connection{ClientAddr: client.RemoteAddr()}
	if ba, ok := broker.(interface{ RemoteAddr() net.Addr }); ok {
		conn.BrokerAddr = ba.RemoteAddr()
	}
	pctx := newContext(ctx, conn, e.logger, attrs)

	// Close both ends when the context is cancelled, which unblocks whichever direction is parked in
	// a read so it can return. Started before the lifecycle hooks so that an early return below still
	// tears the connection down via the deferred cancel.
	go func() {
		<-ctx.Done()
		_ = client.Close()
		_ = broker.Close()
	}()

	// Run OnConnOpen for each ConnAware filter. A panic in OnConnOpen closes only this connection,
	// matching the guarantee for the other filter callbacks: we report it, run OnConnClose for the
	// filters that did open (so their open/close stays balanced), and return without proxying.
	for i, ca := range e.connAware {
		if err := e.safeConnOpen(pctx, ca); err != nil {
			e.handleError(pctx, ClientToBroker, err)
			for _, opened := range e.connAware[:i] {
				e.safeConnClose(pctx, opened)
			}
			return nil
		}
	}
	defer func() {
		for _, ca := range e.connAware {
			e.safeConnClose(pctx, ca)
		}
	}()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		defer cancel()
		e.clientToBroker(pctx, client, broker)
	}()
	go func() {
		defer wg.Done()
		defer cancel()
		e.brokerToClient(pctx, client, broker)
	}()
	wg.Wait()
	return nil
}

func (e *Engine) clientToBroker(ctx *Context, client net.Conn, broker io.ReadWriteCloser) {
	for {
		req, err := e.readRequest(client)
		if err != nil {
			e.reportReadError(ctx, ClientToBroker, err)
			return
		}

		msg := newRequestMessage(&req)
		action, err := e.runRequestFilters(ctx, msg)
		if err != nil {
			e.handleError(ctx, ClientToBroker, err)
			return
		}
		switch action {
		case Pass:
		case Drop:
			continue
		case Close:
			return
		default:
			e.handleError(ctx, ClientToBroker, fmt.Errorf("request filter returned unknown action %d", action))
			return
		}

		if err := msg.finalize(); err != nil {
			e.handleError(ctx, ClientToBroker, fmt.Errorf("re-encode request: %w", err))
			return
		}

		// Record the correlation only now that we are actually forwarding, so a dropped request does
		// not leave an entry that no response will ever clear.
		if e.maxPending > 0 && ctx.Store.Len() >= e.maxPending {
			e.handleError(ctx, ClientToBroker, fmt.Errorf("pending request limit of %d reached (broker not responding?)", e.maxPending))
			return
		}
		// Reject a correlation ID that is already in flight: a duplicate would overwrite the stored
		// header, so the response decoder would mis-decode one of the two responses (or worse, decode
		// it against the wrong API key and bypass a filter). A conforming client never reuses an
		// in-flight ID, so this only fires on a buggy or hostile peer.
		if !ctx.Store.SetIfAbsent(req.CorrelationId, req.RequestHeader) {
			e.handleError(ctx, ClientToBroker, fmt.Errorf("duplicate in-flight correlationId %d", req.CorrelationId))
			return
		}

		if err := req.Write(broker); err != nil {
			e.handleError(ctx, ClientToBroker, fmt.Errorf("write request: %w", err))
			return
		}
	}
}

func (e *Engine) brokerToClient(ctx *Context, client net.Conn, broker io.ReadWriteCloser) {
	for {
		resp, err := readResponse(broker, ctx.Store, e.maxFrameSize)
		if err != nil {
			e.reportReadError(ctx, BrokerToClient, err)
			return
		}

		ctx.Store.Delete(resp.CorrelationId)

		msg := newResponseMessage(&resp)
		action, err := e.runResponseFilters(ctx, msg)
		if err != nil {
			e.handleError(ctx, BrokerToClient, err)
			return
		}
		switch action {
		case Pass:
		case Drop:
			continue
		case Close:
			return
		default:
			e.handleError(ctx, BrokerToClient, fmt.Errorf("response filter returned unknown action %d", action))
			return
		}

		if err := msg.finalize(); err != nil {
			e.handleError(ctx, BrokerToClient, fmt.Errorf("re-encode response: %w", err))
			return
		}

		if err := resp.Write(client); err != nil {
			e.handleError(ctx, BrokerToClient, fmt.Errorf("write response: %w", err))
			return
		}
	}
}

func (e *Engine) runRequestFilters(ctx *Context, msg *RequestMessage) (Action, error) {
	for _, f := range e.requestFilters {
		yes, err := safeInterested(f, msg.APIKey())
		if err != nil {
			return Close, err
		}
		if !yes {
			continue
		}
		action, err := callRequestFilter(f, ctx, msg)
		if err != nil {
			return action, err
		}
		if action != Pass {
			return action, nil
		}
	}
	return Pass, nil
}

func (e *Engine) runResponseFilters(ctx *Context, msg *ResponseMessage) (Action, error) {
	for _, f := range e.responseFilters {
		yes, err := safeInterested(f, msg.APIKey())
		if err != nil {
			return Close, err
		}
		if !yes {
			continue
		}
		action, err := callResponseFilter(f, ctx, msg)
		if err != nil {
			return action, err
		}
		if action != Pass {
			return action, nil
		}
	}
	return Pass, nil
}

// safeInterested calls a filter's InterestedAPIKeys (via interested) under a recover, so a filter
// whose InterestedAPIKeys panics closes only its own connection rather than crashing the process -
// matching the guarantee callRequestFilter/callResponseFilter give for OnRequest/OnResponse.
func safeInterested(f any, apiKey int16) (yes bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			yes, err = false, fmt.Errorf("proksy: filter %T InterestedAPIKeys panicked: %v", f, r)
		}
	}()
	return interested(f, apiKey), nil
}

// safeConnOpen invokes OnConnOpen under a recover, converting a panic into a connection-closing
// error so a panicking lifecycle hook closes only its own connection rather than crashing the
// process.
func (e *Engine) safeConnOpen(ctx *Context, ca ConnAware) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("proksy: %T OnConnOpen panicked: %v", ca, r)
		}
	}()
	ca.OnConnOpen(ctx)
	return nil
}

// safeConnClose invokes OnConnClose under a recover. It runs during teardown, when there is no
// connection left to close, so a panic is logged rather than propagated.
func (e *Engine) safeConnClose(ctx *Context, ca ConnAware) {
	defer func() {
		if r := recover(); r != nil {
			e.logger.Error("proksy: OnConnClose panicked", "filter", fmt.Sprintf("%T", ca), "panic", r)
		}
	}()
	ca.OnConnClose(ctx)
}

// callRequestFilter invokes a filter, converting a panic into a connection-closing error so that a
// single buggy filter cannot take down the whole proxy process.
func callRequestFilter(f RequestFilter, ctx *Context, msg *RequestMessage) (action Action, err error) {
	defer func() {
		if r := recover(); r != nil {
			action, err = Close, fmt.Errorf("proksy: request filter %T panicked: %v", f, r)
		}
	}()
	return f.OnRequest(ctx, msg)
}

func callResponseFilter(f ResponseFilter, ctx *Context, msg *ResponseMessage) (action Action, err error) {
	defer func() {
		if r := recover(); r != nil {
			action, err = Close, fmt.Errorf("proksy: response filter %T panicked: %v", f, r)
		}
	}()
	return f.OnResponse(ctx, msg)
}

// reportReadError swallows the expected end-of-connection errors (clean EOF, or a closed conn caused
// by the peer direction tearing down) and reports anything else.
func (e *Engine) reportReadError(ctx *Context, dir Direction, err error) {
	// A clean EOF, or a read that unblocked because the peer direction closed the connection during
	// teardown, is the normal end of a connection - not an error worth reporting. net.Conn yields
	// net.ErrClosed; net.Pipe (used in tests) yields io.ErrClosedPipe.
	if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || errors.Is(err, io.ErrClosedPipe) {
		return
	}
	e.handleError(ctx, dir, fmt.Errorf("read: %w", err))
}

func (e *Engine) handleError(ctx *Context, dir Direction, err error) {
	if e.onError != nil {
		e.safeOnError(ctx, dir, err)
		return
	}
	e.logger.Error("proksy: connection error", "direction", dir.String(), "error", err)
}

// safeOnError invokes the user-supplied error handler under a recover, so a handler that panics
// cannot crash the process; the panic is logged alongside the error it was reporting.
func (e *Engine) safeOnError(ctx *Context, dir Direction, err error) {
	defer func() {
		if r := recover(); r != nil {
			e.logger.Error("proksy: error handler panicked", "panic", r, "originalError", err)
		}
	}()
	e.onError(ctx, dir, err)
}

// readRequest reads one framed Kafka request, enforcing the engine's frame-size limit and rejecting
// truncated frames (see readFrameBytes). protocol.ReadRequest reads its own length prefix, so the
// validated frame - which already carries the prefix - is handed back to it verbatim. This buffers
// the frame once here and lets ReadRequest buffer the body again, so peak memory is up to ~2x the
// frame; the frame-size cap (DefaultMaxFrameSize) bounds that worst case.
func (e *Engine) readRequest(r io.Reader) (protocol.Request, error) {
	framed, err := readFrameBytes(r, e.maxFrameSize)
	if err != nil {
		return protocol.Request{}, err
	}
	return protocol.ReadRequest(bytes.NewReader(framed))
}

// readResponse reads one framed Kafka response, recovering the API key and version from the
// correlated request header in the store (a response on the wire carries neither). It mirrors
// protocol.ReadResponse but reads from the concurrency-safe CorrelationStore rather than a plain
// map, since the request direction writes the store concurrently.
func readResponse(r io.Reader, store *CorrelationStore, maxFrameSize int) (protocol.Response, error) {
	response := protocol.Response{}

	framed, err := readFrameBytes(r, maxFrameSize)
	if err != nil {
		return response, err
	}
	response.Size = int32(len(framed) - 4)

	// The whole frame is already buffered, so parsing reads from memory and cannot be truncated.
	body := bytes.NewReader(framed[4:])

	response.CorrelationId, err = protocol.ReadInt32(body)
	if err != nil {
		return response, err
	}

	header, ok := store.Get(response.CorrelationId)
	if !ok {
		return response, fmt.Errorf("no in-flight request for correlationId %d", response.CorrelationId)
	}
	response.ApiKey = header.ApiKey
	response.ApiVersion = header.ApiVersion
	response.ClientId = header.ClientId

	// Preserve the header's flexible tagged fields so a flexible response round-trips byte-identically
	// and any header metadata a newer broker adds is forwarded rather than dropped on re-encode.
	if apis.ResponseHeaderVersion(response.ApiKey, response.ApiVersion) >= 1 {
		response.RawTaggedFields, err = protocol.ReadRawTaggedFields(body)
		if err != nil {
			return response, err
		}
	}

	// The body is the unread tail of the already-buffered frame; view it directly rather than copying
	// it into a second buffer. (resp.Write only reads Body.Bytes(), and a filter that mutates the body
	// replaces Body wholesale, so sharing the frame's backing array is safe.)
	response.Body = bytes.NewBuffer(framed[len(framed)-body.Len():])
	return response, nil
}

// readFrameBytes reads one length-prefixed Kafka frame and returns it including its 4-byte
// big-endian size prefix. Unlike io.LimitReader + io.Copy, it uses io.ReadFull, so a peer that
// closes mid-frame yields io.ErrUnexpectedEOF rather than a silently truncated (but structurally
// valid) shorter frame that could be forwarded as if complete. maxFrameSize (0 = unlimited) caps the
// declared size before the buffer is allocated, so a hostile or corrupt length cannot drive an
// unbounded allocation. A clean EOF before the size prefix is returned verbatim so callers can treat
// it as the normal end of a connection.
func readFrameBytes(r io.Reader, maxFrameSize int) ([]byte, error) {
	size, err := protocol.ReadInt32(r)
	if err != nil {
		return nil, err
	}
	if size < 0 {
		return nil, fmt.Errorf("invalid negative frame size %d", size)
	}
	if maxFrameSize > 0 && int64(size) > int64(maxFrameSize) {
		return nil, fmt.Errorf("frame size %d exceeds configured limit %d", size, maxFrameSize)
	}
	framed := make([]byte, 4+int(size))
	binary.BigEndian.PutUint32(framed[:4], uint32(size))
	if _, err := io.ReadFull(r, framed[4:]); err != nil {
		return nil, err
	}
	return framed, nil
}

// BrokerDialer establishes a broker connection for a freshly accepted client connection. It is used
// by Serve; callers needing TLS, discovery, or per-client routing supply their own.
type BrokerDialer func(ctx context.Context, client net.Conn) (io.ReadWriteCloser, error)

// TCPDialer returns a BrokerDialer that dials the given TCP address for every connection.
func TCPDialer(addr string) BrokerDialer {
	return func(ctx context.Context, _ net.Conn) (io.ReadWriteCloser, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	}
}

// Serve accepts connections from l and proxies each one, dialing the broker via dial. It is a thin
// convenience over Proxy for standalone plain-TCP proxies; callers that already own their accept
// loop (or need TLS/port-forwarding) should call Proxy directly. Serve returns when l is closed or
// the context is cancelled.
func (e *Engine) Serve(ctx context.Context, l net.Listener, dial BrokerDialer) error {
	go func() {
		<-ctx.Done()
		_ = l.Close()
	}()

	for {
		client, err := l.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		go func() {
			broker, err := dial(ctx, client)
			if err != nil {
				e.logger.Error("proksy: dial broker", "error", err)
				_ = client.Close()
				return
			}
			_ = e.Proxy(ctx, client, broker)
		}()
	}
}
