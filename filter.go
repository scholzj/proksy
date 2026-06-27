package proksy

import "github.com/scholzj/go-kafka-protocol/protocol"

// Direction identifies which way a message is travelling through the proxy.
type Direction int

const (
	// ClientToBroker is the request direction.
	ClientToBroker Direction = iota
	// BrokerToClient is the response direction.
	BrokerToClient
)

func (d Direction) String() string {
	switch d {
	case ClientToBroker:
		return "client->broker"
	case BrokerToClient:
		return "broker->client"
	default:
		return "unknown"
	}
}

// Action is a filter's verdict on a message, controlling whether it is forwarded.
type Action int

const (
	// Pass forwards the message (with any modifications) to the next filter and ultimately
	// downstream. It is the zero value, so a filter that only observes can simply return Pass, nil.
	Pass Action = iota
	// Drop swallows the message: it is not forwarded and no further filters run for it. Dropping a
	// request means the client will receive no response for it.
	Drop
	// Close tears down the whole connection after the current message.
	Close
)

// RequestFilter inspects or modifies requests flowing from client to broker.
type RequestFilter interface {
	OnRequest(ctx *Context, msg *RequestMessage) (Action, error)
}

// ResponseFilter inspects or modifies responses flowing from broker to client.
type ResponseFilter interface {
	OnResponse(ctx *Context, msg *ResponseMessage) (Action, error)
}

// APIKeyInterest is an optional interface a filter may implement to restrict the API keys it is
// consulted for. A filter that does not implement it is consulted for every message. Restricting
// interest lets the engine skip a filter entirely - including the cost of decoding - for messages it
// does not care about.
type APIKeyInterest interface {
	InterestedAPIKeys() []int16
}

// ConnAware is an optional interface for filters that hold per-connection state or need lifecycle
// callbacks (for example to emit metrics). OnConnOpen runs before any message is processed and
// OnConnClose runs after the connection is torn down.
type ConnAware interface {
	OnConnOpen(ctx *Context)
	OnConnClose(ctx *Context)
}

// RequestFilterFunc adapts a plain function to a RequestFilter.
type RequestFilterFunc func(ctx *Context, msg *RequestMessage) (Action, error)

// OnRequest implements RequestFilter.
func (f RequestFilterFunc) OnRequest(ctx *Context, msg *RequestMessage) (Action, error) {
	return f(ctx, msg)
}

// ResponseFilterFunc adapts a plain function to a ResponseFilter.
type ResponseFilterFunc func(ctx *Context, msg *ResponseMessage) (Action, error)

// OnResponse implements ResponseFilter.
func (f ResponseFilterFunc) OnResponse(ctx *Context, msg *ResponseMessage) (Action, error) {
	return f(ctx, msg)
}

// OnRequestOf builds a RequestFilter scoped to a single API key that works on the fully decoded,
// typed request body. It is the ergonomic way to write a rewriting filter: the helper allocates and
// decodes the right struct, hands the caller a typed pointer to mutate in place, and re-encodes the
// body when the callback returns Pass.
//
// If the body cannot be decoded (an unknown or newer-than-supported API version), the helper fails
// open: it logs and forwards the original raw bytes instead of breaking the connection. Use a raw
// RequestFilter with Decode if you need read-only typed access without the re-encode on Pass.
func OnRequestOf[T protocol.RequestBody](apiKey int16, fn func(ctx *Context, body T) (Action, error)) RequestFilter {
	return typedRequestFilter[T]{apiKey: apiKey, fn: fn}
}

// OnResponseOf is the response-side counterpart of OnRequestOf.
func OnResponseOf[T protocol.ResponseBody](apiKey int16, fn func(ctx *Context, body T) (Action, error)) ResponseFilter {
	return typedResponseFilter[T]{apiKey: apiKey, fn: fn}
}

type typedRequestFilter[T protocol.RequestBody] struct {
	apiKey int16
	fn     func(ctx *Context, body T) (Action, error)
}

func (t typedRequestFilter[T]) InterestedAPIKeys() []int16 { return []int16{t.apiKey} }

func (t typedRequestFilter[T]) OnRequest(ctx *Context, msg *RequestMessage) (Action, error) {
	body, err := msg.Decode()
	if err != nil {
		ctx.Logger.Warn("proksy: forwarding request undecoded", "apiKey", msg.APIKey(), "apiVersion", msg.APIVersion(), "error", err)
		return Pass, nil
	}
	typed, ok := body.(T)
	if !ok {
		ctx.Logger.Warn("proksy: request body type mismatch, forwarding raw", "apiKey", msg.APIKey())
		return Pass, nil
	}
	action, err := t.fn(ctx, typed)
	if err != nil {
		return action, err
	}
	if action == Pass {
		msg.SetModified()
	}
	return action, nil
}

type typedResponseFilter[T protocol.ResponseBody] struct {
	apiKey int16
	fn     func(ctx *Context, body T) (Action, error)
}

func (t typedResponseFilter[T]) InterestedAPIKeys() []int16 { return []int16{t.apiKey} }

func (t typedResponseFilter[T]) OnResponse(ctx *Context, msg *ResponseMessage) (Action, error) {
	body, err := msg.Decode()
	if err != nil {
		ctx.Logger.Warn("proksy: forwarding response undecoded", "apiKey", msg.APIKey(), "apiVersion", msg.APIVersion(), "error", err)
		return Pass, nil
	}
	typed, ok := body.(T)
	if !ok {
		ctx.Logger.Warn("proksy: response body type mismatch, forwarding raw", "apiKey", msg.APIKey())
		return Pass, nil
	}
	action, err := t.fn(ctx, typed)
	if err != nil {
		return action, err
	}
	if action == Pass {
		msg.SetModified()
	}
	return action, nil
}

// interested reports whether a filter should be consulted for the given API key.
func interested(f any, apiKey int16) bool {
	ak, ok := f.(APIKeyInterest)
	if !ok {
		return true
	}
	for _, k := range ak.InterestedAPIKeys() {
		if k == apiKey {
			return true
		}
	}
	return false
}
