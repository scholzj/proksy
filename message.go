package proksy

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/scholzj/go-kafka-protocol/messages"
	"github.com/scholzj/go-kafka-protocol/protocol"
)

// ErrUnknownAPIKey is returned by Decode when the codec has no body struct registered for a
// message's API key. Callers should treat it as "cannot decode - forward the raw bytes" rather than
// a fatal error.
var ErrUnknownAPIKey = errors.New("proksy: unknown API key")

// ErrUnsupportedAPIVersion is returned by Decode when a message's API version falls outside the
// range the codec was generated for. Like ErrUnknownAPIKey it means "cannot safely decode - forward
// the raw bytes": a newer-than-supported version may decode only partially, so re-encoding it would
// silently drop the fields the codec does not know about.
var ErrUnsupportedAPIVersion = errors.New("proksy: unsupported API version")

// decodableVersion reports whether the codec can round-trip the given API key and version. It is
// false for an unknown key or a version outside the generated range, so the caller fails open and
// forwards the original bytes instead of decoding a message it cannot faithfully re-encode.
func decodableVersion(apiKey, apiVersion int16) error {
	minVersion, maxVersion, ok := messages.VersionRange(apiKey)
	if !ok {
		return fmt.Errorf("%w: %d", ErrUnknownAPIKey, apiKey)
	}
	if apiVersion < minVersion || apiVersion > maxVersion {
		return fmt.Errorf("%w: API %d (%s) version %d outside supported range [%d, %d]",
			ErrUnsupportedAPIVersion, apiKey, messages.Name(apiKey), apiVersion, minVersion, maxVersion)
	}
	return nil
}

// RequestMessage wraps a single Kafka request flowing from client to broker. The header is always
// available cheaply; the body is decoded only on demand (and cached), and re-encoded only if a
// filter marks it modified. A message with no interested filter is forwarded as its original wire
// bytes, untouched.
type RequestMessage struct {
	req       *protocol.Request
	body      protocol.RequestBody
	decoded   bool
	decodeErr error
	dirty     bool
}

func newRequestMessage(req *protocol.Request) *RequestMessage {
	return &RequestMessage{req: req}
}

// APIKey returns the Kafka API key of the request (e.g. 3 for Metadata).
func (m *RequestMessage) APIKey() int16 { return m.req.ApiKey }

// APIVersion returns the negotiated API version of the request.
func (m *RequestMessage) APIVersion() int16 { return m.req.ApiVersion }

// CorrelationID returns the request's correlation ID.
func (m *RequestMessage) CorrelationID() int32 { return m.req.CorrelationId }

// ClientID returns the client ID from the request header, or nil if unset.
func (m *RequestMessage) ClientID() *string { return m.req.ClientId }

// Header returns the decoded request header.
func (m *RequestMessage) Header() protocol.RequestHeader { return m.req.RequestHeader }

// BodySize returns the size of the (still raw) request body in bytes.
func (m *RequestMessage) BodySize() int { return m.req.Body.Len() }

// Raw returns the underlying protocol.Request. The body it exposes reflects the original wire bytes
// until the engine re-encodes a modified message at forward time; filters that need to see another
// filter's modifications should use Decode instead.
func (m *RequestMessage) Raw() *protocol.Request { return m.req }

// Decode lazily decodes the request body into its typed struct, caching the result so repeated calls
// and multiple filters share one instance. It returns ErrUnknownAPIKey for an unrecognised API key,
// or the codec's error if a known body fails to decode.
func (m *RequestMessage) Decode() (protocol.RequestBody, error) {
	if m.decoded {
		return m.body, m.decodeErr
	}
	m.decoded = true

	if err := decodableVersion(m.req.ApiKey, m.req.ApiVersion); err != nil {
		m.decodeErr = err
		return nil, err
	}
	body, ok := messages.NewRequestBody(m.req.ApiKey)
	if !ok {
		m.decodeErr = fmt.Errorf("%w: %d", ErrUnknownAPIKey, m.req.ApiKey)
		return nil, m.decodeErr
	}
	if err := body.Read(m.req); err != nil {
		m.decodeErr = err
		return nil, err
	}
	m.body = body
	return body, nil
}

// SetModified marks the decoded body as changed, so the engine re-encodes it from the typed struct
// before forwarding rather than sending the original bytes.
func (m *RequestMessage) SetModified() { m.dirty = true }

// Modified reports whether the message has been marked modified.
func (m *RequestMessage) Modified() bool { return m.dirty }

// finalize re-encodes the body from the typed struct if it was modified. Called by the engine just
// before forwarding.
func (m *RequestMessage) finalize() error {
	if !m.dirty || m.body == nil {
		return nil
	}
	buf := &bytes.Buffer{}
	if err := m.body.Write(buf); err != nil {
		return err
	}
	m.req.Body = buf
	return nil
}

// ResponseMessage wraps a single Kafka response flowing from broker to client. It mirrors
// RequestMessage; see there for the lazy-decode and dirty-tracking semantics.
type ResponseMessage struct {
	resp      *protocol.Response
	body      protocol.ResponseBody
	decoded   bool
	decodeErr error
	dirty     bool
}

func newResponseMessage(resp *protocol.Response) *ResponseMessage {
	return &ResponseMessage{resp: resp}
}

// APIKey returns the Kafka API key of the response (recovered from the correlated request).
func (m *ResponseMessage) APIKey() int16 { return m.resp.ApiKey }

// APIVersion returns the API version of the response.
func (m *ResponseMessage) APIVersion() int16 { return m.resp.ApiVersion }

// CorrelationID returns the response's correlation ID.
func (m *ResponseMessage) CorrelationID() int32 { return m.resp.CorrelationId }

// ClientID returns the client ID carried over from the correlated request, or nil.
func (m *ResponseMessage) ClientID() *string { return m.resp.ClientId }

// Header returns the response header.
func (m *ResponseMessage) Header() protocol.ResponseHeader { return m.resp.ResponseHeader }

// BodySize returns the size of the (still raw) response body in bytes.
func (m *ResponseMessage) BodySize() int { return m.resp.Body.Len() }

// Raw returns the underlying protocol.Response. See RequestMessage.Raw for the caveat about
// modifications.
func (m *ResponseMessage) Raw() *protocol.Response { return m.resp }

// Decode lazily decodes the response body into its typed struct. See RequestMessage.Decode.
func (m *ResponseMessage) Decode() (protocol.ResponseBody, error) {
	if m.decoded {
		return m.body, m.decodeErr
	}
	m.decoded = true

	if err := decodableVersion(m.resp.ApiKey, m.resp.ApiVersion); err != nil {
		m.decodeErr = err
		return nil, err
	}
	body, ok := messages.NewResponseBody(m.resp.ApiKey)
	if !ok {
		m.decodeErr = fmt.Errorf("%w: %d", ErrUnknownAPIKey, m.resp.ApiKey)
		return nil, m.decodeErr
	}
	if err := body.Read(m.resp); err != nil {
		m.decodeErr = err
		return nil, err
	}
	m.body = body
	return body, nil
}

// SetModified marks the decoded body as changed; the engine re-encodes it before forwarding.
func (m *ResponseMessage) SetModified() { m.dirty = true }

// Modified reports whether the message has been marked modified.
func (m *ResponseMessage) Modified() bool { return m.dirty }

func (m *ResponseMessage) finalize() error {
	if !m.dirty || m.body == nil {
		return nil
	}
	buf := &bytes.Buffer{}
	if err := m.body.Write(buf); err != nil {
		return err
	}
	m.resp.Body = buf
	return nil
}
