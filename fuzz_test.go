package proksy

import (
	"bytes"
	"testing"

	"github.com/scholzj/go-kafka-protocol/messages"
	"github.com/scholzj/go-kafka-protocol/protocol"
)

// FuzzRequestDecode feeds arbitrary bytes through the request read + decode path. The property under
// test is that no input - however malformed - can panic or hang the proxy; everything must surface
// as a normal error. Combined with the bounded-allocation hardening in the protocol library, this
// also exercises that a corrupt length field cannot trigger a runaway allocation.
func FuzzRequestDecode(f *testing.F) {
	clientID := "x"
	req := protocol.Request{
		RequestHeader: protocol.RequestHeader{ApiKey: messages.ApiVersions, ApiVersion: 3, CorrelationId: 1, ClientId: &clientID},
		Body:          bytes.NewBuffer([]byte{0x01, 0x00}),
	}
	var seed bytes.Buffer
	if err := req.Write(&seed); err != nil {
		f.Fatal(err)
	}
	f.Add(seed.Bytes())
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 4, 0, 3, 0, 0})

	f.Fuzz(func(t *testing.T, data []byte) {
		parsed, err := protocol.ReadRequest(bytes.NewReader(data))
		if err != nil {
			return
		}
		msg := newRequestMessage(&parsed)
		_, _ = msg.Decode() // must not panic regardless of body contents
	})
}

// FuzzResponseDecode feeds arbitrary bytes through the response read + decode path. It seeds the
// correlation store so the decoder has plausible API keys/versions to attempt.
func FuzzResponseDecode(f *testing.F) {
	store := func() *CorrelationStore {
		s := NewCorrelationStore()
		s.Set(0, protocol.RequestHeader{ApiKey: messages.ApiVersions, ApiVersion: 3})
		s.Set(1, protocol.RequestHeader{ApiKey: messages.Metadata, ApiVersion: 12})
		s.Set(2, protocol.RequestHeader{ApiKey: messages.Fetch, ApiVersion: 17})
		return s
	}

	f.Add([]byte{0, 0, 0, 5, 0, 0, 0, 0, 0})
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		resp, err := readResponse(bytes.NewReader(data), store(), 0)
		if err != nil {
			return
		}
		msg := newResponseMessage(&resp)
		_, _ = msg.Decode() // must not panic regardless of body contents
	})
}
