package proksy

import (
	"sync"

	"github.com/scholzj/go-kafka-protocol/protocol"
)

// CorrelationStore maps a Kafka correlation ID to the header of the in-flight request that carries
// it. The response side of the proxy needs this because a Kafka response on the wire is only a
// correlation ID plus a body - it carries no API key or version - so the matching request header is
// the only way to know how to decode (or re-frame) the response.
//
// One store exists per proxied connection. Both proxy directions touch it concurrently (the request
// goroutine writes, the response goroutine reads and deletes), so every method is safe for
// concurrent use.
type CorrelationStore struct {
	mu           sync.RWMutex
	correlations map[int32]protocol.RequestHeader
}

// NewCorrelationStore returns an empty store ready for use.
func NewCorrelationStore() *CorrelationStore {
	return &CorrelationStore{
		correlations: make(map[int32]protocol.RequestHeader),
	}
}

// Set records the header for an in-flight request, overwriting any existing entry for the same
// correlation ID. The engine itself never calls this on the forward path - it uses SetIfAbsent so a
// reused in-flight ID cannot silently overwrite a pending header - and reserves Set for tests and
// callers populating a store out of band. Filters must not call it: see Context.Store.
func (c *CorrelationStore) Set(correlationID int32, header protocol.RequestHeader) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.correlations[correlationID] = header
}

// SetIfAbsent records the header for an in-flight request only if no request with the same
// correlation ID is already in flight. It returns false without changing the store if one is, which
// the engine treats as a protocol violation: overwriting the entry would make the response decoder
// mis-decode one of the two responses. It is atomic, so a concurrent reader cannot observe a torn
// update.
func (c *CorrelationStore) SetIfAbsent(correlationID int32, header protocol.RequestHeader) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.correlations[correlationID]; exists {
		return false
	}
	c.correlations[correlationID] = header
	return true
}

// Get returns the recorded request header for a correlation ID, or false if none is known.
func (c *CorrelationStore) Get(correlationID int32) (protocol.RequestHeader, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	header, found := c.correlations[correlationID]
	return header, found
}

// Delete drops a correlation entry. It is called once the matching response has been read so the
// store does not grow without bound over a long-lived connection.
func (c *CorrelationStore) Delete(correlationID int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.correlations, correlationID)
}

// Len returns the number of in-flight requests currently tracked. Mainly useful for tests and
// metrics.
func (c *CorrelationStore) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.correlations)
}
