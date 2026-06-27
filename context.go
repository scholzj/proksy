package proksy

import (
	"context"
	"log/slog"
	"net"
	"sync"
)

// Attr is an embedder-supplied key/value pair seeded into a connection's Context before any filter
// runs. It lets the caller hand per-connection information to filters without a global - for example
// Kekspose passes the broker node ID it is proxying for.
type Attr struct {
	Key   any
	Value any
}

// Connection describes the endpoints of a single proxied connection. It is informational; filters
// read it for logging and routing decisions.
type Connection struct {
	// ClientAddr is the remote address of the connected Kafka client, if known.
	ClientAddr net.Addr
	// BrokerAddr is the address of the upstream broker, if the embedder supplied one.
	BrokerAddr net.Addr
}

// Context is the per-connection state shared across both proxy directions and all filters for the
// life of one connection. It is created once when a connection is accepted and passed to every
// filter invocation. Its scratch values are guarded by a mutex because the request and response
// directions run on separate goroutines.
type Context struct {
	// Conn describes the connection endpoints.
	Conn *Connection
	// Logger is the logger filters should use; never nil (defaults to slog.Default()).
	Logger *slog.Logger
	// Store correlates in-flight requests to their responses for this connection. It is owned and
	// mutated by the engine; filters may read it (e.g. Get/Len) but should not write it - the engine
	// relies on its own bookkeeping (SetIfAbsent on forward, Delete on response) staying consistent.
	Store *CorrelationStore

	goCtx  context.Context
	mu     sync.Mutex
	values map[any]any
}

func newContext(goCtx context.Context, conn *Connection, logger *slog.Logger, attrs []Attr) *Context {
	if logger == nil {
		logger = slog.Default()
	}
	c := &Context{
		Conn:   conn,
		Logger: logger,
		Store:  NewCorrelationStore(),
		goCtx:  goCtx,
		values: make(map[any]any, len(attrs)),
	}
	for _, a := range attrs {
		c.values[a.Key] = a.Value
	}
	return c
}

// Ctx returns the Go context governing the connection's lifetime. It is cancelled when the proxy is
// torn down, so filters running background work can observe shutdown.
func (c *Context) Ctx() context.Context {
	return c.goCtx
}

// Set stores a per-connection value for use by filters (and across both directions). Safe for
// concurrent use.
func (c *Context) Set(key, value any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.values[key] = value
}

// Get retrieves a value previously stored with Set or seeded from an Attr. Safe for concurrent use.
func (c *Context) Get(key any) (any, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.values[key]
	return v, ok
}
