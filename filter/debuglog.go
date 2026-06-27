// Package filter provides ready-to-use proksy filters: a debug logger that prints every Kafka RPC,
// and a host rewriter that rewrites the broker addresses advertised to clients. They double as
// worked examples of the proksy filter API.
package filter

import (
	"log/slog"

	"github.com/scholzj/go-kafka-protocol/messages"
	"github.com/scholzj/proksy"
)

// TraceLevel is the default level at which DebugLog emits decoded message bodies. It sits below
// slog.LevelDebug so that enabling body tracing is an explicit, separate step from ordinary debug
// logging. It matches the level Kekspose uses.
const TraceLevel = slog.Level(-10)

// DebugLogFilter logs a one-line summary of every request and response, and optionally the decoded
// body. It only observes - it never modifies or drops messages, and (unless body logging is on) it
// never decodes a body, so it adds almost no overhead. Which APIs are logged, and which have their
// bodies decoded, is configurable (see WithAPIKeys and WithBodyAPIKeys).
type DebugLogFilter struct {
	logger      *slog.Logger
	headerLevel slog.Level
	bodyLevel   slog.Level
	logBody     bool
	apiKeys     map[int16]bool // nil = log every API
	bodyKeys    map[int16]bool // nil = decode bodies for every logged API
}

// DebugLogOption configures a DebugLogFilter.
type DebugLogOption func(*DebugLogFilter)

// WithLogger overrides the logger. By default the filter uses the connection's context logger.
func WithLogger(l *slog.Logger) DebugLogOption {
	return func(f *DebugLogFilter) { f.logger = l }
}

// WithHeaderLevel sets the level of the one-line per-message summary (default slog.LevelDebug).
func WithHeaderLevel(l slog.Level) DebugLogOption {
	return func(f *DebugLogFilter) { f.headerLevel = l }
}

// WithBody enables decoding and logging the full, pretty-printed message body at the given level
// (TraceLevel is the conventional choice) for every logged API. Without this, bodies are never
// decoded. To decode bodies for only some APIs, use WithBodyAPIKeys instead.
func WithBody(level slog.Level) DebugLogOption {
	return func(f *DebugLogFilter) {
		f.logBody = true
		f.bodyLevel = level
	}
}

// WithAPIKeys restricts all logging - both the header line and the body - to the given API keys.
// By default every API is logged. The keys correspond to the constants in the messages package
// (e.g. messages.Metadata, messages.Produce). Calling it with no keys is a no-op (logs everything).
func WithAPIKeys(keys ...int16) DebugLogOption {
	return func(f *DebugLogFilter) { f.apiKeys = keySet(keys) }
}

// WithBodyAPIKeys enables body logging but only decodes and prints the body for the given API keys.
// This is the cheap way to trace a couple of APIs in detail while still seeing one-line summaries
// for everything else, since only the listed APIs pay the decode cost. The listed APIs are always
// logged at the header line as well, even when WithAPIKeys restricts header logging to a disjoint
// set. The body level defaults to TraceLevel; combine with WithBody to change it.
func WithBodyAPIKeys(keys ...int16) DebugLogOption {
	return func(f *DebugLogFilter) {
		f.logBody = true
		f.bodyKeys = keySet(keys)
	}
}

func keySet(keys []int16) map[int16]bool {
	if len(keys) == 0 {
		return nil
	}
	set := make(map[int16]bool, len(keys))
	for _, k := range keys {
		set[k] = true
	}
	return set
}

// DebugLog builds a filter that logs every RPC. With no options it logs a one-line summary per
// message at debug level using the connection's logger.
func DebugLog(opts ...DebugLogOption) *DebugLogFilter {
	f := &DebugLogFilter{
		headerLevel: slog.LevelDebug,
		bodyLevel:   TraceLevel,
	}
	for _, opt := range opts {
		opt(f)
	}
	return f
}

// OnRequest implements proksy.RequestFilter.
func (f *DebugLogFilter) OnRequest(ctx *proksy.Context, msg *proksy.RequestMessage) (proksy.Action, error) {
	if !f.shouldLog(msg.APIKey()) {
		return proksy.Pass, nil
	}
	log := f.loggerFor(ctx)
	log.Log(ctx.Ctx(), f.headerLevel, "-> request",
		"api", messages.Name(msg.APIKey()),
		"apiKey", msg.APIKey(),
		"apiVersion", msg.APIVersion(),
		"correlationId", msg.CorrelationID(),
		"clientId", clientID(msg.ClientID()),
		"bodySize", msg.BodySize(),
	)
	if f.shouldLogBody(msg.APIKey()) && log.Enabled(ctx.Ctx(), f.bodyLevel) {
		if body, err := msg.Decode(); err == nil {
			log.Log(ctx.Ctx(), f.bodyLevel, body.PrettyPrint())
		} else {
			log.Log(ctx.Ctx(), f.bodyLevel, "body decode failed",
				"api", messages.Name(msg.APIKey()), "apiVersion", msg.APIVersion(), "error", err)
		}
	}
	return proksy.Pass, nil
}

// OnResponse implements proksy.ResponseFilter.
func (f *DebugLogFilter) OnResponse(ctx *proksy.Context, msg *proksy.ResponseMessage) (proksy.Action, error) {
	if !f.shouldLog(msg.APIKey()) {
		return proksy.Pass, nil
	}
	log := f.loggerFor(ctx)
	log.Log(ctx.Ctx(), f.headerLevel, "<- response",
		"api", messages.Name(msg.APIKey()),
		"apiKey", msg.APIKey(),
		"apiVersion", msg.APIVersion(),
		"correlationId", msg.CorrelationID(),
		"clientId", clientID(msg.ClientID()),
		"bodySize", msg.BodySize(),
	)
	if f.shouldLogBody(msg.APIKey()) && log.Enabled(ctx.Ctx(), f.bodyLevel) {
		if body, err := msg.Decode(); err == nil {
			log.Log(ctx.Ctx(), f.bodyLevel, body.PrettyPrint())
		} else {
			log.Log(ctx.Ctx(), f.bodyLevel, "body decode failed",
				"api", messages.Name(msg.APIKey()), "apiVersion", msg.APIVersion(), "error", err)
		}
	}
	return proksy.Pass, nil
}

// shouldLog reports whether the header line should be logged for this API key. An API selected for
// body tracing (WithBodyAPIKeys) is always logged too, even when WithAPIKeys restricts header
// logging to a disjoint set - otherwise the requested body trace could never be reached.
func (f *DebugLogFilter) shouldLog(apiKey int16) bool {
	return f.apiKeys == nil || f.apiKeys[apiKey] || f.bodyKeys[apiKey]
}

// shouldLogBody reports whether the body should be decoded and logged for this API key.
func (f *DebugLogFilter) shouldLogBody(apiKey int16) bool {
	return f.logBody && (f.bodyKeys == nil || f.bodyKeys[apiKey])
}

func (f *DebugLogFilter) loggerFor(ctx *proksy.Context) *slog.Logger {
	if f.logger != nil {
		return f.logger
	}
	return ctx.Logger
}

func clientID(id *string) string {
	if id == nil {
		return ""
	}
	return *id
}
