# AGENTS.md

Guidance for working in **proksy**, a protocol-aware Apache Kafka proxy library for Go
(`github.com/scholzj/proksy`). For the user-facing overview, usage, and filter docs see
[`README.md`](./README.md); this file is the engineering context that isn't obvious from the code.

## Build / test

```bash
go build ./... && go vet ./... && go test -race ./...
```

Always run with `-race` — the proxy runs two goroutines per connection over a shared correlation
store, so data races are the most likely class of regression. Keep everything `gofmt`-clean.

## Upstream dependencies (important)

Proksy is the reusable core extracted from [Kekspose](https://github.com/scholzj/kekspose-go) and
sits on top of two sibling repos:

- **`go-kafka-protocol`** — the wire-protocol codec. Provides `protocol.ReadRequest`/`ReadResponse`,
  `(*Request).Write`/`(*Response).Write` (all framing is internal here — filters never touch socket
  bytes), the per-API `api/<name>` structs, and the **generated `messages` leaf package**
  (`NewRequestBody`/`NewResponseBody`/`Name`/`VersionRange` + named API-key constants like
  `messages.Metadata`). The `RequestBody`/`ResponseBody` interfaces live in `protocol` itself.
  Proksy depends on this via a `replace` directive pointing at a local checkout.
- **`go-kafka-generator`** — Java generator that emits both `apis/apis.go` and the `messages`
  registry from the Kafka JSON specs. The API-key→struct registry is **generated**, not hand-written
  — if a new API key or version range is needed, it comes from regenerating upstream, not from
  editing tables here.

## Architecture

One `Engine` (an ordered chain of filters) drives each connection via `Proxy(ctx, client, broker)`.
The embedder owns the broker transport (plain TCP, TLS, k8s port-forward); proksy is handed an
`io.ReadWriteCloser`. `Serve` + `TCPDialer` are thin convenience sugar over `Proxy`.

Per connection, two goroutines:
- **client→broker**: read request, run request filters, then — only when actually forwarding —
  record `correlationId → RequestHeader` in the `CorrelationStore` immediately **before** the write
  to the broker. Recording must come after the filters (a dropped/closed request must not leave a
  dangling correlation entry no response will ever clear) but before the write completes, since the
  response side may race to read the entry. Duplicate in-flight correlation IDs are rejected
  (`SetIfAbsent`) so a reused ID cannot overwrite a pending header.
- **broker→client**: read response using the correlation store (responses carry no API key/version
  on the wire — the correlated request header is required to decode), **delete** the correlation
  entry, run response filters, write to client.

The `CorrelationStore` is mutex-guarded and shared between the two goroutines.

### Code layout

- `engine.go` — `Engine`, `Proxy`, per-direction loops, `Serve`/dialers, filter-call wrappers.
- `context.go` — `Context`, `Connection`, `Attr`.
- `message.go` — `RequestMessage`/`ResponseMessage`: lazy decode + dirty tracking.
- `filter.go` — filter interfaces, `Action`, `Direction`, func adapters, `OnRequestOf`/`OnResponseOf`
  typed helpers.
- `correlation.go` — `CorrelationStore`.
- `filter/` — built-in filters: `debuglog.go`, `hostrewrite.go`.
- `examples/tcpproxy` — standalone plain-TCP proxy main.

## Invariants — do not break these

- **Lazy decode + dirty tracking.** The header is always parsed (needed for routing + correlation),
  but a body is decoded only when a filter asks, and re-encoded only when a filter mutates it. An
  untouched message is forwarded as its **original wire bytes**. Don't add unconditional decode/
  re-encode — it costs CPU and risks corrupting bodies we don't fully understand.
- **Fail open on bodies.** If a body can't be decoded (newer API version, unexpected tagged field),
  forward it **raw** rather than dropping the connection. `VersionRange` from `messages` exists to
  detect out-of-range versions up front. Header-parse failure, by contrast, is fatal — the stream is
  desynced.
- **Never desync the frame.** Only `protocol.ReadRequest`/`Write` touch framing. Filters see decoded
  bodies, never raw socket bytes.
- **Set `ApiVersion` before `Write`.** The API structs require it; the typed helpers set it
  automatically from the header. Hand-rolled encode paths must too.
- **Correlation lifetime.** Store on request, delete on response read. `WithMaxPendingRequests`
  bounds the store so a non-responding broker / desync can't grow it unbounded.

## Hardening (already in place — keep it)

- Every user callback is wrapped so a **panic closes only its own connection**, never the process:
  `OnRequest`/`OnResponse`, `InterestedAPIKeys`, the `ConnAware` lifecycle hooks, and the
  `WithErrorHandler` handler. An `OnConnOpen` panic tears the connection down before proxying starts;
  an `OnConnClose` panic is logged (teardown is already underway).
- Frames are read with `io.ReadFull` into a single buffer, so a peer that closes mid-frame is
  rejected (`io.ErrUnexpectedEOF`) rather than forwarded as a valid shorter frame.
- Decode paths must not allocate from an attacker-controlled wire length: `readFrameBytes` caps the
  declared frame size at `WithMaxFrameSize` (default `DefaultMaxFrameSize`, 100 MiB) before
  allocating, and the per-field bounded-allocation fix lives upstream in `go-kafka-protocol`'s
  `types.go`. The request filter decodes untrusted client bytes — treat the decode path as an attack
  surface.
- `Decode` checks `messages.VersionRange` and fails open (forwards raw) on an out-of-range version,
  so a newer-than-supported message is never partially decoded and re-encoded with fields dropped.
- `FuzzRequestDecode`/`FuzzResponseDecode` cover the read+decode paths.

## Deferred to v2

Short-circuit (synthesize a response without hitting the broker) and request injection. `Action` is
an extensible enum and all message handling goes through the `Message` abstraction so these can be
added without breaking the API.
