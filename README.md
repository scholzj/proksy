# Proksy

A protocol-aware **Apache Kafka proxy library** for Go. Proksy sits on the TCP stream between a
Kafka client and a broker, decodes just enough of the Kafka wire protocol to route messages, and
lets you install **filters** that observe or modify individual Kafka RPCs in either direction.

It is built on the [`go-kafka-protocol`](https://github.com/scholzj/go-kafka-protocol) codec and is
the reusable core behind tools like [Kekspose](https://github.com/scholzj/kekspose-go).

## Concepts

- **Engine** — a reusable proxy configured with an ordered chain of filters. Configure it (the
  `With*` options) before the first `Proxy`/`Serve` call, then treat it as immutable; once configured
  it runs many connections concurrently. Filter instances are shared across those connections, so a
  stateful filter must be safe for concurrent use (keep per-connection state in the `Context`).
- **Filter** — a `RequestFilter` and/or `ResponseFilter` that is handed each message and returns an
  `Action` (`Pass`, `Drop`, or `Close`). Filters may also implement `APIKeyInterest` (to be
  consulted only for specific API keys) and `ConnAware` (for per-connection lifecycle).
- **Lazy decode** — message headers are always parsed cheaply, but a body is decoded only when a
  filter asks for it, and re-encoded only when a filter modifies it. A message no filter touches is
  forwarded as its **original wire bytes**, untouched.
- **Fail open** — a body that cannot be decoded (e.g. a newer-than-supported API version) is
  forwarded raw rather than breaking the connection.
- **Hardened** — a panic in a filter callback (`OnRequest`/`OnResponse`, `InterestedAPIKeys`,
  `OnConnOpen`) closes only its own connection (never the process); an `OnConnClose` panic is logged,
  since teardown is already underway. Decoding
  arbitrary/malicious bytes cannot trigger a runaway allocation; a truncated frame is rejected rather
  than forwarded as a valid shorter one; frames are capped at a safe default size (100 MiB, matching
  Kafka's `socket.request.max.bytes`, tunable via `WithMaxFrameSize`) so a corrupt length prefix
  cannot drive an unbounded allocation; and `WithMaxPendingRequests` bounds per-connection memory by
  in-flight request count. Both decode paths are fuzz-tested.

## Usage

```go
import (
    "github.com/scholzj/proksy"
    "github.com/scholzj/proksy/filter"
)

engine := proksy.NewEngine(
    filter.DebugLog(),                       // log every RPC
    filter.HostRewrite(func(nodeID int32) (string, int32, bool) {
        return "localhost", advertisedPort(nodeID), true   // redirect clients back through us
    }),
)

// You own the client connection and how the broker is reached (plain TCP, TLS, k8s port-forward...).
engine.Proxy(ctx, clientConn, brokerConn)
```

For a standalone plain-TCP proxy, the convenience layer owns the accept/dial loop:

```go
engine.Serve(ctx, listener, proksy.TCPDialer("broker:9092"))
```

### Writing a filter

The ergonomic way to rewrite a specific RPC is a typed helper — it decodes the right struct, hands
you a typed pointer to mutate, and re-encodes it for you:

```go
import (
    "github.com/scholzj/go-kafka-protocol/api/metadata"
    "github.com/scholzj/go-kafka-protocol/messages"
    "github.com/scholzj/proksy"
)

f := proksy.OnResponseOf(messages.Metadata,
    func(ctx *proksy.Context, r *metadata.MetadataResponse) (proksy.Action, error) {
        host := "localhost"
        for i := range *r.Brokers {
            (*r.Brokers)[i].Host = &host
        }
        return proksy.Pass, nil
    })
```

For observation, metrics, or raw-byte work, implement `RequestFilter`/`ResponseFilter` directly (or
wrap a func with `RequestFilterFunc`/`ResponseFilterFunc`) and call `msg.Decode()` only if needed.

## Example

```bash
go run ./examples/tcpproxy -listen :19092 -broker localhost:9092 -rewrite -v
```

## Built-in filters (`proksy/filter`)

- **`DebugLog`** — logs a one-line summary of every RPC (API name, version, correlation ID, sizes),
  and optionally the full pretty-printed body at a trace level. Configurable per API key:

  ```go
  filter.DebugLog(
      filter.WithAPIKeys(messages.Metadata, messages.FindCoordinator), // only log these APIs
      filter.WithBodyAPIKeys(messages.Metadata),                       // decode bodies only for Metadata
  )
  ```

  `WithAPIKeys` restricts logging entirely to the listed APIs; `WithBodyAPIKeys` keeps one-line
  headers for everything but pays the body-decode cost only for the listed APIs (or use `WithBody`
  to decode every logged API). Bodies are only ever decoded when their level is actually enabled.
- **`HostRewrite`** — rewrites the broker host/port advertised to clients across every response that
  carries broker addresses: `Metadata`, `FindCoordinator`, `DescribeCluster`, and the
  `NodeEndpoints` leader hints in `Produce`, `Fetch`, `ShareFetch`, and `ShareAcknowledge`.

## Development

Proksy builds against a local checkout of `go-kafka-protocol` via a `replace` directive (it needs
that library's generated `messages` registry and `protocol.RequestBody`/`ResponseBody` interfaces).

```bash
go build ./... && go vet ./... && go test -race ./...
```

## License

Licensed under the [Apache License, Version 2.0](./LICENSE).
