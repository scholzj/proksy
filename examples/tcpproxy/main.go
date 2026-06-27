// Command tcpproxy is a minimal standalone Kafka proxy built on proksy. It listens on a local
// address and forwards every connection to a single upstream broker, logging each RPC and (with
// -rewrite) rewriting the broker addresses the cluster advertises back to the listen address.
//
// It is intentionally tiny - a single broker, no TLS, no discovery - to show the shape of the
// library. Real deployments (such as Kekspose) call Engine.Proxy directly with their own accept
// loop and broker connections.
//
//	go run ./examples/tcpproxy -listen :19092 -broker localhost:9092 -v
package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/scholzj/proksy"
	"github.com/scholzj/proksy/filter"
)

func main() {
	listenAddr := flag.String("listen", ":19092", "local address to listen on")
	brokerAddr := flag.String("broker", "localhost:9092", "upstream broker address host:port")
	rewrite := flag.Bool("rewrite", false, "rewrite advertised broker addresses to the listen address")
	verbose := flag.Bool("v", false, "verbose: log every RPC at debug level")
	flag.Parse()

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	filters := []any{filter.DebugLog()}
	if *rewrite {
		host, port := splitHostPort(*listenAddr, logger)
		// Every node is advertised as the proxy's own listen address. A single-broker proxy only
		// ever sees that one node, so the node ID is irrelevant here.
		filters = append(filters, filter.HostRewrite(func(int32) (string, int32, bool) {
			return host, port, true
		}))
	}

	engine := proksy.NewEngine(filters...).WithLogger(logger)

	listener, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		logger.Error("listen", "error", err)
		os.Exit(1)
	}
	logger.Info("proxying", "listen", listener.Addr().String(), "broker", *brokerAddr)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := engine.Serve(ctx, listener, proksy.TCPDialer(*brokerAddr)); err != nil {
		logger.Error("serve", "error", err)
		os.Exit(1)
	}
}

// splitHostPort splits a listen address into a host advertised to clients (defaulting to localhost
// when the listen host is empty or a wildcard) and a port.
func splitHostPort(addr string, logger *slog.Logger) (string, int32) {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		logger.Error("invalid listen address", "addr", addr, "error", err)
		os.Exit(1)
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "localhost"
	}
	port, err := strconv.Atoi(strings.TrimSpace(portStr))
	if err != nil {
		logger.Error("invalid listen port", "port", portStr, "error", err)
		os.Exit(1)
	}
	return host, int32(port)
}
