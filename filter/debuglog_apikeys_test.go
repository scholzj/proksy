package filter_test

import (
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/scholzj/go-kafka-protocol/api/metadata"
	"github.com/scholzj/go-kafka-protocol/messages"
	"github.com/scholzj/proksy"
	"github.com/scholzj/proksy/filter"
)

// runMetadataExchange drives one Metadata request+response through an engine built from the given
// DebugLog options and returns everything that was logged.
func runMetadataExchange(t *testing.T, opts ...filter.DebugLogOption) string {
	t.Helper()
	const version int16 = 1

	logs := &lockedBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: filter.TraceLevel}))
	opts = append(opts, filter.WithLogger(logger))

	e := proksy.NewEngine(filter.DebugLog(opts...))
	h := newTestHarness(t, e)

	req := metadataRequestBytes(t, 1, version)
	go func() { _, _ = h.client.Write(req) }()
	if _, err := io.ReadFull(h.broker, make([]byte, len(req))); err != nil {
		t.Fatalf("broker read request: %v", err)
	}

	internal := "internal-broker.svc"
	go func() {
		_, _ = h.broker.Write(metadataResponseBytes(t, 1, version, []metadata.MetadataResponseBroker{
			{NodeId: 1, Host: &internal, Port: 9092},
		}))
	}()
	// Read the forwarded response so the response side runs (and logs) before we inspect the buffer.
	_ = decodeMetadataResponse(t, h.client, version)

	return logs.String()
}

func TestDebugLogAPIKeysFiltersOutOtherAPIs(t *testing.T) {
	// Only Produce is logged, so the Metadata exchange should produce no log output at all.
	out := runMetadataExchange(t, filter.WithAPIKeys(messages.Produce))
	if strings.Contains(out, "Metadata") {
		t.Errorf("Metadata should have been filtered out, but was logged:\n%s", out)
	}
}

func TestDebugLogAPIKeysIncludesSelectedAPI(t *testing.T) {
	out := runMetadataExchange(t, filter.WithAPIKeys(messages.Metadata))
	if !strings.Contains(out, "api=Metadata") {
		t.Errorf("Metadata should have been logged, got:\n%s", out)
	}
}

func TestDebugLogBodyAPIKeysOnlyDecodesSelected(t *testing.T) {
	// Header logged for all, but bodies only for Produce: a Metadata exchange logs its header line
	// (api=Metadata) but never the decoded body (which PrettyPrint renders as "MetadataResponse{...").
	out := runMetadataExchange(t, filter.WithBodyAPIKeys(messages.Produce))
	if !strings.Contains(out, "api=Metadata") {
		t.Errorf("expected the Metadata header line to be logged, got:\n%s", out)
	}
	if strings.Contains(out, "MetadataResponse:") || strings.Contains(out, "MetadataRequest:") {
		t.Errorf("Metadata body should not have been decoded/logged, got:\n%s", out)
	}
}

func TestDebugLogBodyAPIKeysDecodesSelected(t *testing.T) {
	out := runMetadataExchange(t, filter.WithBodyAPIKeys(messages.Metadata))
	if !strings.Contains(out, "MetadataResponse:") {
		t.Errorf("expected the Metadata body to be decoded and logged, got:\n%s", out)
	}
}

func TestDebugLogBodyAPIKeysDisjointFromHeaderKeys(t *testing.T) {
	// Header logging is restricted to Produce, but Metadata bodies are traced. The traced API must
	// still be logged (header and body) even though it is not in the header-only set - otherwise the
	// requested trace would be silently dropped.
	out := runMetadataExchange(t, filter.WithAPIKeys(messages.Produce), filter.WithBodyAPIKeys(messages.Metadata))
	if !strings.Contains(out, "api=Metadata") {
		t.Errorf("expected the Metadata header line to be logged, got:\n%s", out)
	}
	if !strings.Contains(out, "MetadataResponse:") {
		t.Errorf("expected the Metadata body to be decoded and logged, got:\n%s", out)
	}
}
