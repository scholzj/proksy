package filter_test

import (
	"bytes"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/scholzj/proksy"
	"github.com/scholzj/proksy/filter"
)

// lockedBuffer is an io.Writer safe for concurrent use, so the test can read what the engine's
// background goroutine logged without racing.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestDebugLogLogsAndPassesThrough(t *testing.T) {
	const version int16 = 1

	logs := &lockedBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	e := proksy.NewEngine(filter.DebugLog(filter.WithLogger(logger)))
	h := newTestHarness(t, e)

	// Send a Metadata request; the forwarded bytes must be byte-identical (DebugLog only observes).
	req := metadataRequestBytes(t, 55, version)
	go func() { _, _ = h.client.Write(req) }()
	got := make([]byte, len(req))
	if _, err := io.ReadFull(h.broker, got); err != nil {
		t.Fatalf("broker read request: %v", err)
	}
	if !bytes.Equal(got, req) {
		t.Errorf("DebugLog must not modify forwarded bytes")
	}

	if out := logs.String(); !strings.Contains(out, "api=Metadata") {
		t.Errorf("expected log to mention the API name, got:\n%s", out)
	}
}
