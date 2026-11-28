package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/Dushmilan/Forge/internal/api"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/metrics"
	"github.com/Dushmilan/Forge/internal/queue"
	"github.com/Dushmilan/Forge/internal/resource"
	"github.com/Dushmilan/Forge/internal/store"
)

const replayKey = "replay-key"

/*
seedAPI builds a server over n pre-seeded records and starts a real consumer.
Without the consumer the 65th POST would block on queue backpressure and the
benchmark would measure a deadlock, not admission.
*/
func seedAPI(b *testing.B, n int) *api.Server {
	b.Helper()
	dir := b.TempDir()
	m := make(map[string]store.Record, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("seed-%04d", i)
		rec := store.Record{ID: id, Command: []string{"echo", "hi"}, Status: job.StatusPending}
		if i == 0 {
			rec.IdempotencyKey = replayKey
		}
		m[id] = rec
	}
	body, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		b.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "jobs.json"), body, 0o644); err != nil {
		b.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	q := queue.New()
	done := make(chan struct{})
	// A no-op handler is a consumer, not a worker: admission is the measured
	// path, so the queue must be draining but must not add job execution cost.
	go func() {
		q.Run(ctx, 1, func(context.Context, store.Record) {})
		close(done)
	}()
	b.Cleanup(func() {
		cancel()
		<-done
	})

	st := store.New(dir)
	return api.New(ctx, q, st, &fakeCanceller{}, resource.New(nil), discardLogger(), metrics.New())
}

var benchSizes = []int{10, 100, 1000}

func BenchmarkPostNew(b *testing.B) {
	body := []byte(`{"command":["echo","hi"]}`)
	for _, n := range benchSizes {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			srv := seedAPI(b, n)
			h := srv.Handler()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				// A fresh key every time: the measured path is admission,
				// and the store file grows exactly as it does in production.
				req := httptest.NewRequest(http.MethodPost, "/jobs", bytes.NewReader(body))
				req.Header.Set("Idempotency-Key", fmt.Sprintf("new-%d", i))
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code != http.StatusAccepted {
					b.Fatalf("POST = %d, want 202 (%s)", rec.Code, rec.Body)
				}
			}
		})
	}
}

func BenchmarkPostReplay(b *testing.B) {
	body := []byte(`{"command":["echo","hi"]}`)
	for _, n := range benchSizes {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			srv := seedAPI(b, n)
			h := srv.Handler()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				req := httptest.NewRequest(http.MethodPost, "/jobs", bytes.NewReader(body))
				req.Header.Set("Idempotency-Key", replayKey)
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					b.Fatalf("replay POST = %d, want 200 (%s)", rec.Code, rec.Body)
				}
			}
		})
	}
}
