package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Dushmilan/Forge/internal/api"
	"github.com/Dushmilan/Forge/internal/executor"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/metrics"
	"github.com/Dushmilan/Forge/internal/queue"
	"github.com/Dushmilan/Forge/internal/resource"
	"github.com/Dushmilan/Forge/internal/store"
	"github.com/Dushmilan/Forge/internal/worker"
)

// fakeRunner satisfies executor.Runner without starting a process: the
// pipeline benchmark measures forge, and a real fork/exec would measure the
// kernel. The worker test package has the same seam; package main gets its
// own so the benchmark stands alone.
type fakeRunner func(context.Context, job.Job) (executor.Result, error)

func (f fakeRunner) Run(ctx context.Context, j job.Job) (executor.Result, error) { return f(ctx, j) }

/*
BenchmarkPipeline is V9's wiring under load: POST → queue → worker pool →
store, with the real API handler, the real pool, and a fake process. Each
iteration submits a batch of n jobs and waits on a completion channel until
every Handle has returned — channels, not sleeps, keep the drain honest.
*/
func BenchmarkPipeline(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("jobs=%d", n), func(b *testing.B) {
			ctx, cancel := context.WithCancel(context.Background())
			log := slog.New(slog.NewTextHandler(io.Discard, nil))
			st := store.New(b.TempDir())
			q := queue.New()
			met := metrics.New()
			pool := resource.New(nil)
			w := worker.New(st,
				fakeRunner(func(context.Context, job.Job) (executor.Result, error) {
					return executor.Result{}, nil
				}),
				worker.Config{MaxAttempts: 1, Timeout: time.Minute},
				pool, log, met)

			// Buffered for one batch: a worker never blocks delivering a
			// completion while the benchmark submits the next batch.
			completions := make(chan struct{}, n)
			done := make(chan struct{})
			h := api.New(ctx, q, st, w, pool, log, met).Handler()
			go func() {
				q.Run(ctx, 4, func(c context.Context, rec store.Record) {
					w.Handle(c, rec)
					completions <- struct{}{}
				})
				close(done)
			}()
			b.Cleanup(func() {
				cancel()
				<-done
			})

			body := []byte(`{"command":["true"]}`)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for j := 0; j < n; j++ {
					req := httptest.NewRequest(http.MethodPost, "/jobs", bytes.NewReader(body))
					req.Header.Set("Idempotency-Key", fmt.Sprintf("%d-%d", i, j))
					rec := httptest.NewRecorder()
					h.ServeHTTP(rec, req)
					if rec.Code != http.StatusAccepted {
						b.Fatalf("POST = %d, want 202 (%s)", rec.Code, rec.Body)
					}
				}
				for j := 0; j < n; j++ {
					<-completions // one signal per finished Handle, final save included
				}
			}
			b.StopTimer()

			all, err := st.List()
			if err != nil {
				b.Fatal(err)
			}
			if len(all) != n*b.N {
				b.Fatalf("stored %d records, want %d", len(all), n*b.N)
			}
			for _, rec := range all {
				if rec.Status != job.StatusSucceeded {
					b.Fatalf("job %s ended %s, want succeeded", rec.ID, rec.Status)
				}
			}
			b.ReportMetric(float64(n*b.N)/b.Elapsed().Seconds(), "jobs/sec")
		})
	}
}
