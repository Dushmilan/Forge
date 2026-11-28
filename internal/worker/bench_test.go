package worker_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Dushmilan/Forge/internal/executor"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/metrics"
	"github.com/Dushmilan/Forge/internal/store"
	"github.com/Dushmilan/Forge/internal/worker"
)

// seedRecords writes n pending records in one file write, so setup never
// competes with the lifecycle the benchmark measures.
func seedRecords(tb testing.TB, n int) *store.Store {
	tb.Helper()
	dir := tb.TempDir()
	m := make(map[string]store.Record, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("bench-%06d", i)
		m[id] = store.Record{ID: id, Command: []string{"true"}, Status: job.StatusPending}
	}
	body, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		tb.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "jobs.json"), body, 0o644); err != nil {
		tb.Fatal(err)
	}
	return store.New(dir)
}

/*
BenchmarkHandle measures the whole lifecycle short of the process: claim, save
running, run the fake, save the terminal record. Heartbeat is disabled because
a ticker goroutine per iteration would measure scheduling noise; V5 already
proves the tick.
*/
func BenchmarkHandle(b *testing.B) {
	st := seedRecords(b, b.N)
	w := worker.New(st,
		runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
			return executor.Result{}, nil
		}),
		worker.Config{MaxAttempts: 1, Timeout: time.Minute},
		noAcquire{}, discardLogger(), metrics.New())
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := fmt.Sprintf("bench-%06d", i)
		w.Handle(context.Background(), store.Record{ID: id, Command: []string{"true"}, Status: job.StatusPending})
	}
	b.StopTimer()
	rec, err := st.Get(fmt.Sprintf("bench-%06d", b.N-1))
	if err != nil {
		b.Fatal(err)
	}
	if rec.Status != job.StatusSucceeded {
		b.Fatalf("last job ended %s, want succeeded", rec.Status)
	}
}
