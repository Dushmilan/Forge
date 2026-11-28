package store_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/store"
)

/*
seedStore writes n records as ONE JSON document. Seeding with n Create calls
would be O(n²) whole-file writes and would measure setup, not the operation
under test. The file is written before New, which is the construct-after-write
order every existing store test already uses.
*/
func seedStore(tb testing.TB, n int, status job.Status) *store.Store {
	tb.Helper()
	dir := tb.TempDir()
	m := make(map[string]store.Record, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("seed-%04d", i)
		m[id] = store.Record{
			ID: id, Command: []string{"true"}, Status: status,
			IdempotencyKey: fmt.Sprintf("key-%04d", i),
		}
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

var benchSizes = []int{10, 100, 1000}

func BenchmarkCreate(b *testing.B) {
	for _, n := range benchSizes {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			st := seedStore(b, n, job.StatusPending)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				// Admission grows the file by design: the cost of the i-th
				// create is the cost of a file with n+i records. That growth
				// IS the workload a long-running Forge pays.
				rec := store.Record{
					ID: fmt.Sprintf("new-%d", i), Command: []string{"true"},
					Status: job.StatusPending, IdempotencyKey: fmt.Sprintf("newkey-%d", i),
				}
				if _, _, err := st.Create(rec); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkSave(b *testing.B) {
	for _, n := range benchSizes {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			st := seedStore(b, n, job.StatusPending)
			// One existing record, updated in place: the worker's steady state.
			rec := store.Record{ID: "seed-0000", Command: []string{"true"}, Status: job.StatusRunning, Attempts: 1}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := st.Save(rec); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkHeartbeat(b *testing.B) {
	for _, n := range benchSizes {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			st := seedStore(b, n, job.StatusRunning)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := st.Heartbeat("seed-0000", time.Now()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
