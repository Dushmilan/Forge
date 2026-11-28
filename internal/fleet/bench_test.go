package fleet_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Dushmilan/Forge/internal/executor"
	"github.com/Dushmilan/Forge/internal/fleet"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/metrics"
	"github.com/Dushmilan/Forge/internal/queue"
	"github.com/Dushmilan/Forge/internal/resource"
	"github.com/Dushmilan/Forge/internal/store"
)

// BenchmarkFleetRoundTrip measures the coordination harness itself: one
// admission, one long-poll claim, one heartbeat, and one completion over a
// loopback socket with JSON on both ends. The executor is deliberately
// absent — a real command's cost belongs to the kernel, as V10's policy says
// — so the number is the price of the fleet's bookkeeping. Each iteration
// adds a record, so the store's file grows as in BenchmarkCreate.
func BenchmarkFleetRoundTrip(b *testing.B) {
	b.ReportAllocs()

	st := store.New(b.TempDir())
	q := queue.New()
	pool := resource.New(nil)
	srv := fleet.New(q, st, pool, fleet.Config{
		MaxAttempts: 1,
		Backoff:     time.Millisecond,
		LeaseTTL:    time.Minute,
	}, discardLogger(), metrics.New())
	ts := httptest.NewServer(srv.Handler())
	b.Cleanup(ts.Close)

	c := fleet.NewClient(ts.URL, "bench", fleet.ClientConfig{
		Take:      1,
		Timeout:   time.Second,
		Heartbeat: time.Second,
		Log:       discardLogger(),
	})
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := fmt.Sprintf("job-%06d", i)
		rec, _, err := st.Create(store.Record{
			ID:      id,
			Command: []string{"true"},
			Status:  job.StatusPending,
		})
		if err != nil {
			b.Fatalf("create %s: %v", id, err)
		}
		if err := q.Enqueue(ctx, rec); err != nil {
			b.Fatalf("enqueue %s: %v", id, err)
		}
		claimed, ok, err := c.Claim(ctx, time.Second)
		if err != nil || !ok {
			b.Fatalf("claim %s: ok=%v err=%v", id, ok, err)
		}
		if err := c.Heartbeat(ctx, claimed.ID, claimed.LeaseToken); err != nil {
			b.Fatalf("heartbeat %s: %v", id, err)
		}
		if err := c.Complete(ctx, claimed.ID, claimed.LeaseToken, executor.Result{ExitCode: 0}, ""); err != nil {
			b.Fatalf("complete %s: %v", id, err)
		}
	}
	b.StopTimer()

	last, err := st.Get(fmt.Sprintf("job-%06d", b.N-1))
	if err != nil {
		b.Fatalf("get last: %v", err)
	}
	if last.Status != job.StatusSucceeded {
		b.Fatalf("last record = %s, want succeeded", last.Status)
	}
}
