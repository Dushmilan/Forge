package fleet_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Dushmilan/Forge/internal/executor"
	"github.com/Dushmilan/Forge/internal/fleet"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/recovery"
	"github.com/Dushmilan/Forge/internal/store"
)

// e2e is a whole fleet over a real socket: the real store, queue, pool, and
// server behind httptest, plus a real client and the real sandboxed executor.
// Completion is signalled through completions, and expiry is driven by
// recovery.Sweep with a chosen now — the suite never sleeps.
type e2e struct {
	env         *env
	url         string
	completions chan store.Record
}

// newE2E wraps the fleet handler so every successful complete lands on a
// channel; a test that waits on completions is waiting on real work, not on
// the clock.
func newE2E(t *testing.T, cfg fleet.Config) *e2e {
	t.Helper()
	e := newEnv(t, cfg, nil)
	done := make(chan store.Record, 8)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := httptest.NewRecorder()
		e.h.ServeHTTP(rec, r)
		if r.URL.Path == "/complete" && rec.Code == http.StatusOK {
			var finished store.Record
			if err := json.Unmarshal(rec.Body.Bytes(), &finished); err == nil {
				done <- finished
			}
		}
		for k, v := range rec.Header() {
			w.Header()[k] = v
		}
		w.WriteHeader(rec.Code)
		_, _ = w.Write(rec.Body.Bytes())
	})
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return &e2e{env: e, url: srv.URL, completions: done}
}

// seedCmd admits a pending record with an exact command.
func (e *e2e) seedCmd(id string, command ...string) store.Record {
	e.env.t.Helper()
	rec, _, err := e.env.st.Create(store.Record{
		ID:      id,
		Command: command,
		Status:  job.StatusPending,
	})
	if err != nil {
		e.env.t.Fatalf("seed %s: %v", id, err)
	}
	if err := e.env.q.Enqueue(e.env.ctx, rec); err != nil {
		e.env.t.Fatalf("enqueue %s: %v", id, err)
	}
	return rec
}

// newE2EClient wires a real client against this server with the real
// executor sandboxed under the test's temp dir.
func newE2EClient(t *testing.T, url string, timeout time.Duration) *fleet.Client {
	t.Helper()
	return fleet.NewClient(url, "w-e2e", fleet.ClientConfig{
		Take:      1,
		Timeout:   timeout,
		Heartbeat: 10 * time.Millisecond,
		Exec:      executor.Executor{SandboxRoot: t.TempDir()},
		Log:       discardLogger(),
	})
}

// TestE2ESuccessfulCommand runs a real process through the whole pipeline:
// queue -> claim -> sandbox -> heartbeat -> complete -> succeeded.
func TestE2ESuccessfulCommand(t *testing.T) {
	e := newE2E(t, fleet.Config{MaxAttempts: 2, Backoff: 5 * time.Millisecond, LeaseTTL: time.Minute})
	e.seedCmd("ok", "true")

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = newE2EClient(t, e.url, time.Second).Run(ctx) }()

	finished := <-e.completions
	if finished.Status != job.StatusSucceeded {
		t.Fatalf("finished status = %s, want succeeded", finished.Status)
	}
	if finished.Attempts != 1 {
		t.Fatalf("attempts = %d, want 1", finished.Attempts)
	}
	if finished.LeaseOwner != "" {
		t.Fatalf("lease owner = %q, want cleared", finished.LeaseOwner)
	}

	stored, err := e.env.st.Get("ok")
	if err != nil {
		t.Fatalf("get ok: %v", err)
	}
	if stored.Status != job.StatusSucceeded || stored.Result.Stdout != "" {
		t.Fatalf("stored = %+v, want succeeded", stored)
	}
}

// TestE2EFailingCommandRetriesThenFails pins the server-side budget: the
// first failure answers pending with a ReadyAt, the client waits for it, and
// the second failure exhausts MaxAttempts.
func TestE2EFailingCommandRetriesThenFails(t *testing.T) {
	e := newE2E(t, fleet.Config{MaxAttempts: 2, Backoff: 5 * time.Millisecond, LeaseTTL: time.Minute})
	e.seedCmd("bad", "false")

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = newE2EClient(t, e.url, time.Second).Run(ctx) }()

	first := <-e.completions
	if first.Status != job.StatusPending {
		t.Fatalf("first finish status = %s, want pending retry", first.Status)
	}
	if first.ReadyAt == nil {
		t.Fatal("first finish has no ReadyAt, want a backoff schedule")
	}
	if first.Attempts != 1 {
		t.Fatalf("first finish attempts = %d, want 1", first.Attempts)
	}

	second := <-e.completions
	if second.Status != job.StatusFailed {
		t.Fatalf("second finish status = %s, want failed", second.Status)
	}
	if second.Attempts != 2 {
		t.Fatalf("second finish attempts = %d, want 2", second.Attempts)
	}
}

// TestE2ETimeoutConsumesARetry pins the classification: a remote attempt that
// times out is a failed attempt, not a cancellation — only delete marks
// cancelled. With MaxAttempts 1 the timeout is terminal.
func TestE2ETimeoutConsumesARetry(t *testing.T) {
	e := newE2E(t, fleet.Config{MaxAttempts: 1, Backoff: 5 * time.Millisecond, LeaseTTL: time.Minute})
	e.seedCmd("slow", "sleep", "5")

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = newE2EClient(t, e.url, 50*time.Millisecond).Run(ctx) }()

	finished := <-e.completions
	if finished.Status != job.StatusFailed {
		t.Fatalf("finished status = %s, want failed", finished.Status)
	}
	if finished.Attempts != 1 {
		t.Fatalf("attempts = %d, want 1", finished.Attempts)
	}
}

// TestE2EKillTheWorker is the zombie that runs forever: the worker claims and
// then dies. Sweep with a future now requeues the record under a fresh token,
// the dead worker's late complete is fenced out, and the next claim gets the
// new token.
func TestE2EKillTheWorker(t *testing.T) {
	e := newE2E(t, fleet.Config{MaxAttempts: 5, Backoff: 5 * time.Millisecond, LeaseTTL: 10 * time.Second})
	e.seedCmd("z", "true")
	c := newE2EClient(t, e.url, time.Second)
	ctx := context.Background()

	claimed, ok, err := c.Claim(ctx, 100*time.Millisecond)
	if err != nil || !ok {
		t.Fatalf("claim = (%v, %v), want the seeded record", ok, err)
	}
	if claimed.LeaseToken != 1 {
		t.Fatalf("claim token = %d, want 1", claimed.LeaseToken)
	}

	// The worker goes silent: backdate its last heartbeat instead of
	// sleeping, then sweep at the real clock so the requeue's ReadyAt lands
	// in the near future where Next's timer can release it.
	if err := e.env.st.Touch("z", claimed.LeaseToken, time.Now().Add(-11*time.Second)); err != nil {
		t.Fatalf("backdate heartbeat: %v", err)
	}

	expired, err := recovery.Sweep(e.env.st, recovery.Config{
		MaxAttempts: 5,
		LeaseTTL:    10 * time.Second,
		Backoff:     5 * time.Millisecond,
	}, time.Now())
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if len(expired) != 1 || expired[0].ID != "z" {
		t.Fatalf("swept %+v, want z", expired)
	}
	if expired[0].Status != job.StatusPending || expired[0].LeaseToken != 2 || expired[0].LeaseOwner != "" {
		t.Fatalf("expired = %+v, want pending token 2 owner empty", expired[0])
	}
	// The wiring re-enqueues swept records; do the same here.
	if err := e.env.q.Enqueue(e.env.ctx, expired[0]); err != nil {
		t.Fatalf("enqueue swept: %v", err)
	}

	// The dead attempt reports late and is fenced out.
	err = c.Complete(ctx, claimed.ID, claimed.LeaseToken, executor.Result{ExitCode: 0}, "")
	if !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("late complete err = %v, want ErrLeaseLost", err)
	}

	next, ok, err := c.Claim(ctx, 100*time.Millisecond)
	if err != nil || !ok {
		t.Fatalf("reclaim = (%v, %v), want the requeued record", ok, err)
	}
	if next.LeaseToken != 3 {
		t.Fatalf("reclaim token = %d, want 3", next.LeaseToken)
	}
}

// TestE2ECancelledPendingIsNeverClaimed pins the cancel-beats-claim race: a
// cancelled pending record still in the queue is popped, refuses the claim,
// and is dropped instead of re-pushed.
func TestE2ECancelledPendingIsNeverClaimed(t *testing.T) {
	e := newE2E(t, fleet.Config{MaxAttempts: 2, Backoff: 5 * time.Millisecond, LeaseTTL: time.Minute})
	e.seedCmd("gone", "true")
	if _, err := e.env.st.CancelLease("gone"); err != nil {
		t.Fatalf("cancel lease: %v", err)
	}

	rec, ok, err := newE2EClient(t, e.url, time.Second).Claim(context.Background(), 20*time.Millisecond)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if ok || rec.ID != "" {
		t.Fatalf("claim = (%+v, %v), want nothing", rec, ok)
	}
	if e.env.q.Depth() != 0 {
		t.Fatalf("queue depth = %d, want 0 (cancelled record must not be re-pushed)", e.env.q.Depth())
	}
}
