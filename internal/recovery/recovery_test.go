package recovery_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/recovery"
	"github.com/Dushmilan/Forge/internal/store"
)

func seed(t *testing.T, st *store.Store, recs ...store.Record) {
	t.Helper()
	for _, rec := range recs {
		if err := st.Save(rec); err != nil {
			t.Fatalf("seed %s: %v", rec.ID, err)
		}
	}
}

/*
TestRecoverRepairsOrphans pins the startup table: an interrupted running job
with budget left is requeued at its persisted attempt count, a pending record
is requeued unchanged, an exhausted one fails, and terminal records are
untouched.
*/
func TestRecoverRepairsOrphans(t *testing.T) {
	st := store.New(t.TempDir())
	seed(t, st,
		store.Record{ID: "a-pending", Status: job.StatusPending},
		store.Record{ID: "b-running", Status: job.StatusRunning, Attempts: 1},
		store.Record{ID: "c-spent", Status: job.StatusRunning, Attempts: 3},
		store.Record{ID: "d-done", Status: job.StatusSucceeded, Attempts: 1},
	)

	got, err := recovery.Recover(st, recovery.Config{MaxAttempts: 3})
	if err != nil {
		t.Fatalf("Recover() error: %v", err)
	}

	if len(got) != 2 || got[0].ID != "a-pending" || got[1].ID != "b-running" {
		t.Fatalf("requeue = %+v, want a-pending then b-running", got)
	}
	if got[1].Attempts != 1 {
		t.Errorf("requeued Attempts = %d, want 1 — recovery must not reset the budget", got[1].Attempts)
	}

	b, _ := st.Get("b-running")
	if b.Status != job.StatusPending {
		t.Errorf("b-running status = %v, want pending", b.Status)
	}
	if b.Err == "" {
		t.Error("b-running Err is empty, want the interruption recorded")
	}

	c, _ := st.Get("c-spent")
	if c.Status != job.StatusFailed {
		t.Errorf("c-spent status = %v, want failed", c.Status)
	}

	d, _ := st.Get("d-done")
	if d.Status != job.StatusSucceeded || d.Err != "" {
		t.Errorf("d-done = %+v, want untouched", d)
	}
}

/*
TestRecoverIsIdempotent pins that a second start with nothing to repair does
not rewrite or requeue anything: recovery must be safe to run on every boot.
*/
func TestRecoverIsIdempotent(t *testing.T) {
	st := store.New(t.TempDir())
	seed(t, st, store.Record{ID: "done", Status: job.StatusSucceeded})

	got, err := recovery.Recover(st, recovery.Config{MaxAttempts: 3})
	if err != nil {
		t.Fatalf("Recover() error: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("requeue = %+v, want none", got)
	}
}

/*
TestRecoverFailsLoudlyOnCorruptStore pins honesty at startup: unknown state
must be an error, never an empty queue that silently serves.
*/
func TestRecoverFailsLoudlyOnCorruptStore(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "jobs.json"), []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := recovery.Recover(store.New(dir), recovery.Config{MaxAttempts: 3}); err == nil {
		t.Fatal("Recover(corrupt) = nil, want an error")
	}
}

/*
TestSweepExpiresStaleLease pins the live-recovery contract: a running record
whose heartbeat is older than the TTL is presumed dead, and expiry must both
requeue it with the server-side backoff and bump the fence so the dead
worker's late writes are rejected (the lease-owner clearing is the fence
invariant, and the token bump is what makes it hold).
*/
func TestSweepExpiresStaleLease(t *testing.T) {
	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	st := store.New(t.TempDir())
	seed(t, st, store.Record{ID: "stale", Status: job.StatusPending})
	// Claim stamps LastHeartbeat with its own now; backdating that argument
	// is how the test builds a lease without sleeping.
	if _, err := st.Claim("stale", "worker-1", now.Add(-11*time.Second)); err != nil {
		t.Fatalf("Claim() error: %v", err)
	}

	cfg := recovery.Config{MaxAttempts: 3, LeaseTTL: 10 * time.Second, Backoff: 100 * time.Millisecond, Fleet: true}
	expired, err := recovery.Sweep(st, cfg, now)
	if err != nil {
		t.Fatalf("Sweep() error: %v", err)
	}
	if len(expired) != 1 || expired[0].ID != "stale" {
		t.Fatalf("expired = %+v, want exactly the stale record", expired)
	}

	rec, _ := st.Get("stale")
	if rec.Status != job.StatusPending {
		t.Errorf("status = %v, want pending", rec.Status)
	}
	if rec.ReadyAt == nil || !rec.ReadyAt.Equal(now.Add(100*time.Millisecond)) {
		t.Errorf("ReadyAt = %v, want now+100ms", rec.ReadyAt)
	}
	if rec.LeaseToken != 2 {
		t.Errorf("LeaseToken = %d, want 2 — expiry must bump the fence", rec.LeaseToken)
	}
	if rec.LeaseOwner != "" {
		t.Errorf("LeaseOwner = %q, want empty — a pending record must never carry a lease", rec.LeaseOwner)
	}
}

/*
TestSweepFailsExhaustedLease pins the budget's end: a stale lease with no
attempts left fails instead of being requeued, so a job that kills its
worker every time cannot circulate through the fleet forever.
*/
func TestSweepFailsExhaustedLease(t *testing.T) {
	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	st := store.New(t.TempDir())
	seed(t, st, store.Record{ID: "spent", Status: job.StatusPending, Attempts: 2})
	// Claim increments Attempts to 3, the configured budget.
	if _, err := st.Claim("spent", "worker-1", now.Add(-11*time.Second)); err != nil {
		t.Fatalf("Claim() error: %v", err)
	}

	cfg := recovery.Config{MaxAttempts: 3, LeaseTTL: 10 * time.Second, Backoff: 100 * time.Millisecond, Fleet: true}
	if _, err := recovery.Sweep(st, cfg, now); err != nil {
		t.Fatalf("Sweep() error: %v", err)
	}

	rec, _ := st.Get("spent")
	if rec.Status != job.StatusFailed {
		t.Errorf("status = %v, want failed", rec.Status)
	}
	if rec.ReadyAt != nil {
		t.Errorf("ReadyAt = %v, want nil", rec.ReadyAt)
	}
	if rec.LeaseOwner != "" {
		t.Errorf("LeaseOwner = %q, want empty", rec.LeaseOwner)
	}
}

/*
TestSweepIgnoresFreshAndPendingRecords pins the sweep's narrow eye: it only
touches stale running leases. A fresh heartbeat means the worker is alive,
and a pending record has no lease to expire — sweeping either would break
the exact fence the TTL exists to enforce.
*/
func TestSweepIgnoresFreshAndPendingRecords(t *testing.T) {
	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	st := store.New(t.TempDir())
	seed(t, st, store.Record{ID: "fresh", Status: job.StatusPending}, store.Record{ID: "waiting", Status: job.StatusPending})
	if _, err := st.Claim("fresh", "worker-1", now.Add(-9*time.Second)); err != nil {
		t.Fatalf("Claim() error: %v", err)
	}

	cfg := recovery.Config{MaxAttempts: 3, LeaseTTL: 10 * time.Second, Backoff: 100 * time.Millisecond, Fleet: true}
	expired, err := recovery.Sweep(st, cfg, now)
	if err != nil {
		t.Fatalf("Sweep() error: %v", err)
	}
	if len(expired) != 0 {
		t.Fatalf("expired = %+v, want none", expired)
	}

	fresh, _ := st.Get("fresh")
	if fresh.Status != job.StatusRunning {
		t.Errorf("fresh status = %v, want running", fresh.Status)
	}
	waiting, _ := st.Get("waiting")
	if waiting.Status != job.StatusPending || waiting.LeaseOwner != "" {
		t.Errorf("waiting = %+v, want untouched pending", waiting)
	}
}

/*
TestRecoverLeavesRunningAloneWithFleet pins the fleet-aware boot rule: with
remote workers in play, a running record is no longer an orphan by
definition — some worker may still hold a live lease — so boot recovery
leaves it to the TTL sweep. The non-fleet path keeps V5's behavior, which
TestRecoverRepairsOrphans still pins.
*/
func TestRecoverLeavesRunningAloneWithFleet(t *testing.T) {
	st := store.New(t.TempDir())
	seed(t, st, store.Record{ID: "remote", Status: job.StatusRunning, Attempts: 1})

	got, err := recovery.Recover(st, recovery.Config{MaxAttempts: 3, Fleet: true})
	if err != nil {
		t.Fatalf("Recover() error: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("requeue = %+v, want none — a remote lease is not an orphan", got)
	}
	rec, _ := st.Get("remote")
	if rec.Status != job.StatusRunning {
		t.Errorf("status = %v, want running", rec.Status)
	}
}

/*
TestRecoverPreservesHeartbeatOnRequeue pins the field-ownership rule through
recovery: the crash timestamp stays on the requeued record as evidence of
when the previous process last saw it alive.
*/
func TestRecoverPreservesHeartbeatOnRequeue(t *testing.T) {
	st := store.New(t.TempDir())
	at := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	seed(t, st, store.Record{ID: "beat", Status: job.StatusRunning, Attempts: 1, LastHeartbeat: &at})

	if _, err := recovery.Recover(st, recovery.Config{MaxAttempts: 3}); err != nil {
		t.Fatalf("Recover() error: %v", err)
	}
	got, _ := st.Get("beat")
	if got.LastHeartbeat == nil || !got.LastHeartbeat.Equal(at) {
		t.Errorf("LastHeartbeat = %v, want %v", got.LastHeartbeat, at)
	}
}
