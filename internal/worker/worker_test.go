package worker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Dushmilan/Forge/internal/executor"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/metrics"
	"github.com/Dushmilan/Forge/internal/store"
	"github.com/Dushmilan/Forge/internal/worker"
)

// runnerFunc lets a test turn a function into an executor.Runner: Go
// interfaces are satisfied implicitly, so no struct or mock framework is
// needed for a one-method seam.
type runnerFunc func(context.Context, job.Job) (executor.Result, error)

func (f runnerFunc) Run(ctx context.Context, j job.Job) (executor.Result, error) { return f(ctx, j) }

func newWorker(t *testing.T, r executor.Runner, cfg worker.Config) (*worker.Worker, *store.Store) {
	t.Helper()
	st := store.New(t.TempDir())
	return worker.New(st, r, cfg, noAcquire{}, discardLogger(), metrics.New()), st
}

/*
noAcquire is the acquirer for tests that do not care about capacity. The gate
still runs on every job; it simply never waits, which is exactly what a pool
with no configured resources does.
*/
type noAcquire struct{}

func (noAcquire) Acquire(context.Context, []string) (func(), error) { return func() {}, nil }

// newWorkerWith is newWorker with a specific acquirer.
func newWorkerWith(t *testing.T, r executor.Runner, cfg worker.Config, acq worker.Acquirer) (*worker.Worker, *store.Store) {
	t.Helper()
	st := store.New(t.TempDir())
	return worker.New(st, r, cfg, acq, discardLogger(), metrics.New()), st
}

func mustGet(t *testing.T, st *store.Store, id string) store.Record {
	t.Helper()
	rec, err := st.Get(id)
	if err != nil {
		t.Fatalf("Get(%s): %v", id, err)
	}
	return rec
}

/*
TestHandleRetriesUntilSuccess pins the retry loop: a failed attempt is not
final, and Attempts records how many executions actually started.
*/
func TestHandleRetriesUntilSuccess(t *testing.T) {
	calls := 0
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		calls++
		if calls == 1 {
			return executor.Result{ExitCode: 1, Stderr: "boom"}, errors.New("exit status 1")
		}
		return executor.Result{Stdout: "ok\n"}, nil
	})
	w, st := newWorker(t, r, worker.Config{MaxAttempts: 3, Backoff: time.Millisecond, Timeout: time.Second})

	w.Handle(context.Background(), store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending})

	rec := mustGet(t, st, "j1")
	if rec.Status != job.StatusSucceeded {
		t.Errorf("status = %v, want succeeded", rec.Status)
	}
	if rec.Attempts != 2 {
		t.Errorf("Attempts = %d, want 2", rec.Attempts)
	}
	if rec.Result.Stdout != "ok\n" {
		t.Errorf("stdout = %q, want the successful attempt's output", rec.Result.Stdout)
	}
}

/*
TestHandleExhaustsAttempts pins the bound: MaxAttempts is exactly how many
times the runner is called, and the last failure is what gets persisted.
*/
func TestHandleExhaustsAttempts(t *testing.T) {
	calls := 0
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		calls++
		return executor.Result{ExitCode: 1}, errors.New("nope")
	})
	w, st := newWorker(t, r, worker.Config{MaxAttempts: 3, Backoff: time.Millisecond, Timeout: time.Second})

	w.Handle(context.Background(), store.Record{ID: "j2", Command: []string{"false"}, Status: job.StatusPending})

	if calls != 3 {
		t.Errorf("runner called %d times, want exactly 3", calls)
	}
	rec := mustGet(t, st, "j2")
	if rec.Status != job.StatusFailed {
		t.Errorf("status = %v, want failed", rec.Status)
	}
	if rec.Attempts != 3 {
		t.Errorf("Attempts = %d, want 3", rec.Attempts)
	}
	if rec.Err != "nope" {
		t.Errorf("Err = %q, want the last failure", rec.Err)
	}
}

/*
TestHandleSuccessRunsOnce pins that a healthy job pays no retry cost.
*/
func TestHandleSuccessRunsOnce(t *testing.T) {
	calls := 0
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		calls++
		return executor.Result{Stdout: "hello\n"}, nil
	})
	w, st := newWorker(t, r, worker.Config{MaxAttempts: 3, Backoff: time.Millisecond, Timeout: time.Second})

	w.Handle(context.Background(), store.Record{ID: "j3", Command: []string{"echo"}, Status: job.StatusPending})

	if calls != 1 {
		t.Errorf("runner called %d times, want 1", calls)
	}
	if rec := mustGet(t, st, "j3"); rec.Status != job.StatusSucceeded || rec.Attempts != 1 {
		t.Errorf("record = %+v, want succeeded after 1 attempt", rec)
	}
}

/*
TestHandleMarksRunningMidFlight pins the live state a GET serves while the
runner is busy: running, not pending.
*/
func TestHandleMarksRunningMidFlight(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		close(started)
		<-release
		return executor.Result{Stdout: "done\n"}, nil
	})
	w, st := newWorker(t, r, worker.Config{MaxAttempts: 1, Timeout: time.Second})
	rec := store.Record{ID: "j4", Command: []string{"slow"}, Status: job.StatusPending}
	if err := st.Save(rec); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() { w.Handle(context.Background(), rec); close(done) }()

	<-started
	if got := mustGet(t, st, "j4"); got.Status != job.StatusRunning {
		t.Errorf("mid-flight status = %v, want running", got.Status)
	}
	close(release)
	<-done
	if got := mustGet(t, st, "j4"); got.Status != job.StatusSucceeded {
		t.Errorf("final status = %v, want succeeded", got.Status)
	}
}

/*
TestHandleSaveFailureGoesToStderr pins that a worker with nowhere to answer
still does not swallow a storage failure, and never runs the job when the
running-save failed.
*/
func TestHandleSaveFailureIsLogged(t *testing.T) {
	blocker := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blocker, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	st := store.New(filepath.Join(blocker, "data"))
	called := false
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		called = true
		return executor.Result{}, nil
	})
	var logs bytes.Buffer
	w := worker.New(st, r, worker.Config{MaxAttempts: 1, Timeout: time.Second},
		noAcquire{}, slog.New(slog.NewJSONHandler(&logs, nil)), metrics.New())

	w.Handle(context.Background(), store.Record{ID: "j5", Command: []string{"true"}, Status: job.StatusPending})

	for _, want := range []string{`"job":"j5"`, `"level":"ERROR"`} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs = %q, want %q", logs.String(), want)
		}
	}
	if called {
		t.Error("runner ran even though marking the job running failed")
	}
}

/*
TestHandleConcurrentSaveFailuresRaceFree keeps V3's race guarantee after the
handler moved package: N goroutines sharing one Worker must not race on an
arbitrary io.Writer (bytes.Buffer is not goroutine-safe). The handler is the
guarantee now — slog.Handler is documented as safe for concurrent use — so the
old errMu is retired rather than moved.
*/
func TestHandleConcurrentSaveFailuresRaceFree(t *testing.T) {
	blocker := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blocker, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	st := store.New(filepath.Join(blocker, "data"))
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) { return executor.Result{}, nil })
	var logs bytes.Buffer
	w := worker.New(st, r, worker.Config{MaxAttempts: 1, Timeout: time.Second},
		noAcquire{}, slog.New(slog.NewJSONHandler(&logs, nil)), metrics.New())

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		id := fmt.Sprintf("j-%d", i)
		go func() {
			defer wg.Done()
			w.Handle(context.Background(), store.Record{ID: id, Command: []string{"true"}, Status: job.StatusPending})
		}()
	}
	wg.Wait()

	for i := 0; i < 8; i++ {
		want := fmt.Sprintf("j-%d", i)
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs missing %q; got %q", want, logs.String())
		}
	}
}

// waitDone carries one completion signal; helper for the cancel tests.
func waitDone(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Handle did not return; cancellation did not interrupt it")
	}
}

/*
TestCancelWhileQueuedNeverRuns pins the tombstone: DELETE can arrive while
the record is still sitting in the channel buffer. Claim must see the
tombstone, skip execution, and persist cancelled.
*/
func TestCancelWhileQueuedNeverRuns(t *testing.T) {
	called := false
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		called = true
		return executor.Result{}, nil
	})
	w, st := newWorker(t, r, worker.Config{MaxAttempts: 3, Backoff: time.Hour, Timeout: time.Minute})

	w.Cancel("queued") // no running entry yet: plant a tombstone
	w.Handle(context.Background(), store.Record{ID: "queued", Command: []string{"true"}, Status: job.StatusPending})

	if called {
		t.Error("runner ran a job cancelled while queued")
	}
	rec := mustGet(t, st, "queued")
	if rec.Status != job.StatusCancelled {
		t.Errorf("status = %v, want cancelled", rec.Status)
	}
	if rec.Attempts != 0 {
		t.Errorf("Attempts = %d, want 0 — no attempt started", rec.Attempts)
	}
}

/*
TestCancelInterruptsBackoff pins Review Focus 2: with a one-hour backoff, a
cancel must still make Handle return immediately. The assertion is a channel
receive with a deadline, not a sleep.
*/
func TestCancelInterruptsBackoff(t *testing.T) {
	failed := make(chan struct{})
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		close(failed)
		return executor.Result{ExitCode: 1}, errors.New("boom")
	})
	w, st := newWorker(t, r, worker.Config{MaxAttempts: 5, Backoff: time.Hour, Timeout: time.Hour})

	done := make(chan struct{})
	go func() {
		w.Handle(context.Background(), store.Record{ID: "j-backoff", Command: []string{"false"}, Status: job.StatusPending})
		close(done)
	}()

	<-failed
	w.Cancel("j-backoff")
	waitDone(t, done)

	rec := mustGet(t, st, "j-backoff")
	if rec.Status != job.StatusCancelled {
		t.Errorf("status = %v, want cancelled", rec.Status)
	}
	if rec.Attempts != 1 {
		t.Errorf("Attempts = %d, want 1 — no retry after cancel", rec.Attempts)
	}
}

/*
TestCancelKillsRunningAttempt pins the live path: Cancel finds the registry
entry and stops the context the runner is blocked on.
*/
func TestCancelKillsRunningAttempt(t *testing.T) {
	entered := make(chan struct{})
	r := runnerFunc(func(ctx context.Context, _ job.Job) (executor.Result, error) {
		close(entered)
		<-ctx.Done()
		return executor.Result{}, ctx.Err()
	})
	w, st := newWorker(t, r, worker.Config{MaxAttempts: 3, Backoff: time.Hour, Timeout: time.Hour})

	done := make(chan struct{})
	go func() {
		w.Handle(context.Background(), store.Record{ID: "j-run", Command: []string{"sleep"}, Status: job.StatusPending})
		close(done)
	}()

	<-entered
	w.Cancel("j-run")
	waitDone(t, done)

	rec := mustGet(t, st, "j-run")
	if rec.Status != job.StatusCancelled {
		t.Errorf("status = %v, want cancelled", rec.Status)
	}
	if rec.Err != "job cancelled" {
		t.Errorf("Err = %q, want %q", rec.Err, "job cancelled")
	}
}

/*
TestHandleTimeoutCancelsWithoutRetry pins Review Focus 4: the deadline is a
cancellation, not a failure. The message names the timeout and Attempts
stays 1.
*/
func TestHandleTimeoutCancelsWithoutRetry(t *testing.T) {
	r := runnerFunc(func(ctx context.Context, _ job.Job) (executor.Result, error) {
		<-ctx.Done()
		return executor.Result{}, ctx.Err()
	})
	w, st := newWorker(t, r, worker.Config{MaxAttempts: 3, Backoff: time.Millisecond, Timeout: 10 * time.Millisecond})

	w.Handle(context.Background(), store.Record{ID: "j-timeout", Command: []string{"sleep"}, Status: job.StatusPending})

	rec := mustGet(t, st, "j-timeout")
	if rec.Status != job.StatusCancelled {
		t.Errorf("status = %v, want cancelled", rec.Status)
	}
	if rec.Attempts != 1 {
		t.Errorf("Attempts = %d, want 1", rec.Attempts)
	}
	if !strings.Contains(rec.Err, "timed out") {
		t.Errorf("Err = %q, want it to name the timeout", rec.Err)
	}
}

/*
TestShutdownDuringBackoffStopsRetrying pins Review Focus 3's other half:
server shutdown stops the retry loop but is not a cancellation — the last
failure is what gets persisted.
*/
func TestShutdownDuringBackoffStopsRetrying(t *testing.T) {
	failed := make(chan struct{})
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		close(failed)
		return executor.Result{ExitCode: 1}, errors.New("boom")
	})
	w, st := newWorker(t, r, worker.Config{MaxAttempts: 5, Backoff: time.Hour, Timeout: time.Hour})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		w.Handle(ctx, store.Record{ID: "j-stop", Command: []string{"false"}, Status: job.StatusPending})
		close(done)
	}()

	<-failed
	cancel()
	waitDone(t, done)

	rec := mustGet(t, st, "j-stop")
	if rec.Status != job.StatusFailed {
		t.Errorf("status = %v, want failed", rec.Status)
	}
	if rec.Attempts != 1 {
		t.Errorf("Attempts = %d, want 1 — shutdown stops retries", rec.Attempts)
	}
}

/*
TestShutdownDoesNotKillRunningAttempt pins V3's contract after V4's
cancellation machinery: the lifecycle context stops new work, but the
execution context is detached from it, so an in-flight attempt finishes.
*/
func TestShutdownDoesNotKillRunningAttempt(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		close(started)
		<-release
		return executor.Result{Stdout: "done\n"}, nil
	})
	w, st := newWorker(t, r, worker.Config{MaxAttempts: 3, Backoff: time.Millisecond, Timeout: time.Minute})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		w.Handle(ctx, store.Record{ID: "j-finish", Command: []string{"sleep"}, Status: job.StatusPending})
		close(done)
	}()

	<-started
	cancel()
	select {
	case <-done:
		t.Fatal("Handle returned while the attempt was still running — shutdown killed it")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	waitDone(t, done)
	if rec := mustGet(t, st, "j-finish"); rec.Status != job.StatusSucceeded {
		t.Errorf("status = %v, want succeeded", rec.Status)
	}
}

/*
TestCancelAfterSuccessLeavesRecord pins that a late DELETE never corrupts a
finished record: the API's store read decides 409, and the worker does not
write on Cancel.
*/
func TestCancelAfterSuccessLeavesRecord(t *testing.T) {
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		return executor.Result{Stdout: "ok\n"}, nil
	})
	w, st := newWorker(t, r, worker.Config{MaxAttempts: 1, Timeout: time.Second})

	w.Handle(context.Background(), store.Record{ID: "j-done", Command: []string{"true"}, Status: job.StatusPending})
	w.Cancel("j-done")

	if rec := mustGet(t, st, "j-done"); rec.Status != job.StatusSucceeded {
		t.Errorf("status = %v, want succeeded — Cancel must not write", rec.Status)
	}
}

/*
TestHandleResumesAttemptBudget pins crash recovery's cost: a record recovered
at Attempts=1 spends that attempt and continues at 2. Without resuming, a job
that kills the process would restart its budget on every restart — a crash
loop with no bound.
*/
func TestHandleResumesAttemptBudget(t *testing.T) {
	calls := 0
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		calls++
		return executor.Result{Stdout: "ok\n"}, nil
	})
	w, st := newWorker(t, r, worker.Config{MaxAttempts: 3, Backoff: time.Millisecond, Timeout: time.Second})
	if err := st.Save(store.Record{ID: "j-resume", Command: []string{"true"}, Status: job.StatusPending, Attempts: 1}); err != nil {
		t.Fatal(err)
	}

	w.Handle(context.Background(), store.Record{ID: "j-resume", Command: []string{"true"}, Status: job.StatusPending, Attempts: 1})

	if calls != 1 {
		t.Errorf("runner called %d times, want 1 — the recovered attempt already ran", calls)
	}
	rec := mustGet(t, st, "j-resume")
	if rec.Attempts != 2 {
		t.Errorf("Attempts = %d, want 2", rec.Attempts)
	}
	if rec.Status != job.StatusSucceeded {
		t.Errorf("status = %v, want succeeded", rec.Status)
	}
}

/*
TestHandleExhaustedBudgetRunsNothing pins the bound at the handler: even if a
record reaches a worker with its budget spent, it must not execute again.
*/
func TestHandleExhaustedBudgetRunsNothing(t *testing.T) {
	called := false
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		called = true
		return executor.Result{}, nil
	})
	w, st := newWorker(t, r, worker.Config{MaxAttempts: 2, Backoff: time.Millisecond, Timeout: time.Second})
	if err := st.Save(store.Record{ID: "j-spent", Command: []string{"true"}, Status: job.StatusPending, Attempts: 2}); err != nil {
		t.Fatal(err)
	}

	w.Handle(context.Background(), store.Record{ID: "j-spent", Command: []string{"true"}, Status: job.StatusPending, Attempts: 2})

	if called {
		t.Error("runner ran a record whose attempts were exhausted")
	}
	rec := mustGet(t, st, "j-spent")
	if rec.Status != job.StatusFailed {
		t.Errorf("status = %v, want failed", rec.Status)
	}
	if rec.Attempts != 2 {
		t.Errorf("Attempts = %d, want 2 — no attempt started", rec.Attempts)
	}
}

// waitHeartbeat polls the store until the record shows a heartbeat. Polling
// with a deadline is the house alternative to time.Sleep: it synchronizes on
// the state the test cares about instead of guessing a duration.
func waitHeartbeat(t *testing.T, st *store.Store, id string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if rec, err := st.Get(id); err == nil && rec.LastHeartbeat != nil {
			return
		}
	}
	t.Fatalf("no heartbeat recorded for %s before the deadline", id)
}

/*
TestHandleHeartbeatsWhileRunning pins the ticker: a job that blocks must keep
its record visibly alive. The runner waits until the test has observed a
heartbeat, so the synchronization is the store itself — no sleep.
*/
func TestHandleHeartbeatsWhileRunning(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		close(started)
		<-release
		return executor.Result{Stdout: "ok\n"}, nil
	})
	w, st := newWorker(t, r, worker.Config{
		MaxAttempts: 1,
		Timeout:     time.Second,
		Heartbeat:   5 * time.Millisecond,
	})

	done := make(chan struct{})
	go func() {
		w.Handle(context.Background(), store.Record{ID: "j-beat", Command: []string{"slow"}, Status: job.StatusPending})
		close(done)
	}()

	<-started
	waitHeartbeat(t, st, "j-beat")
	close(release)
	waitDone(t, done)

	if rec := mustGet(t, st, "j-beat"); rec.Status != job.StatusSucceeded {
		t.Errorf("status = %v, want succeeded", rec.Status)
	}
}

/*
TestHandleStopsHeartbeatBeforeFinalSave pins Review Focus 1: the ticker
goroutine must be joined before the terminal save. After Handle returns, the
timestamp must freeze — a late tick may only ever touch a running record.
*/
func TestHandleStopsHeartbeatBeforeFinalSave(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		close(started)
		<-release
		return executor.Result{Stdout: "ok\n"}, nil
	})
	w, st := newWorker(t, r, worker.Config{
		MaxAttempts: 1,
		Timeout:     time.Second,
		Heartbeat:   time.Millisecond,
	})

	done := make(chan struct{})
	go func() {
		w.Handle(context.Background(), store.Record{ID: "j-stopbeat", Command: []string{"true"}, Status: job.StatusPending})
		close(done)
	}()

	<-started
	waitHeartbeat(t, st, "j-stopbeat")
	close(release)
	waitDone(t, done)
	first := mustGet(t, st, "j-stopbeat")

	// Several intervals later, a leaked goroutine would have advanced the
	// timestamp. The timer is a deadline, not a sleep used for ordering.
	<-time.After(20 * time.Millisecond)
	second := mustGet(t, st, "j-stopbeat")
	if !second.LastHeartbeat.Equal(*first.LastHeartbeat) {
		t.Errorf("heartbeat advanced after Handle returned: %v -> %v", first.LastHeartbeat, second.LastHeartbeat)
	}
	if second.Status != job.StatusSucceeded {
		t.Errorf("status = %v, want succeeded", second.Status)
	}
}

/*
TestHandleSurvivesHeartbeatWriteFailure pins that liveness is best-effort: a
failing heartbeat is reported and must not fail the job.
*/
func TestHandleSurvivesHeartbeatWriteFailure(t *testing.T) {
	blocker := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blocker, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	st := store.New(filepath.Join(blocker, "data"))
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		return executor.Result{}, nil
	})
	var logs bytes.Buffer
	w := worker.New(st, r, worker.Config{MaxAttempts: 1, Timeout: time.Second, Heartbeat: time.Millisecond},
		noAcquire{}, slog.New(slog.NewJSONHandler(&logs, nil)), metrics.New())

	w.Handle(context.Background(), store.Record{ID: "j-hbfail", Command: []string{"true"}, Status: job.StatusPending})

	if !strings.Contains(logs.String(), `"job":"j-hbfail"`) {
		t.Errorf("logs = %q, want the heartbeat failure reported", logs.String())
	}
}

/*
TestHeartbeatRacesFinalSave drives a fast ticker against a fast runner under
-race. The terminal status must be the last word; the store's mutex plus field
ownership is what makes that true.
*/
func TestHeartbeatRacesFinalSave(t *testing.T) {
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		return executor.Result{}, nil
	})
	w, st := newWorker(t, r, worker.Config{MaxAttempts: 1, Timeout: time.Second, Heartbeat: time.Microsecond})

	for i := 0; i < 20; i++ {
		id := fmt.Sprintf("j-race-%d", i)
		w.Handle(context.Background(), store.Record{ID: id, Command: []string{"true"}, Status: job.StatusPending})
		rec := mustGet(t, st, id)
		if rec.Status != job.StatusSucceeded {
			t.Fatalf("%s status = %v, want succeeded", id, rec.Status)
		}
	}
}

/*
stubAcquirer stands in for *resource.Pool. It records calls and can block in
Acquire until either its context ends — the honest way to test "cancelled
while waiting" without sleeping — or release is closed.
*/
type stubAcquirer struct {
	mu      sync.Mutex
	calls   int
	held    bool
	err     error
	blockOn string
	entered chan struct{}
	release chan struct{}
}

func (a *stubAcquirer) Acquire(ctx context.Context, names []string) (func(), error) {
	a.mu.Lock()
	a.calls++
	a.mu.Unlock()

	if a.err != nil {
		return nil, a.err
	}
	if a.blockOn != "" && len(names) > 0 && names[0] == a.blockOn {
		if a.entered != nil {
			a.entered <- struct{}{}
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-a.release:
		}
	}

	a.mu.Lock()
	a.held = true
	a.mu.Unlock()
	return func() {
		a.mu.Lock()
		a.held = false
		a.mu.Unlock()
	}, nil
}

func (a *stubAcquirer) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.calls
}

func (a *stubAcquirer) isHeld() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.held
}

/*
TestHandleHoldsResourcesWhileRunning pins the ordering: the claim is taken
before the attempt starts and released only after it ends. A job that releases
early would let the next holder start while the first is still running.
*/
func TestHandleHoldsResourcesWhileRunning(t *testing.T) {
	acq := &stubAcquirer{}
	var heldDuringRun bool
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		acq.mu.Lock()
		heldDuringRun = acq.held
		acq.mu.Unlock()
		return executor.Result{}, nil
	})
	w, _ := newWorkerWith(t, r, worker.Config{MaxAttempts: 1, Timeout: time.Second}, acq)

	w.Handle(context.Background(), store.Record{
		ID: "j1", Command: []string{"true"}, Status: job.StatusPending, Resources: []string{"gpu"},
	})

	if !heldDuringRun {
		t.Error("executor ran without the claim held")
	}
	if acq.isHeld() {
		t.Error("claim still held after Handle returned")
	}
}

/*
TestHandleAcquiresOnceAcrossRetries pins "three attempts are one job": the
claim is taken once, not once per attempt, or a retried gpu job would deadlock
against itself.
*/
func TestHandleAcquiresOnceAcrossRetries(t *testing.T) {
	acq := &stubAcquirer{}
	calls := 0
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		calls++
		if calls < 3 {
			return executor.Result{ExitCode: 1}, errors.New("boom")
		}
		return executor.Result{}, nil
	})
	w, st := newWorkerWith(t, r, worker.Config{
		MaxAttempts: 3, Backoff: time.Millisecond, Timeout: time.Second,
	}, acq)

	w.Handle(context.Background(), store.Record{
		ID: "j1", Command: []string{"true"}, Status: job.StatusPending, Resources: []string{"gpu"},
	})

	if got := acq.count(); got != 1 {
		t.Errorf("Acquire called %d times, want 1 across all attempts", got)
	}
	if rec := mustGet(t, st, "j1"); rec.Status != job.StatusSucceeded {
		t.Errorf("status = %v, want succeeded", rec.Status)
	}
}

/*
TestHandleCancelledWhileWaiting pins the interaction that only exists once the
gate is inside Handle: a DELETE while the job waits for capacity must end the
record cancelled without consuming an attempt.
*/
func TestHandleCancelledWhileWaiting(t *testing.T) {
	acq := &stubAcquirer{
		blockOn: "gpu",
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	ran := false
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		ran = true
		return executor.Result{}, nil
	})
	w, st := newWorkerWith(t, r, worker.Config{MaxAttempts: 2, Timeout: 5 * time.Second}, acq)
	if _, _, err := st.Create(store.Record{
		ID: "j1", Command: []string{"true"}, Status: job.StatusPending, Resources: []string{"gpu"},
	}); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Handle(context.Background(), mustGet(t, st, "j1"))
	}()

	select {
	case <-acq.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("Handle never reached the acquire")
	}
	w.Cancel("j1")

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Handle did not return after Cancel")
	}
	rec := mustGet(t, st, "j1")
	if rec.Status != job.StatusCancelled {
		t.Errorf("status = %v, want cancelled", rec.Status)
	}
	if rec.Attempts != 0 {
		t.Errorf("Attempts = %d, want 0 — waiting is not an attempt", rec.Attempts)
	}
	if ran {
		t.Error("executor ran for a job cancelled while waiting")
	}
}

/*
TestHandleExhaustedNeverAcquires pins the budget check's position: a record
that cannot run must not take capacity other jobs could use.
*/
func TestHandleExhaustedNeverAcquires(t *testing.T) {
	acq := &stubAcquirer{}
	w, st := newWorkerWith(t, runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		t.Error("executor ran an exhausted record")
		return executor.Result{}, nil
	}), worker.Config{MaxAttempts: 1, Timeout: time.Second}, acq)
	if _, _, err := st.Create(store.Record{
		ID: "j1", Command: []string{"true"}, Status: job.StatusPending,
		Attempts: 1, Resources: []string{"gpu"},
	}); err != nil {
		t.Fatal(err)
	}

	w.Handle(context.Background(), mustGet(t, st, "j1"))

	if got := acq.count(); got != 0 {
		t.Errorf("Acquire called %d times, want 0 for an exhausted record", got)
	}
	if rec := mustGet(t, st, "j1"); rec.Status != job.StatusFailed {
		t.Errorf("status = %v, want failed", rec.Status)
	}
}

/*
TestHandleUnknownResourceFails pins "terminal, not retried": an error from the
gate that is not cancellation cannot be fixed by trying again, so it fails on
the first attempt without running the executor.
*/
func TestHandleUnknownResourceFails(t *testing.T) {
	acq := &stubAcquirer{err: errors.New(`resource: "tpu" is not configured`)}
	w, st := newWorkerWith(t, runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		t.Error("executor ran a job whose capacity cannot be acquired")
		return executor.Result{}, nil
	}), worker.Config{MaxAttempts: 3, Backoff: time.Millisecond, Timeout: time.Second}, acq)
	if _, _, err := st.Create(store.Record{
		ID: "j1", Command: []string{"true"}, Status: job.StatusPending, Resources: []string{"tpu"},
	}); err != nil {
		t.Fatal(err)
	}

	w.Handle(context.Background(), mustGet(t, st, "j1"))

	rec := mustGet(t, st, "j1")
	if rec.Status != job.StatusFailed {
		t.Errorf("status = %v, want failed", rec.Status)
	}
	if rec.Attempts != 0 {
		t.Errorf("Attempts = %d, want 0", rec.Attempts)
	}
	if !strings.Contains(rec.Err, "tpu") {
		t.Errorf("Err = %q, want it to name the resource", rec.Err)
	}
	if got := acq.count(); got != 1 {
		t.Errorf("Acquire called %d times, want exactly 1", got)
	}
}

func TestRunningCountsClaimedJobs(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		close(started)
		<-release
		return executor.Result{}, nil
	})
	w, _ := newWorker(t, r, worker.Config{MaxAttempts: 1, Timeout: time.Second})

	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Handle(context.Background(), store.Record{ID: "j-run", Command: []string{"true"}, Status: job.StatusPending})
	}()

	<-started
	if got := w.Running(); got != 1 {
		t.Errorf("Running() with one attempt in flight = %d, want 1", got)
	}
	close(release)
	<-done
	if got := w.Running(); got != 0 {
		t.Errorf("Running() after Handle returned = %d, want 0", got)
	}
}

// discardLogger is the test-only sink: a real handler with a writer that
// accepts everything, which is cheaper than plumbing nil through the Worker.
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// decodeLogs parses one JSON object per line.
func decodeLogs(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	dec := json.NewDecoder(bytes.NewReader(buf.Bytes()))
	for {
		var m map[string]any
		if err := dec.Decode(&m); err != nil {
			break
		}
		out = append(out, m)
	}
	if out == nil {
		t.Fatalf("no log lines in %q", buf.String())
	}
	return out
}

/*
TestHandleLogsLifecycleWithoutJobOutput pins the event contract: start and
success are one line each, carrying the job and attempt, and the payload the
job produced never becomes a field. Logs are operational metadata; stdout and
stderr belong to the job's own consumer.
*/
func TestHandleLogsLifecycleWithoutJobOutput(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, nil))
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		return executor.Result{Stdout: "SECRET-OUTPUT", ExitCode: 0}, nil
	})
	st := store.New(t.TempDir())
	w := worker.New(st, r, worker.Config{MaxAttempts: 1, Timeout: time.Second}, noAcquire{}, log, metrics.New())

	w.Handle(context.Background(),
		store.Record{ID: "j-log", Command: []string{"true"}, Status: job.StatusPending})

	var started, succeeded bool
	for _, line := range decodeLogs(t, &buf) {
		if line["job"] != "j-log" {
			t.Errorf("log line missing job=j-log: %v", line)
		}
		switch line["msg"] {
		case "job started":
			started = true
			if line["attempt"] != float64(1) {
				t.Errorf("started attempt = %v, want 1", line["attempt"])
			}
		case "job succeeded":
			succeeded = true
			if _, ok := line["duration_ms"]; !ok {
				t.Errorf("success line has no duration_ms: %v", line)
			}
		}
	}
	if !started || !succeeded {
		t.Errorf("started=%v succeeded=%v, want both events", started, succeeded)
	}
	if strings.Contains(buf.String(), "SECRET-OUTPUT") {
		t.Errorf("job stdout leaked into logs: %q", buf.String())
	}
}

/*
TestHandleRecordsLifecycleMetrics pins the counter contract: counters track
attempts, not records, so a retried job shows two starts and one retry. A 503
or a cancelled record must never look like a failure — the operator uses
these numbers to tell "broken" from "asked to stop".
*/
func TestHandleRecordsLifecycleMetrics(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		m := metrics.New()
		st := store.New(t.TempDir())
		r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
			return executor.Result{}, nil
		})
		w := worker.New(st, r, worker.Config{MaxAttempts: 1, Timeout: time.Second},
			noAcquire{}, discardLogger(), m)
		w.Handle(context.Background(), store.Record{ID: "j-ok", Command: []string{"true"}, Status: job.StatusPending})

		if got := metricValue(t, m, "attempts_started"); got != 1 {
			t.Errorf("attempts_started = %v, want 1", got)
		}
		if got := metricValue(t, m, "jobs_succeeded"); got != 1 {
			t.Errorf("jobs_succeeded = %v, want 1", got)
		}
	})

	t.Run("terminal failure", func(t *testing.T) {
		m := metrics.New()
		st := store.New(t.TempDir())
		r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
			return executor.Result{}, errors.New("boom")
		})
		w := worker.New(st, r, worker.Config{MaxAttempts: 1, Timeout: time.Second},
			noAcquire{}, discardLogger(), m)
		w.Handle(context.Background(), store.Record{ID: "j-bad", Command: []string{"false"}, Status: job.StatusPending})

		if got := metricValue(t, m, "attempts_started"); got != 1 {
			t.Errorf("attempts_started = %v, want 1", got)
		}
		if got := metricValue(t, m, "jobs_failed"); got != 1 {
			t.Errorf("jobs_failed = %v, want 1", got)
		}
		if got := metricValue(t, m, "jobs_cancelled"); got != 0 {
			t.Errorf("jobs_cancelled = %v, want 0", got)
		}
	})

	t.Run("cancelled", func(t *testing.T) {
		m := metrics.New()
		st := store.New(t.TempDir())
		started := make(chan struct{})
		r := runnerFunc(func(ctx context.Context, _ job.Job) (executor.Result, error) {
			close(started)
			<-ctx.Done()
			return executor.Result{}, ctx.Err()
		})
		w := worker.New(st, r, worker.Config{MaxAttempts: 1, Timeout: time.Minute},
			noAcquire{}, discardLogger(), m)

		done := make(chan struct{})
		go func() {
			defer close(done)
			w.Handle(context.Background(), store.Record{ID: "j-stop", Command: []string{"sleep", "60"}, Status: job.StatusPending})
		}()
		<-started
		w.Cancel("j-stop")
		waitDone(t, done)

		if got := metricValue(t, m, "jobs_cancelled"); got != 1 {
			t.Errorf("jobs_cancelled = %v, want 1", got)
		}
		if got := metricValue(t, m, "jobs_failed"); got != 0 {
			t.Errorf("jobs_failed = %v, want 0", got)
		}
	})

	t.Run("retry then success", func(t *testing.T) {
		m := metrics.New()
		st := store.New(t.TempDir())
		var calls int
		r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
			calls++
			if calls == 1 {
				return executor.Result{}, errors.New("transient")
			}
			return executor.Result{}, nil
		})
		w := worker.New(st, r, worker.Config{MaxAttempts: 2, Backoff: time.Millisecond, Timeout: time.Second},
			noAcquire{}, discardLogger(), m)
		w.Handle(context.Background(), store.Record{ID: "j-retry", Command: []string{"true"}, Status: job.StatusPending})

		if got := metricValue(t, m, "attempts_started"); got != 2 {
			t.Errorf("attempts_started = %v, want 2", got)
		}
		if got := metricValue(t, m, "retries"); got != 1 {
			t.Errorf("retries = %v, want 1", got)
		}
		if got := metricValue(t, m, "jobs_succeeded"); got != 1 {
			t.Errorf("jobs_succeeded = %v, want 1", got)
		}
	})
}

// metricValue reads one number through the same handler operators scrape.
// The body also carries attempt_duration_ms, a JSON object, so decoding into
// map[string]float64 would fail; only the requested key is unmarshalled.
func metricValue(t *testing.T, m *metrics.Metrics, key string) float64 {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/vars", nil))
	var body map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("metrics body: %v", err)
	}
	raw, ok := body[key]
	if !ok {
		return 0
	}
	var v float64
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("metric %s is not a number: %v", key, err)
	}
	return v
}
