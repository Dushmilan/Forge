/*
Package worker executes queued records: it marks a job running, runs it
through the executor seam, retries failed attempts with backoff, and records
the outcome. V4 adds the job's lifetime — retries, a deadline, and a cancel
signal — on top of V2/V3's worker loop.
*/
package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"time"

	"github.com/Dushmilan/Forge/internal/executor"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/store"
)

// Config is the retry/timeout policy. All durations are per job; Backoff is
// the first delay and doubles after every failed attempt.
type Config struct {
	MaxAttempts int
	Backoff     time.Duration
	Timeout     time.Duration
	// Heartbeat is how often a running attempt refreshes LastHeartbeat.
	// Zero disables it; runServe always passes a positive value.
	Heartbeat time.Duration
}

/*
Acquirer is the seam between a job and the scarce capacity it claims.

It is declared here, where it is consumed — the worker needs one method and
nothing more — and *resource.Pool satisfies it implicitly, so neither package
imports the other. A test can satisfy it with a few lines.
*/
type Acquirer interface {
	// Acquire takes one unit of every named resource and returns the
	// release. On error nothing is held and the caller need not release.
	Acquire(ctx context.Context, names []string) (release func(), err error)
}

// Worker is safe for concurrent use by N queue workers. Every shared field
// below is either immutable after New or guarded by a mutex.
type Worker struct {
	st     *store.Store
	exec   executor.Runner
	cfg    Config
	acq    Acquirer
	stderr io.Writer

	errMu sync.Mutex // serializes stderr writes from concurrent workers

	/*
		mu guards the two maps that make cancellation reach a specific
		record: running holds a live attempt's CancelFunc; cancelled holds
		tombstones for records still buffered in the queue channel.
	*/
	mu        sync.Mutex
	running   map[string]context.CancelFunc
	cancelled map[string]struct{}
}

// New wires a Worker. cfg is expected to be valid (runServe validates flags
// before constructing it); tests construct explicit configs. acq must not be
// nil: a worker always goes through the gate, even when nothing is configured.
func New(st *store.Store, exec executor.Runner, cfg Config, acq Acquirer, stderr io.Writer) *Worker {
	return &Worker{
		st:        st,
		exec:      exec,
		cfg:       cfg,
		acq:       acq,
		stderr:    stderr,
		running:   make(map[string]context.CancelFunc),
		cancelled: make(map[string]struct{}),
	}
}

/*
Handle runs one record through the retry loop. It is the queue's handler
shape: the lifecycle ctx comes from Queue.Run and is only consulted between
attempts, never handed to the executor — V3's shutdown contract says a
running job finishes.
*/
func (w *Worker) Handle(ctx context.Context, rec store.Record) {
	execCtx, release, ok := w.claim(ctx, rec.ID)
	if !ok {
		rec.Status = job.StatusCancelled
		rec.Err = "job cancelled before it started"
		w.save(rec)
		return
	}
	defer release() // unregister only after the final save: Cancel must see the entry until then

	/*
		The retry budget is persisted, not per-process: recovery requeues an
		interrupted job with its Attempts intact, so the next attempt must
		continue the count. A record that arrives already exhausted is a bug
		in recovery or a stale queue entry; fail it rather than run it.
	*/
	if rec.Attempts >= w.cfg.MaxAttempts {
		rec.Status = job.StatusFailed
		rec.Err = fmt.Sprintf("job exhausted %d attempt(s)", w.cfg.MaxAttempts)
		w.save(rec)
		return
	}

	/*
		The claim is taken once per job, not once per attempt: three tries at
		one gpu job are one claim on the gpu. It is acquired under execCtx,
		the same context the attempts use, so a DELETE interrupts a job that
		is still waiting, and a job that waits past its deadline times out
		rather than starting late.
	*/
	gate, err := w.acq.Acquire(execCtx, rec.Resources)
	if err != nil {
		/*
			A finished execCtx is the authoritative reason the wait ended —
			cancelled, or the deadline passed — and that is not a failed
			attempt. Any other error (a resource this process does not
			configure) cannot be fixed by retrying, so it is terminal.
		*/
		if cerr := execCtx.Err(); cerr != nil {
			w.finishCancelled(rec, cerr)
			return
		}
		rec.Status = job.StatusFailed
		rec.Err = err.Error()
		w.save(rec)
		return
	}
	defer gate() // released after the final save, before the claim is released

	for attempt := rec.Attempts + 1; attempt <= w.cfg.MaxAttempts; attempt++ {
		rec.Attempts = attempt
		rec.Status = job.StatusRunning
		if !w.save(rec) {
			return
		}

		stopHeartbeat := w.startHeartbeat(rec.ID)
		res, err := w.exec.Run(execCtx, job.Job{ID: rec.ID, Command: rec.Command})
		stopHeartbeat() // join before the outcome save: no tick may follow the final status
		rec.Result = res
		if err == nil {
			rec.Status = job.StatusSucceeded
			rec.Err = ""
			w.save(rec)
			return
		}

		/*
			A completed execution context is the authoritative reason the
			run ended early. Treat it as cancellation, never as a failed
			attempt to retry — and never retry a timed-out job.
		*/
		if cerr := execCtx.Err(); cerr != nil {
			w.finishCancelled(rec, cerr)
			return
		}

		rec.Err = err.Error()
		if attempt == w.cfg.MaxAttempts {
			rec.Status = job.StatusFailed
			w.save(rec)
			return
		}

		if !w.wait(ctx, execCtx, backoffFor(w.cfg.Backoff, attempt)) {
			if cerr := execCtx.Err(); cerr != nil {
				w.finishCancelled(rec, cerr)
			} else {
				rec.Status = job.StatusFailed
				w.save(rec)
			}
			return
		}
	}
}

/*
claim builds the per-job execution context and registers its cancel func
atomically with the tombstone check. context.WithoutCancel is the key: the
attempt keeps the parent's values but not its cancellation, so Ctrl-C cannot
kill a running job (V3), while WithTimeout and Cancel still can.
*/
func (w *Worker) claim(parent context.Context, id string) (context.Context, func(), bool) {
	execCtx, cancel := context.WithTimeout(context.WithoutCancel(parent), w.cfg.Timeout)

	w.mu.Lock()
	if _, cancelled := w.cancelled[id]; cancelled {
		delete(w.cancelled, id)
		w.mu.Unlock()
		cancel()
		return nil, nil, false
	}
	w.running[id] = cancel
	w.mu.Unlock()

	release := func() {
		w.mu.Lock()
		delete(w.running, id)
		w.mu.Unlock()
		cancel()
	}
	return execCtx, release, true
}

/*
Cancel is called by the API. If the record already claimed the ID, it stops
the attempt; otherwise it plants a tombstone so the worker skips the job
when it is finally dequeued. It never writes the store — only the worker
goroutine owns status transitions, which is what keeps cancel/complete free
of a compare-and-swap race.
*/
func (w *Worker) Cancel(id string) {
	w.mu.Lock()
	cancel, running := w.running[id]
	if !running {
		w.cancelled[id] = struct{}{}
	}
	w.mu.Unlock()
	if running {
		cancel()
	}
}

// Running reports how many records have a claimed execution context. w.mu
// already guards the running map for Cancel; a gauge reads under the same lock
// rather than inventing a second source of truth.
func (w *Worker) Running() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.running)
}

// finishCancelled records the cancel/timeout cause in the record.
func (w *Worker) finishCancelled(rec store.Record, cause error) {
	rec.Status = job.StatusCancelled
	if errors.Is(cause, context.DeadlineExceeded) {
		rec.Err = fmt.Sprintf("job timed out after %s", w.cfg.Timeout)
	} else {
		rec.Err = "job cancelled"
	}
	w.save(rec)
}

/*
backoffFor computes base * 2^(attempt-1) without overflowing time.Duration.
Doubling an int64 wraps negative after ~63 steps; time.NewTimer treats a
non-positive delay as "fire now", so an unbounded shift silently becomes a
hot retry loop. Saturating at the largest Duration keeps the wait long.
*/
func backoffFor(base time.Duration, attempt int) time.Duration {
	if attempt < 1 {
		return base
	}
	const max = time.Duration(math.MaxInt64)
	d := base
	for i := 1; i < attempt; i++ {
		if d > max/2 {
			return max
		}
		d *= 2
	}
	return d
}

/*
wait sleeps for d, but wakes early when either context ends: shutdown must
not be delayed by a backoff timer, and a cancel must interrupt the wait
immediately. defer timer.Stop is the cleanup that prevents a fired timer's
resources from lingering when a context branch wins.
*/
func (w *Worker) wait(ctx, execCtx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-execCtx.Done():
		return false
	case <-t.C:
		/*
			Both cases can be ready at once (the timer fired as shutdown
			landed) and select chooses pseudo-randomly — so the timer must
			re-check the contexts, or one more attempt starts after Ctrl-C.
			This is V2's post-select priority rule in queue.work, applied to
			a timer instead of a channel receive.
		*/
	}
	return ctx.Err() == nil && execCtx.Err() == nil
}

/*
save persists rec and reports failure to stderr. The mutex is the same
reasoning as V3: N workers share this Writer and an arbitrary io.Writer is
not goroutine-safe.
*/
func (w *Worker) save(rec store.Record) bool {
	if err := w.st.Save(rec); err != nil {
		w.report(fmt.Errorf("save job %s: %w", rec.ID, err))
		return false
	}
	return true
}

/*
report serializes writes to the shared stderr Writer. N workers call this
concurrently, and an arbitrary io.Writer is not goroutine-safe — V3's rule,
now shared by save and heartbeat failures.
*/
func (w *Worker) report(err error) {
	w.errMu.Lock()
	defer w.errMu.Unlock()
	fmt.Fprintf(w.stderr, "forge: %v\n", err)
}

/*
startHeartbeat runs a ticker goroutine that refreshes the record's liveness
until the returned stop function is called. The returned function closes the
stop channel AND waits on done: stopping without joining would let one more
tick land after the caller has saved the final status. Every goroutine gets a
stop path, and every stop path joins.
*/
func (w *Worker) startHeartbeat(id string) func() {
	if w.cfg.Heartbeat <= 0 {
		return func() {}
	}

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(w.cfg.Heartbeat)
		defer t.Stop() // a ticker is a runtime resource; defer is its ledger entry
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				if err := w.st.Heartbeat(id, time.Now()); err != nil {
					/*
						ErrNotRunning/ErrNotFound mean the record already ended;
						that is the normal way a heartbeat retires, not a fault.
						Anything else is reported once and ends the goroutine:
						retrying a broken disk every tick would only spam stderr.
					*/
					if !errors.Is(err, store.ErrNotRunning) && !errors.Is(err, store.ErrNotFound) {
						w.report(fmt.Errorf("heartbeat job %s: %w", id, err))
					}
					return
				}
			}
		}
	}()

	return func() {
		close(stop)
		<-done
	}
}
