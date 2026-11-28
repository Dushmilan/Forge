/*
Package recovery reconciles the store with a fresh process. A crash leaves
records asserting states no goroutine is working on any more: running jobs
with a dead worker, pending jobs that were still buffered in the channel.
Recovery turns that snapshot back into a runnable queue before the pool
starts, so startup never depends on what the previous process happened to
have in memory.

With a worker fleet the ownership question moves from "this process" to "a
lease": boot cannot tell a crash from a live remote worker, so it leaves
running records alone and Sweep — driven by a ticker — lets the lease TTL
decide.
*/
package recovery

import (
	"fmt"
	"math"
	"time"

	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/store"
)

// Config is the policy a restart uses to judge interrupted work. MaxAttempts
// is the current process's budget; a restart with a smaller budget may fail a
// job the previous process would have retried. LeaseTTL is how long a silent
// running record is presumed alive; Backoff is the base delay scheduled as
// ReadyAt when a failed attempt is requeued; Fleet says remote workers may
// own running records.
type Config struct {
	MaxAttempts int
	LeaseTTL    time.Duration
	Backoff     time.Duration
	Fleet       bool
}

/*
Sweep expires stale leases and returns the records it requeued (now pending)
or failed. A running record with no heartbeat older than the TTL is presumed
dead — at-least-once delivery means its job runs again, and the token bump
inside store.Expire is what makes the presumed-dead worker's late writes
harmless. Passing now in is what keeps tests off the clock.
*/
func Sweep(st *store.Store, cfg Config, now time.Time) ([]store.Record, error) {
	records, err := st.List()
	if err != nil {
		return nil, fmt.Errorf("recovery: sweep list: %w", err)
	}

	cutoff := now.Add(-cfg.LeaseTTL)
	var expired []store.Record
	for _, rec := range records {
		if rec.Status != job.StatusRunning {
			continue
		}
		if rec.LastHeartbeat != nil && !rec.LastHeartbeat.Before(cutoff) {
			continue
		}

		// The attempt is already counted; schedule the next one only while
		// budget remains, mirroring the worker's own retry policy.
		var retryAt *time.Time
		if rec.Attempts < cfg.MaxAttempts {
			next := now.Add(backoffFor(cfg.Backoff, rec.Attempts))
			retryAt = &next
		}
		next, err := st.Expire(rec.ID, retryAt)
		if err != nil {
			return nil, fmt.Errorf("recovery: expire %s: %w", rec.ID, err)
		}
		expired = append(expired, next)
	}
	return expired, nil
}

/*
backoffFor computes base * 2^(attempt-1) without overflowing time.Duration.
It duplicates the worker's unexported helper deliberately: the worker waits
in process, while recovery persists a ReadyAt, and the two mechanisms must
stay free to diverge without one owning the other's formula.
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
Recover repairs orphaned records and returns the ones the caller must enqueue.
Without a fleet, a running record is an orphan by definition: this process
just started and is the only one allowed to run jobs. With a fleet, a remote
worker may still own it, so running records are left to Sweep's heartbeat-age
check — boot and liveness are different questions once a second process can
own a record.
*/
func Recover(st *store.Store, cfg Config) ([]store.Record, error) {
	records, err := st.List()
	if err != nil {
		return nil, fmt.Errorf("recovery: list: %w", err)
	}

	var requeue []store.Record
	for _, rec := range records {
		switch rec.Status {
		case job.StatusPending:
			// Already runnable; recovery only needs to hand it to the queue.
			requeue = append(requeue, rec)

		case job.StatusRunning:
			if cfg.Fleet {
				// A live remote lease is not ours to repair; the TTL decides.
				continue
			}
			/*
				The interrupted attempt was counted when it started, so a
				restart costs one attempt rather than resetting the budget.
				Exhausted records fail here: a job that kills the process
				every time must not crash-loop forever.
			*/
			if rec.Attempts >= cfg.MaxAttempts {
				rec.Status = job.StatusFailed
				rec.Err = fmt.Sprintf("job interrupted by forge restart; attempts exhausted (%d/%d)", rec.Attempts, cfg.MaxAttempts)
			} else {
				rec.Status = job.StatusPending
				rec.Err = fmt.Sprintf("job interrupted by forge restart after attempt %d", rec.Attempts)
				requeue = append(requeue, rec)
			}
			/*
				Save enforces the state machine, so this repair is only
				possible because running→pending and running→failed are
				explicit edges. A repair the store refused would be a bug
				worth surfacing, hence the wrapped error instead of a
				skipped record.
			*/
			if err := st.Save(rec); err != nil {
				return nil, fmt.Errorf("recovery: save %s: %w", rec.ID, err)
			}
		}
	}
	return requeue, nil
}
