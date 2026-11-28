// Package fleet serves jobs to remote workers over HTTP.
//
// The server keeps every piece of truth — records, retry budget, resource
// capacity, and the clock. A worker holds a lease while it runs one
// attempt; the lease's fencing token makes the server the only place a
// result can land, even when a worker dies mid-attempt and the record is
// requeued. That is the whole coordination story: at-least-once delivery
// made safe by comparing tokens, not by believing workers.
package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/Dushmilan/Forge/internal/executor"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/metrics"
	"github.com/Dushmilan/Forge/internal/queue"
	"github.com/Dushmilan/Forge/internal/resource"
	"github.com/Dushmilan/Forge/internal/store"
)

// Config holds the server-side adjudication rules. MaxAttempts and Backoff
// are the V4 retry budget relocated: workers no longer sleep between
// attempts, they hand the record back and the server schedules ReadyAt.
type Config struct {
	MaxAttempts int
	Backoff     time.Duration
	LeaseTTL    time.Duration
}

// Server is the HTTP face of one owning server process.
type Server struct {
	q    *queue.Queue
	st   *store.Store
	pool *resource.Pool
	cfg  Config
	log  *slog.Logger
	m    *metrics.Metrics

	// held maps a claimed record's ID to the release closure for the
	// resource capacity acquired for it. The mutex guards exactly this
	// map: every release deletes first, then calls, so a double release
	// can never mint capacity.
	mu   sync.Mutex
	held map[string]func()
}

// New builds a fleet server over the real queue, store, and pool.
func New(q *queue.Queue, st *store.Store, pool *resource.Pool, cfg Config, log *slog.Logger, m *metrics.Metrics) *Server {
	return &Server{
		q:    q,
		st:   st,
		pool: pool,
		cfg:  cfg,
		log:  log,
		m:    m,
		held: make(map[string]func()),
	}
}

// Handler returns the three-route fleet mux. It is deliberately separate
// from the public API handler: the fleet port is a different trust
// boundary, like V9's debug listener.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /claim", s.handleClaim)
	mux.HandleFunc("POST /heartbeat", s.handleHeartbeat)
	mux.HandleFunc("POST /complete", s.handleComplete)
	return mux
}

// Release frees the capacity held for one claimed record. It is
// idempotent by design: the sweeper and completion paths can both call it,
// and a second call finds nothing to release.
func (s *Server) Release(id string) {
	s.mu.Lock()
	release := s.held[id]
	delete(s.held, id)
	s.mu.Unlock()
	if release != nil {
		release()
	}
}

func (s *Server) hold(id string, release func()) {
	s.mu.Lock()
	s.held[id] = release
	s.mu.Unlock()
}

// handleClaim hands out one leased record, long-polling the queue for up
// to the wait budget. The context does the waiting: Next parks on ctx,
// notify, or the clock, so the handler never polls.
func (s *Server) handleClaim(w http.ResponseWriter, r *http.Request) {
	worker := r.Header.Get("X-Worker-Id")
	if worker == "" {
		writeError(w, http.StatusBadRequest, "missing X-Worker-Id header")
		return
	}
	wait := time.Second
	if v := r.URL.Query().Get("wait"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid wait duration")
			return
		}
		wait = d
	}

	waitCtx, cancel := context.WithTimeout(r.Context(), wait)
	defer cancel()
	rec, ok := s.q.Next(waitCtx)
	if !ok {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	// Capacity is server-owned: acquire before the store claim so two
	// workers can never oversubscribe a resource.
	release, err := s.pool.Acquire(r.Context(), rec.Resources)
	if err != nil {
		s.abandon(rec)
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	claimed, err := s.st.Claim(rec.ID, worker, time.Now())
	if err != nil {
		// The record was taken from the queue but cannot be claimed:
		// cancelled meanwhile, or vanished. Give capacity back first, then
		// decide whether the record may return to the queue.
		release()
		s.abandon(rec)
		if errors.Is(err, store.ErrNotFound) || errors.Is(err, job.ErrInvalidTransition) {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	s.hold(claimed.ID, release)
	s.m.FleetClaim()
	writeJSON(w, http.StatusOK, claimed)
}

// abandon returns a popped-but-unclaimed record to the queue only if it is
// still pending in the store. A cancelled record must not return: it could
// never be claimed again and would poison every future claim.
func (s *Server) abandon(rec store.Record) {
	cur, err := s.st.Get(rec.ID)
	if err != nil || cur.Status != job.StatusPending {
		return
	}
	// The request may already be cancelled by the wait deadline; the
	// re-push must still happen, so it deliberately does not inherit that
	// cancellation.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(context.Background()), time.Second)
	defer cancel()
	if err := s.q.Enqueue(ctx, cur); err != nil {
		s.log.Error("fleet: re-push after aborted claim failed", "id", rec.ID, "err", err)
	}
}

// handleHeartbeat refreshes the lease with the server's own clock. A
// worker sending timestamps would let clock skew shorten or stretch a
// lease; this endpoint is why workers send none.
func (s *Server) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	var in struct {
		ID    string `json:"id"`
		Token int64  `json:"token"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.ID == "" {
		writeError(w, http.StatusBadRequest, "invalid heartbeat body")
		return
	}
	switch err := s.st.Touch(in.ID, in.Token, time.Now()); {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, store.ErrNotRunning), errors.Is(err, store.ErrLeaseLost):
		s.m.FencedReject()
		writeError(w, http.StatusConflict, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}

// handleComplete accepts the attempt's outcome and adjudicates it. Success
// and failure are both decided here, against the persisted budget, so a
// worker dying between attempts never loses the retry bookkeeping.
func (s *Server) handleComplete(w http.ResponseWriter, r *http.Request) {
	var in struct {
		ID       string `json:"id"`
		Token    int64  `json:"token"`
		ExitCode int    `json:"exit_code"`
		Stdout   string `json:"stdout"`
		Stderr   string `json:"stderr"`
		Error    string `json:"error"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.ID == "" {
		writeError(w, http.StatusBadRequest, "invalid complete body")
		return
	}

	rec, err := s.st.Get(in.ID)
	if err != nil {
		writeStoreError(w, err)
		return
	}

	out := store.Outcome{
		Result: executor.Result{ExitCode: in.ExitCode, Stdout: in.Stdout, Stderr: in.Stderr},
		Err:    in.Error,
	}
	if in.ExitCode == 0 && in.Error == "" {
		out.Succeeded = true
	} else if rec.Attempts < s.cfg.MaxAttempts {
		at := time.Now().Add(backoffFor(s.cfg.Backoff, rec.Attempts))
		out.RetryAt = &at
	}

	fin, err := s.st.Finish(in.ID, in.Token, time.Now(), out)
	if err != nil {
		// A fenced-out completion owns nothing anymore: the capacity may
		// already belong to the record's new lease, so do not release it.
		if errors.Is(err, store.ErrNotRunning) || errors.Is(err, store.ErrLeaseLost) {
			s.m.FencedReject()
		}
		writeStoreError(w, err)
		return
	}
	s.Release(fin.ID)

	if fin.Status == job.StatusPending {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), time.Second)
		defer cancel()
		if err := s.q.Enqueue(ctx, fin); err != nil {
			// The retry survives in the store with its ReadyAt; a full
			// queue only delays it until the next boot, like V5.
			s.log.Error("fleet: retry re-enqueue refused", "id", fin.ID, "err", err)
		}
	}
	writeJSON(w, http.StatusOK, fin)
}

// writeStoreError maps the store's sentinels onto HTTP status codes.
func writeStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, store.ErrNotRunning), errors.Is(err, store.ErrLeaseLost):
		writeError(w, http.StatusConflict, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

// backoffFor mirrors the worker's saturation formula: double the base per
// attempt and stop at MaxInt64. The code is deliberately duplicated
// because the mechanisms differ — the worker waits in process, the fleet
// persists a ReadyAt — and coupling them would hide that distinction.
func backoffFor(base time.Duration, attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := base
	for i := 1; i < attempt; i++ {
		if d > math.MaxInt64/2 {
			return math.MaxInt64
		}
		d *= 2
	}
	return d
}
