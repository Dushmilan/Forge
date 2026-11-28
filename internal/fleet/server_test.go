package fleet_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Dushmilan/Forge/internal/fleet"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/metrics"
	"github.com/Dushmilan/Forge/internal/queue"
	"github.com/Dushmilan/Forge/internal/resource"
	"github.com/Dushmilan/Forge/internal/store"
)

// discardLogger keeps test output clean; the server logs refusals and
// aborts, and the tests assert on behavior, not on log lines.
func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// env bundles one fleet server with the real store, queue, and pool.
// The handlers are exercised through the http.Handler directly — no
// sockets — so the tests stay deterministic and fast.
type env struct {
	t    *testing.T
	st   *store.Store
	q    *queue.Queue
	pool *resource.Pool
	srv  *fleet.Server
	h    http.Handler
	ctx  context.Context
}

func newEnv(t *testing.T, cfg fleet.Config, caps map[string]int) *env {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	st := store.New(t.TempDir())
	q := queue.New()
	pool := resource.New(caps)
	srv := fleet.New(q, st, pool, cfg, discardLogger(), metrics.New())
	return &env{t: t, st: st, q: q, pool: pool, srv: srv, h: srv.Handler(), ctx: ctx}
}

// seed admits a pending record through the public store and queue APIs.
func (e *env) seed(id string, resources ...string) store.Record {
	e.t.Helper()
	rec, _, err := e.st.Create(store.Record{
		ID:        id,
		Command:   []string{"true"},
		Status:    job.StatusPending,
		Resources: resources,
	})
	if err != nil {
		e.t.Fatalf("seed %s: %v", id, err)
	}
	if err := e.q.Enqueue(e.ctx, rec); err != nil {
		e.t.Fatalf("enqueue %s: %v", id, err)
	}
	return rec
}

// do performs one request against the handler with an optional body and
// headers; httptest keeps the transport out of the picture.
func (e *env) do(method, target, body string, hdr map[string]string) *httptest.ResponseRecorder {
	e.t.Helper()
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, r)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	e.h.ServeHTTP(w, req)
	return w
}

func (e *env) claim(worker, wait string) *httptest.ResponseRecorder {
	e.t.Helper()
	return e.do("POST", "/claim?wait="+wait, "", map[string]string{"X-Worker-Id": worker})
}

func decodeRecord(t *testing.T, w *httptest.ResponseRecorder) store.Record {
	t.Helper()
	var rec store.Record
	if err := json.Unmarshal(w.Body.Bytes(), &rec); err != nil {
		t.Fatalf("decode record: %v (body %q)", err, w.Body.String())
	}
	return rec
}

func TestClaimReturnsLeasedRecord(t *testing.T) {
	e := newEnv(t, fleet.Config{MaxAttempts: 2, Backoff: 100 * time.Millisecond, LeaseTTL: 10 * time.Second}, nil)
	e.seed("a")

	w := e.claim("w-1", "100ms")
	if w.Code != http.StatusOK {
		t.Fatalf("claim status = %d, want 200 (body %q)", w.Code, w.Body.String())
	}
	rec := decodeRecord(t, w)
	if rec.ID != "a" || rec.Status != job.StatusRunning {
		t.Fatalf("claimed %+v, want a running", rec)
	}
	if rec.LeaseToken != 1 || rec.LeaseOwner != "w-1" {
		t.Fatalf("lease = token %d owner %q, want token 1 owner w-1", rec.LeaseToken, rec.LeaseOwner)
	}
	if e.q.Depth() != 0 {
		t.Fatalf("queue depth = %d, want 0", e.q.Depth())
	}
}

func TestClaimRequiresWorkerIDHeader(t *testing.T) {
	e := newEnv(t, fleet.Config{MaxAttempts: 2}, nil)
	if w := e.do("POST", "/claim?wait=5ms", "", nil); w.Code != http.StatusBadRequest {
		t.Fatalf("claim without worker id = %d, want 400", w.Code)
	}
}

func TestClaimWaitTimeoutReturns204(t *testing.T) {
	e := newEnv(t, fleet.Config{MaxAttempts: 2}, nil)
	if w := e.claim("w-1", "5ms"); w.Code != http.StatusNoContent {
		t.Fatalf("empty queue claim = %d, want 204", w.Code)
	}
}

func TestClaimDoesNotRepushCancelledRecord(t *testing.T) {
	e := newEnv(t, fleet.Config{MaxAttempts: 2}, nil)
	e.seed("a")
	if _, err := e.st.CancelLease("a"); err != nil {
		t.Fatalf("cancel: %v", err)
	}

	w := e.claim("w-1", "100ms")
	if w.Code != http.StatusNoContent {
		t.Fatalf("claim of cancelled record = %d, want 204", w.Code)
	}
	// A re-push here would be poison: the record can never be claimed, so
	// every claim attempt would spin on it forever.
	if e.q.Depth() != 0 {
		t.Fatalf("queue depth = %d, want 0", e.q.Depth())
	}
}

func TestClaimReleasesOnAbort(t *testing.T) {
	e := newEnv(t, fleet.Config{MaxAttempts: 2}, map[string]int{"gpu": 1})
	e.seed("a", "gpu")
	e.seed("b", "gpu")
	if _, err := e.st.CancelLease("a"); err != nil {
		t.Fatalf("cancel: %v", err)
	}

	if w := e.claim("w-1", "100ms"); w.Code != http.StatusNoContent {
		t.Fatalf("claim of cancelled gpu record = %d, want 204", w.Code)
	}
	// The aborted claim acquired gpu capacity before the store refused it;
	// if that capacity leaked, this claim would starve and fail.
	w := e.claim("w-1", "100ms")
	if w.Code != http.StatusOK {
		t.Fatalf("second claim = %d, want 200 (body %q)", w.Code, w.Body.String())
	}
	if rec := decodeRecord(t, w); rec.ID != "b" {
		t.Fatalf("second claim got %q, want b", rec.ID)
	}
}

func TestHeartbeatRefreshesAndRejectsStale(t *testing.T) {
	e := newEnv(t, fleet.Config{MaxAttempts: 2}, nil)
	e.seed("a")
	claimed := decodeRecord(t, e.claim("w-1", "100ms"))

	body := `{"id":"a","token":` + itoa(claimed.LeaseToken) + `}`
	if w := e.do("POST", "/heartbeat", body, nil); w.Code != http.StatusNoContent {
		t.Fatalf("heartbeat = %d, want 204 (body %q)", w.Code, w.Body.String())
	}
	rec, err := e.st.Get("a")
	if err != nil {
		t.Fatalf("get after heartbeat: %v", err)
	}
	if rec.LastHeartbeat == nil || rec.LastHeartbeat.Before(*claimed.LastHeartbeat) {
		t.Fatalf("heartbeat did not advance: before %v after %v", claimed.LastHeartbeat, rec.LastHeartbeat)
	}

	stale := `{"id":"a","token":` + itoa(claimed.LeaseToken+1) + `}`
	w := e.do("POST", "/heartbeat", stale, nil)
	if w.Code != http.StatusConflict {
		t.Fatalf("stale heartbeat = %d, want 409", w.Code)
	}
	if !strings.Contains(w.Body.String(), "lease token rejected") {
		t.Fatalf("stale heartbeat body %q lacks ErrLeaseLost", w.Body.String())
	}
}

func itoa(v int64) string {
	if v == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for v > 0 {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
	}
	return string(b[i:])
}

func TestCompleteSuccess(t *testing.T) {
	e := newEnv(t, fleet.Config{MaxAttempts: 2}, nil)
	e.seed("a")
	claimed := decodeRecord(t, e.claim("w-1", "100ms"))

	w := e.do("POST", "/complete", `{"id":"a","token":`+itoa(claimed.LeaseToken)+`,"exit_code":0,"stdout":"ok"}`, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("complete = %d, want 200 (body %q)", w.Code, w.Body.String())
	}
	rec, err := e.st.Get("a")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if rec.Status != job.StatusSucceeded || rec.Result.Stdout != "ok" {
		t.Fatalf("after complete: %+v, want succeeded with stdout ok", rec)
	}
}

func TestCompleteFailureRetriesAndReenqueues(t *testing.T) {
	e := newEnv(t, fleet.Config{MaxAttempts: 2, Backoff: 100 * time.Millisecond}, nil)
	e.seed("a")
	claimed := decodeRecord(t, e.claim("w-1", "100ms"))

	w := e.do("POST", "/complete", `{"id":"a","token":`+itoa(claimed.LeaseToken)+`,"exit_code":1,"stderr":"boom"}`, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("complete = %d, want 200 (body %q)", w.Code, w.Body.String())
	}
	rec, err := e.st.Get("a")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if rec.Status != job.StatusPending || rec.ReadyAt == nil {
		t.Fatalf("after failed attempt: %+v, want pending with ReadyAt", rec)
	}
	if rec.Attempts != 1 {
		t.Fatalf("attempts = %d, want 1", rec.Attempts)
	}
	if e.q.Depth() != 1 {
		t.Fatalf("queue depth = %d, want 1 (retry must be re-enqueued)", e.q.Depth())
	}
}

func TestCompleteStaleOrUnknown(t *testing.T) {
	e := newEnv(t, fleet.Config{MaxAttempts: 2}, nil)
	e.seed("a")
	claimed := decodeRecord(t, e.claim("w-1", "100ms"))

	if w := e.do("POST", "/complete", `{"id":"nope","token":1,"exit_code":0}`, nil); w.Code != http.StatusNotFound {
		t.Fatalf("unknown complete = %d, want 404", w.Code)
	}
	stale := `{"id":"a","token":` + itoa(claimed.LeaseToken+1) + `,"exit_code":0}`
	if w := e.do("POST", "/complete", stale, nil); w.Code != http.StatusConflict {
		t.Fatalf("stale complete = %d, want 409", w.Code)
	}
}

func TestCompleteReleasesExactlyOnce(t *testing.T) {
	e := newEnv(t, fleet.Config{MaxAttempts: 2}, map[string]int{"gpu": 1})
	e.seed("a", "gpu")
	e.seed("b", "gpu")
	claimed := decodeRecord(t, e.claim("w-1", "100ms"))

	w := e.do("POST", "/complete", `{"id":"a","token":`+itoa(claimed.LeaseToken)+`,"exit_code":0}`, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("complete = %d, want 200 (body %q)", w.Code, w.Body.String())
	}
	// Release is the sweeper's and the shutdown path's tool too; it must
	// be idempotent or a double release would mint capacity.
	e.srv.Release("a")
	w = e.claim("w-1", "100ms")
	if w.Code != http.StatusOK {
		t.Fatalf("claim after release = %d, want 200 (body %q)", w.Code, w.Body.String())
	}
	if rec := decodeRecord(t, w); rec.ID != "b" {
		t.Fatalf("claim after release got %q, want b", rec.ID)
	}
}
