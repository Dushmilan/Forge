# V9 — Observability Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make Forge operable: structured `slog` events from the worker and API, per-process `expvar` counters and gauges, and `pprof` — all with the debug surface on a separate, opt-in listener.

**Architecture:** A new `internal/metrics` package wraps `expvar.NewMap` (deliberately not `expvar.Publish`, so tests can construct many independent instances) and renders it as JSON. `internal/worker` and `internal/api` gain a `*slog.Logger` and `*metrics.Metrics`; `internal/queue` and `internal/worker` expose `Depth()`/`Running()` for gauges. `cmd/forge` builds the logger from flags, owns the metrics instance, and serves `/debug/vars` plus pprof on `-debug-addr`, which is off by default and never mounted on the job API mux.

**Tech Stack:** Go 1.22.2, standard library only (`log/slog`, `expvar`, `net/http/pprof`, `net/http/httptest`, `encoding/json`).

**Spec:** `docs/versions/V9.md`

## Global Constraints

- TDD per AGENTS.md: one failing test before each implementation slice; never refactor while RED; tests assert through public interfaces.
- No `time.Sleep` as synchronization — channels or bounded polls with a deadline only.
- `*slog.Logger` and `*metrics.Metrics` are required constructor arguments (the same contract as `acq`): callers pass a real instance. Tests never use `slog.Default()` or the global expvar registry.
- Keep `internal/metrics` free of imports from `queue` and `worker`; gauges are wired as `func() int64` via `SetGauges`.
- Never log a job's stdout/stderr or its full command at info level; the command may appear only at `debug`.
- `cmd/forge` startup lines stay plain stdout and unchanged in shape: `listening on <addr>\n`; the new one is `debug listening on <addr>\n`.
- No debug route is registered on the job API mux.
- Every task leaves the tree compiling and its package tests green (`go test ./... -race` where practical).
- Concept comments explain the Go idea (block-comment style used in these files), not the syntax.
- Final verification: `gofmt -l .` empty, `go vet ./...` clean, `go test ./... -race` green, `go mod tidy` leaves `go.mod` unchanged.
- Stdlib only; no new dependencies.

## Review Focus

The failure modes the spec implies but no single feature test names on its own. Each line is pinned by the task named.

1. **Repeated servers in one test process** — `expvar.Publish` panics on a duplicate name, and `go test ./cmd/forge` starts `runServe` many times. Metrics must be a per-instance `expvar.Map`. Pinned by the two-instance assertion in Task 1.
2. **Job output leaking into logs** — a job's stdout/stderr can be huge or secret. Pinned by the sentinel-output assertion in Task 7.
3. **Wrong level or status in request logs** — a handler that never calls `WriteHeader` is an implicit 200; 4xx must be `INFO` and 5xx `WARN`. Pinned by both assertions in Task 9.
4. **Debug surface reachable where jobs are submitted** — `/debug/vars` must not exist on the API address. Pinned by the API-address 404 in Task 10.
5. **A failed debug bind starting work anyway** — the debug listener is bound before the pool; a bind failure must exit 1 with no worker started and no leaked API listener. Pinned by Task 10's bind-failure test.

---

### Task 1: Metrics counters and their JSON handler

**Files:**
- Create: `internal/metrics/metrics.go`
- Test: `internal/metrics/metrics_test.go`

**Interfaces:**
- Consumes: nothing.
- Produces: `metrics.New() *Metrics`; methods `JobSubmitted()`, `AttemptStarted()`, `JobSucceeded()`, `JobFailed()`, `JobCancelled()`, `Retry()`; `Handler() http.Handler` serving `{"jobs_submitted":N,...}` with `Content-Type: application/json; charset=utf-8`.

- [ ] **Step 1: Write the failing test**

```go
package metrics_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Dushmilan/Forge/internal/metrics"
)

func TestMetricsCountersRenderAsJSON(t *testing.T) {
	m := metrics.New()
	m.JobSubmitted()
	m.AttemptStarted()
	m.JobSucceeded()
	m.JobFailed()
	m.JobCancelled()
	m.Retry()

	got := render(t, m)
	want := map[string]float64{
		"jobs_submitted": 1, "attempts_started": 1, "jobs_succeeded": 1,
		"jobs_failed": 1, "jobs_cancelled": 1, "retries": 1,
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %v, want %v", k, got[k], v)
		}
	}

	// Two instances must not share state: expvar.Publish's global registry
	// would make this fail and would panic on the second server in one test run.
	other := render(t, metrics.New())
	if other["jobs_submitted"] != 0 {
		t.Errorf("second Metrics shares state: jobs_submitted = %v, want 0", other["jobs_submitted"])
	}
}

func render(t *testing.T, m *metrics.Metrics) map[string]float64 {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/vars", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Errorf("Content-Type = %q, want application/json; charset=utf-8", ct)
	}
	var got map[string]float64
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("body is not JSON: %v (%s)", err, rec.Body.String())
	}
	return got
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./internal/metrics`
Expected: FAIL to compile — no package `internal/metrics`.

- [ ] **Step 3: Implement the counters**

`Metrics` holds `vars *expvar.Map` created with `expvar.NewMap("forge")`. Each method is one `m.vars.Add("<key>", 1)`. `Handler` sets the JSON content type and writes `m.vars.String()`. Package comment: `expvar.Map` is a map of `expvar.Var`s that renders itself as JSON; `NewMap` does not publish to the global registry, so each instance is independent and a test can run servers repeatedly without a duplicate-name panic.

```go
type Metrics struct {
	vars *expvar.Map
}

func New() *Metrics
func (m *Metrics) Handler() http.Handler
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `go test ./internal/metrics -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/metrics/metrics.go internal/metrics/metrics_test.go
git commit -m "feat(metrics): count jobs and expose them as expvar JSON"
```

---

### Task 2: Attempt-duration summary

**Files:**
- Modify: `internal/metrics/metrics.go`
- Test: `internal/metrics/metrics_test.go`

**Interfaces:**
- Consumes: Task 1's `New`/`Handler`.
- Produces: `ObserveAttempt(time.Duration)`; the handler now also renders `"attempt_duration_ms": {"count":N,"total_ms":N,"max_ms":N}`.

- [ ] **Step 1: Write the failing test**

```go
func TestMetricsAttemptDurationSummary(t *testing.T) {
	m := metrics.New()
	m.ObserveAttempt(10 * time.Millisecond)
	m.ObserveAttempt(30 * time.Millisecond)
	m.ObserveAttempt(20 * time.Millisecond)

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/vars", nil))

	var body struct {
		Attempt struct {
			Count int64 `json:"count"`
			Total int64 `json:"total_ms"`
			Max   int64 `json:"max_ms"`
		} `json:"attempt_duration_ms"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	if body.Attempt.Count != 3 || body.Attempt.Total != 60 || body.Attempt.Max != 30 {
		t.Errorf("attempt_duration_ms = %+v, want count=3 total=60 max=30", body.Attempt)
	}
}
```

New import: `time`.

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./internal/metrics -run TestMetricsAttemptDurationSummary`
Expected: FAIL — `m.ObserveAttempt undefined` (and no `attempt_duration_ms` key).

- [ ] **Step 3: Implement the summary**

Add a `sync.Mutex` and three fields (`count int64`, `total time.Duration`, `max time.Duration`) guarded by it. `ObserveAttempt(d)` updates them. Register the derived value in `New`:

```go
m.vars.Set("attempt_duration_ms", expvar.Func(func() any {
	return struct {
		Count int64 `json:"count"`
		Total int64 `json:"total_ms"`
		Max   int64 `json:"max_ms"`
	}{...snapshot under the mutex, d.Milliseconds()...}
}))
```

Comment the concept: `expvar.Func` is evaluated on every render, so the mutex-protected snapshot is read at scrape time; `expvar.Int`'s own atomicity does not extend to a composite value.

- [ ] **Step 4: Run the test to verify it passes**

Run: `go test ./internal/metrics -race`
Expected: PASS, including Task 1's test.

- [ ] **Step 5: Commit**

```bash
git add internal/metrics/metrics.go internal/metrics/metrics_test.go
git commit -m "feat(metrics): summarize attempt durations"
```

---

### Task 3: Queue-depth and running gauges

**Files:**
- Modify: `internal/metrics/metrics.go`
- Test: `internal/metrics/metrics_test.go`

**Interfaces:**
- Consumes: Task 1's `New`/`Handler`.
- Produces: `SetGauges(queueDepth, running func() int64)`; handler renders `"queue_depth":N` and `"jobs_running":N`. Task 10 calls this with `q.Depth` and `w.Running`.

- [ ] **Step 1: Write the failing test**

```go
func TestMetricsGaugesAreReadAtScrapeTime(t *testing.T) {
	depth, running := int64(3), int64(2)
	m := metrics.New()
	m.SetGauges(func() int64 { return depth }, func() int64 { return running })

	first := render(t, m)
	if first["queue_depth"] != 3 || first["jobs_running"] != 2 {
		t.Fatalf("gauges = (%v,%v), want (3,2)", first["queue_depth"], first["jobs_running"])
	}

	depth, running = 0, 1
	second := render(t, m)
	if second["queue_depth"] != 0 || second["jobs_running"] != 1 {
		t.Errorf("gauges after change = (%v,%v), want (0,1)", second["queue_depth"], second["jobs_running"])
	}
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./internal/metrics -run TestMetricsGaugesAreReadAtScrapeTime`
Expected: FAIL — `m.SetGauges undefined`.

- [ ] **Step 3: Implement the gauges**

```go
func (m *Metrics) SetGauges(queueDepth, running func() int64) {
	m.vars.Set("queue_depth", expvar.Func(func() any { return queueDepth() }))
	m.vars.Set("jobs_running", expvar.Func(func() any { return running() }))
}
```

Comment: a counter is stored state, a gauge is a function of current state; this is why gauges are `Func` and counters are `Add`. `metrics` stays independent of `queue`/`worker`.

- [ ] **Step 4: Run the test to verify it passes**

Run: `go test ./internal/metrics -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/metrics/metrics.go internal/metrics/metrics_test.go
git commit -m "feat(metrics): expose queue depth and running jobs as gauges"
```

---

### Task 4: `queue.Depth`

**Files:**
- Modify: `internal/queue/queue.go`
- Test: `internal/queue/queue_test.go`

**Interfaces:**
- Consumes: existing `Queue`/`Enqueue`/`Run`.
- Produces: `(*queue.Queue) Depth() int` — the number of pending records.

- [ ] **Step 1: Write the failing test**

```go
func TestDepthReportsPendingRecords(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	q := queue.New()
	for i := 0; i < 3; i++ {
		if err := q.Enqueue(ctx, store.Record{ID: fmt.Sprintf("j%d", i), Command: []string{"true"}}); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
	}
	if got := q.Depth(); got != 3 {
		t.Fatalf("Depth() = %d, want 3", got)
	}

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	done := make(chan struct{})
	go func() {
		q.Run(ctx, 1, func(context.Context, store.Record) {
			select {
			case started <- struct{}{}:
			default:
			}
			<-release
		})
		close(done)
	}()

	<-started // the pop that took the first record already happened
	if got := q.Depth(); got != 2 {
		t.Errorf("Depth() while one record runs = %d, want 2", got)
	}
	close(release)
	cancel()
	<-done
}
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./internal/queue -run TestDepthReportsPendingRecords`
Expected: FAIL — `q.Depth undefined`.

- [ ] **Step 3: Implement `Depth`**

```go
// Depth reports how many records are pending. The lock is the queue's own:
// len(pending) is only stable while q.mu is held.
func (q *Queue) Depth() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.pending)
}
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `go test ./internal/queue -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/queue/queue.go internal/queue/queue_test.go
git commit -m "feat(queue): expose pending depth"
```

---

### Task 5: `worker.Running`

**Files:**
- Modify: `internal/worker/worker.go`
- Test: `internal/worker/worker_test.go`

**Interfaces:**
- Consumes: existing `Worker`/`Handle`.
- Produces: `(*worker.Worker) Running() int` — records currently claimed.

- [ ] **Step 1: Write the failing test**

```go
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
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./internal/worker -run TestRunningCountsClaimedJobs`
Expected: FAIL — `w.Running undefined`.

- [ ] **Step 3: Implement `Running`**

```go
// Running reports how many records have a claimed execution context.
// w.mu already guards the running map for Cancel; a gauge reads under the
// same lock rather than adding a second source of truth.
func (w *Worker) Running() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.running)
}
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `go test ./internal/worker -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/worker/worker.go internal/worker/worker_test.go
git commit -m "feat(worker): expose the number of claimed jobs"
```

---

### Task 6: Logger flags and structured serve logging

**Files:**
- Modify: `cmd/forge/main.go`
- Test: `cmd/forge/main_test.go`

**Interfaces:**
- Consumes: the injected `stderr io.Writer` that `runServe` already receives.
- Produces: `newLogger(w io.Writer, format, level string) (*slog.Logger, error)` and `parseLevel(string) (slog.Level, error)`; flags `-log-format` (`text`|`json`, default `text`) and `-log-level` (`debug`|`info`|`warn`|`error`, default `info`). Tasks 7–9 receive this logger.

- [ ] **Step 1: Write the failing tests**

```go
func TestNewLoggerHonorsFormatAndLevel(t *testing.T) {
	var buf bytes.Buffer
	log, err := newLogger(&buf, "json", "warn")
	if err != nil {
		t.Fatalf("newLogger: %v", err)
	}
	log.Info("dropped")
	log.Error("kept", "n", 2)

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("lines = %d (%q), want 1", len(lines), buf.String())
	}
	var rec map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
		t.Fatalf("line is not JSON: %v (%q)", err, lines[0])
	}
	if rec["msg"] != "kept" {
		t.Errorf("msg = %v, want kept", rec["msg"])
	}
}

func TestNewLoggerRejectsUnknownFormatAndLevel(t *testing.T) {
	for _, tc := range []struct{ format, level string }{
		{"yaml", "info"},
		{"text", "loud"},
	} {
		if _, err := newLogger(io.Discard, tc.format, tc.level); err == nil {
			t.Errorf("newLogger(%q, %q) = nil error, want an error", tc.format, tc.level)
		}
	}
}

// runServe must build the logger before its validations, so a bad flag value
// is reported through the requested format and still exits 2.
func TestRunServeLogsValidationErrorAsJSON(t *testing.T) {
	var stderr bytes.Buffer
	code := runServe(context.Background(),
		[]string{"-log-format", "json", "-resources", "nope"}, io.Discard, &stderr)
	if code != 2 {
		t.Fatalf("runServe(-resources nope) = %d, want 2", code)
	}
	if !json.Valid(bytes.TrimSpace(stderr.Bytes())) {
		t.Errorf("stderr = %q, want one JSON object", stderr.String())
	}
}
```

New imports: `encoding/json`, `log/slog` only if referenced in assertions (the test above does not need it).

- [ ] **Step 2: Run the tests to verify they fail**

Run: `go test ./cmd/forge -run 'TestNewLogger|TestRunServeLogsValidationError'`
Expected: FAIL to compile — `newLogger` undefined and no such flags.

- [ ] **Step 3: Implement the logger and convert serve's stderr writes**

- Add flags next to the existing ones and validate them immediately after `fs.Parse`:
  ```go
  logFormat := fs.String("log-format", "text", "log format: text or json")
  logLevel := fs.String("log-level", "info", "log level: debug, info, warn, error")
  ```
- `newLogger`: `parseLevel` maps the four names to `slog.Level` (unknown → error), then `slog.NewJSONHandler` or `slog.NewTextHandler` with `&slog.HandlerOptions{Level: lvl}`. Unknown format → error.
- On `newLogger` error: `fmt.Fprintf(stderr, "forge: %v\n", err)` and `return 2` (the logger cannot report its own construction failure).
- Replace every `fmt.Fprintf(stderr, "forge: …")` in `runServe` with logger calls: resource validation → `log.Error("invalid -resources", "error", err)`; worker/attempt/backoff/timeout/heartbeat validation → `log.Error("<flag> must be …")`; recovery failure → `log.Error("recovery failed", "error", err)`; requeue success → `log.Info("recovered jobs", "count", len(requeue))`; requeue failure → `log.Error("requeue failed", "job", rec.ID, "error", err)`; serve error → `log.Error("serve failed", "error", err)`.
- Leave the `listening on %s\n` line on stdout untouched.
- Concept comment: the handler owns format and level; every call site only supplies fields, which is what makes `-log-format json` a one-line decision at the edge.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `go test ./cmd/forge -race`
Expected: PASS — new tests plus all existing serve tests (they pass `io.Discard` as stderr).

- [ ] **Step 5: Commit**

```bash
git add cmd/forge/main.go cmd/forge/main_test.go
git commit -m "feat(forge): add structured logging flags to serve"
```

---

### Task 7: Worker lifecycle logging

**Files:**
- Modify: `internal/worker/worker.go`
- Modify: `cmd/forge/main.go` (pass the logger to `worker.New`)
- Test: `internal/worker/worker_test.go`

**Interfaces:**
- Consumes: Task 6's logger built in `runServe`.
- Produces: `worker.New(st *store.Store, exec executor.Runner, cfg Config, acq Acquirer, log *slog.Logger) *Worker`. Task 8 adds the metrics argument.

- [ ] **Step 1: Write and update the tests**

Add helpers and a lifecycle test at the end of `worker_test.go`:

```go
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// decodeLogs parses one JSON object per line; the test fails on a malformed line.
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

func TestHandleLogsLifecycleWithoutJobOutput(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, nil))
	r := runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
		return executor.Result{Stdout: "SECRET-OUTPUT", ExitCode: 0}, nil
	})
	st := store.New(t.TempDir())
	w := worker.New(st, r, worker.Config{MaxAttempts: 1, Timeout: time.Second}, noAcquire{}, log)

	w.Handle(context.Background(),
		store.Record{ID: "j-log", Command: []string{"true"}, Status: job.StatusPending})

	var started, succeeded bool
	for _, line := range decodeLogs(t, &buf) {
		j, _ := line["job"].(string)
		if j != "j-log" {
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
```

Update the existing constructor call sites:
- `newWorker` and `newWorkerWith` pass `discardLogger()`.
- `TestHandleSaveFailureGoesToStderr` becomes `TestHandleSaveFailureIsLogged`, builds a JSON logger over a `bytes.Buffer`, passes it, and asserts the buffer contains `"job":"j5"` and `"level":"ERROR"`.
- `TestHandleConcurrentSaveFailuresRaceFree` uses a JSON logger over a shared buffer; keep the 8-goroutine shape and the per-id assertions. Update its comment: an `slog.Handler` serializes writes, which is the reason the old `errMu` is no longer needed.
- `TestHandleSurvivesHeartbeatWriteFailure` asserts `"job":"j-hbfail"` in the logger buffer.

- [ ] **Step 2: Run the tests to verify they fail**

Run: `go test ./internal/worker`
Expected: FAIL to compile — `worker.New` still takes an `io.Writer`, so `discardLogger()`/`*slog.Logger` does not fit.

- [ ] **Step 3: Implement the logging seam**

- Replace the `stderr io.Writer` field with `log *slog.Logger`; delete `errMu` and `report`.
- `save` failure: `w.log.Error("save job failed", "job", rec.ID, "error", err)`.
- Heartbeat failure: `w.log.Error("heartbeat failed", "job", id, "error", err)`.
- In `Handle`, start with `log := w.log.With("job", rec.ID)`; log:
  - cancelled before start: `log.Info("job cancelled before start")`
  - exhausted budget: `log.Warn("job failed: attempts exhausted", "attempts", rec.Attempts)`
  - terminal acquire error: `log.Error("resource acquire failed", "error", err)`
  - each attempt: `log.Info("job started", "attempt", attempt)`; after `Run`: `duration := time.Since(start)`
  - success: `log.Info("job succeeded", "attempt", attempt, "exit_code", res.ExitCode, "duration_ms", duration.Milliseconds())`
  - retry: compute `delay := backoffFor(...)` once, `log.Info("job retrying", "attempt", attempt, "delay_ms", delay.Milliseconds(), "error", err)`, then `w.wait(ctx, execCtx, delay)`
  - terminal failure: `log.Warn("job failed", "attempts", attempt, "error", err)`
- Change `finishCancelled` to accept the child logger: `func (w *Worker) finishCancelled(log *slog.Logger, rec store.Record, cause error)`; log `log.Warn("job timed out", "timeout", w.cfg.Timeout.String())` for `context.DeadlineExceeded`, else `log.Info("job cancelled")`.
- Never pass `res.Stdout`/`res.Stderr`/`rec.Command` to a logger (the command is acceptable only at `debug`, and this task adds no debug line).
- Update `cmd/forge/main.go`: `worker.New(..., log)` using Task 6's logger.
- Concept comment: `With` returns a child logger carrying fields; a `slog.Handler` is safe for concurrent use, so the V3 write mutex around `stderr` is retired rather than moved.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `go test ./internal/worker -race && go test ./cmd/forge -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/worker/worker.go internal/worker/worker_test.go cmd/forge/main.go
git commit -m "feat(worker): log job lifecycle with slog"
```

---

### Task 8: Worker lifecycle counters

**Files:**
- Modify: `internal/worker/worker.go`
- Modify: `cmd/forge/main.go` (create the metrics instance and pass it)
- Test: `internal/worker/worker_test.go`

**Interfaces:**
- Consumes: Task 1's counters, Task 2's `ObserveAttempt`, Task 7's constructor.
- Produces: `worker.New(st *store.Store, exec executor.Runner, cfg Config, acq Acquirer, log *slog.Logger, m *metrics.Metrics) *Worker`. Task 9 reuses the same instance.

- [ ] **Step 1: Write the failing test**

```go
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

func metricValue(t *testing.T, m *metrics.Metrics, key string) float64 {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/vars", nil))
	var body map[string]float64
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("metrics body: %v", err)
	}
	return body[key]
}
```

New imports: `encoding/json`, `net/http`, `net/http/httptest`, `github.com/Dushmilan/Forge/internal/metrics`.

- [ ] **Step 2: Run the test to verify it fails**

Run: `go test ./internal/worker -run TestHandleRecordsLifecycleMetrics`
Expected: FAIL to compile — `worker.New` takes 5 arguments, not 6.

- [ ] **Step 3: Implement the counters**

- Add `m *metrics.Metrics` to `Worker`; add the constructor parameter.
- `Handler` early returns: cancelled-before-start → `m.JobCancelled()`; exhausted budget → `m.JobFailed()`; terminal acquire error → `m.JobFailed()`.
- Per attempt: `m.AttemptStarted()`, time `Run`, `m.ObserveAttempt(duration)`.
- Outcomes: success → `m.JobSucceeded()`; context end → `finishCancelled` calls `m.JobCancelled()`; non-final attempt → `m.Retry()`; final attempt → `m.JobFailed()`; `wait` returning false with a live context → `m.JobFailed()`.
- Update `cmd/forge/main.go`: after `q := queue.New()` add `met := metrics.New()` and pass it to `worker.New`.
- Update the helper tests' `worker.New` calls to pass `metrics.New()`; the new test passes its own instance.

- [ ] **Step 4: Run the test to verify it passes**

Run: `go test ./internal/worker -race && go test ./cmd/forge -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/worker/worker.go internal/worker/worker_test.go cmd/forge/main.go
git commit -m "feat(worker): record job lifecycle counters"
```

---

### Task 9: API request logging and submission counter

**Files:**
- Modify: `internal/api/server.go`
- Modify: `cmd/forge/main.go` (pass logger and metrics to `api.New`)
- Test: `internal/api/server_test.go`

**Interfaces:**
- Consumes: Task 1's counters, Task 6's logger, Task 8's metrics instance.
- Produces: `api.New(ctx context.Context, q *queue.Queue, st *store.Store, c Canceller, res Resources, log *slog.Logger, m *metrics.Metrics) *Server`; every request logs `msg="http request"` with `method`, `path`, `status`, `duration_ms` at `INFO` (below 500) or `WARN` (500+); a successful 202 increments `jobs_submitted`.

- [ ] **Step 1: Write the failing tests**

Add to `server_test.go`:

```go
func TestHandlerLogsRequestsAtTheRightLevel(t *testing.T) {
	var logs bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	srv, _, _, _ := newServerWithLogger(t, log)

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/jobs/ghost", nil))

	entry := decodeOneLog(t, &logs)
	if entry["msg"] != "http request" || entry["method"] != "GET" ||
		entry["path"] != "/jobs/ghost" || entry["status"] != float64(404) {
		t.Errorf("request log = %v", entry)
	}
	if entry["level"] != "INFO" {
		t.Errorf("404 logged at %v, want INFO", entry["level"])
	}
	if _, ok := entry["duration_ms"]; !ok {
		t.Errorf("request log has no duration_ms: %v", entry)
	}
}
```

Modify `TestPostJobStoreFailure500` to build its server with a JSON logger into a buffer and assert the 500 line is `WARN` with `status=500`.

Add the submission-counter test:

```go
func TestCreateJobCountsOnlyAcceptedSubmissions(t *testing.T) {
	st := store.New(t.TempDir())
	m := metrics.New()
	srv := api.New(context.Background(), queue.New(), st, &fakeCanceller{}, resource.New(nil),
		slog.New(slog.NewTextHandler(io.Discard, nil)), m)

	post := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/jobs",
			strings.NewReader(`{"command": ["true"]}`))
		req.Header.Set("Idempotency-Key", "same-intent")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}
	if code := post().Code; code != http.StatusAccepted {
		t.Fatalf("first POST = %d, want 202", code)
	}
	if code := post().Code; code != http.StatusOK {
		t.Fatalf("replay POST = %d, want 200", code)
	}
	if got := metricValue(t, m, "jobs_submitted"); got != 1 {
		t.Errorf("jobs_submitted = %v, want 1 (replays do not count)", got)
	}

	// A submission the queue refuses is not accepted work: the handler answers
	// 503 before the increment, so the counter stays at 1.
	cctx, ccancel := context.WithCancel(context.Background())
	ccancel()
	req := httptest.NewRequest(http.MethodPost, "/jobs",
		strings.NewReader(`{"command": ["true"]}`)).WithContext(cctx)
	req.Header.Set("Idempotency-Key", "queue-closed")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("closed-queue POST = %d, want 503", rec.Code)
	}
	if got := metricValue(t, m, "jobs_submitted"); got != 1 {
		t.Errorf("jobs_submitted = %v after a 503, want 1", got)
	}
}
```

Add helpers (one decode-one-JSON-log and one metric read) plus `newServerWithLogger`; update `newServer`, `newServerWithResources`, and every direct `api.New` call to the 7-argument form, using `slog.New(slog.NewTextHandler(io.Discard, nil))` and `metrics.New()`.

- [ ] **Step 2: Run the tests to verify they fail**

Run: `go test ./internal/api`
Expected: FAIL to compile — `api.New` takes 5 arguments; `newServerWithLogger` undefined.

- [ ] **Step 3: Implement the middleware and counter**

- Add `log *slog.Logger` and `m *metrics.Metrics` to `Server`; extend `New`.
- In `Handler`, return `s.logRequests(mux)`.
- `statusWriter` embeds `http.ResponseWriter`, records the first `WriteHeader`, and sets 200 on `Write` when no header was written; `logRequests` reads the final status (default 200 if the handler wrote nothing) and dispatches `s.log.Log(r.Context(), level, "http request", "method", r.Method, "path", r.URL.Path, "status", status, "duration_ms", time.Since(start).Milliseconds())` with `slog.LevelWarn` for `>= 500`, else `slog.LevelInfo`.
- In `createJob`, call `s.m.JobSubmitted()` immediately after `Enqueue` succeeds and before `WriteHeader(202)`: a 503 never reaches it, and the replay branch returns before it.
- Update `cmd/forge/main.go`: `api.New(ctx, q, st, w, pool, log, met)`.
- Concept comments: the middleware is an `http.Handler` wrapping an `http.Handler` — the decorator pattern, not inheritance; `statusWriter` is why the status is knowable after `ServeHTTP`; `Logger.Log` chooses a level at runtime.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `go test ./internal/api -race && go test ./cmd/forge -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/api/server.go internal/api/server_test.go cmd/forge/main.go
git commit -m "feat(api): log requests and count accepted submissions"
```

---

### Task 10: Opt-in debug listener for metrics and pprof

**Files:**
- Modify: `cmd/forge/main.go`
- Test: `cmd/forge/main_test.go`

**Interfaces:**
- Consumes: Task 3's `SetGauges`, Task 9's metrics instance, `queue.Depth`, `worker.Running`.
- Produces: flag `-debug-addr` (default `""`, disabled); when set, a second `http.Server` serves `met.Handler()` at `/debug/vars` and the explicit pprof handlers; prints `debug listening on <addr>\n`; shuts down and joins with the API server; bind failure exits 1 before the worker pool starts.

- [ ] **Step 1: Write the failing tests**

```go
func TestRunServeDebugListenerServesMetricsAndPprof(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	out := newLineWriter()
	code := make(chan int, 1)
	go func() {
		code <- runServe(ctx, []string{
			"-addr", "127.0.0.1:0", "-debug-addr", "127.0.0.1:0", "-data", t.TempDir(),
		}, out, io.Discard)
	}()

	apiAddr := readAddr(t, out, "listening on ")
	debugAddr := readAddr(t, out, "debug listening on ")

	resp, err := http.Get("http://" + debugAddr + "/debug/vars")
	if err != nil {
		t.Fatalf("GET /debug/vars: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("/debug/vars status = %d, want 200", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	for _, key := range []string{`"jobs_submitted"`, `"queue_depth"`, `"jobs_running"`} {
		if !strings.Contains(string(body), key) {
			t.Errorf("/debug/vars missing %s: %s", key, body)
		}
	}

	presp, err := http.Get("http://" + debugAddr + "/debug/pprof/")
	if err != nil {
		t.Fatalf("GET /debug/pprof/: %v", err)
	}
	presp.Body.Close()
	if presp.StatusCode != http.StatusOK {
		t.Errorf("/debug/pprof/ status = %d, want 200", presp.StatusCode)
	}

	// The job API must not carry the debug surface.
	aresp, err := http.Get("http://" + apiAddr + "/debug/vars")
	if err != nil {
		t.Fatalf("GET API /debug/vars: %v", err)
	}
	aresp.Body.Close()
	if aresp.StatusCode != http.StatusNotFound {
		t.Errorf("API /debug/vars = %d, want 404", aresp.StatusCode)
	}

	cancel()
	select {
	case c := <-code:
		if c != 0 {
			t.Errorf("runServe() = %d, want 0", c)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runServe did not shut down")
	}
}

func TestRunServeDebugBindFailureExitsBeforeServing(t *testing.T) {
	blocker, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Close()

	var stdout, stderr bytes.Buffer
	code := runServe(context.Background(), []string{
		"-addr", "127.0.0.1:0", "-debug-addr", blocker.Addr().String(), "-data", t.TempDir(),
	}, &stdout, &stderr)
	if code != 1 {
		t.Errorf("runServe with busy debug addr = %d, want 1", code)
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want no listener announced", stdout.String())
	}
}
```

`readAddr(t, out, prefix)` is a helper that receives one line from `out.ch`, trims the prefix, and fails on a mismatch or a 10s deadline.

- [ ] **Step 2: Run the tests to verify they fail**

Run: `go test ./cmd/forge -run TestRunServeDebug`
Expected: FAIL — `flag provided but not defined: -debug-addr` (exit 2), or no `debug listening on` line.

- [ ] **Step 3: Implement the debug server**

- Add `debugAddr := fs.String("debug-addr", "", "address for /debug/vars and /debug/pprof (empty disables)")`.
- After `met := metrics.New()` and `w := worker.New(...)`: `met.SetGauges(q.Depth, w.Running)`.
- After the API listener binds and before the worker pool starts, bind the debug listener when the flag is set. On bind error: log it, close the already-bound API listener (`_ = ln.Close()`), and `return 1`.
- Build the admin mux explicitly (import `net/http/pprof` for the handlers; do not rely on the side-effect registration):
  ```go
  mux.Handle("/debug/vars", met.Handler())
  mux.HandleFunc("/debug/pprof/", pprof.Index)
  mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
  mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
  mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
  mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
  ```
- Serve with `adminDone := make(chan struct{})`; the goroutine closes it and logs any error that is not `http.ErrServerClosed`/`net.ErrClosed`.
- Print both addresses together where the API line is printed today: first `listening on %s\n`, then `debug listening on %s\n`.
- On `ctx.Done()`: shut the admin server down with the same 5s context, `<-adminDone`, then continue with the existing API shutdown and `<-workerDone`. A post-bind `Serve` error is logged but does not stop job processing.
- Concept comments: two `http.Server`s, one `Shutdown` per lifecycle; the debug surface is a separate trust boundary; pprof is a handler set, not a magic endpoint.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `go test ./cmd/forge -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add cmd/forge/main.go cmd/forge/main_test.go
git commit -m "feat(forge): serve metrics and pprof on an opt-in debug listener"
```

---

### Task 11: Documentation, full verification, tag

**Files:**
- Modify: `README.md`
- Modify: `docs/LEARNING.md`

**Interfaces:**
- Consumes: Tasks 1–10 (all code complete).
- Produces: nothing programmatically; this is the version's definition of done.

- [ ] **Step 1: Update `README.md`**

- Status line: V0–V9 done, tagged `v0`–`v9`; next up V10 — load testing and profiling.
- Ladder row: `| V9 | Observability | slog, expvar, pprof, metrics | ✅ |`.
- New `## How it works (V9)` section after V8: structured events with the handler chosen at the edge; counters as stored `expvar.Int`s, gauges as scrape-time `expvar.Func`s; `-debug-addr` off by default and separate from the job API; the honest limits — metrics are per-process, the debug listener has no auth/TLS, and profiling-driven work is V10.

- [ ] **Step 2: Add the `docs/LEARNING.md` V9 entry**

Established format (Concept / What I built / What surprised me / Idiom worth remembering / Next time), covering: `slog` handlers vs writers and why the mutex retired; `expvar.NewMap` vs `expvar.Publish` and the duplicate-name panic; counter vs gauge (`Func` at render time); pprof as a handler set on its own listener; the implicit-200 problem in a `statusWriter`. Written in the author's voice like the V8 entry; draft it, the learner will edit.

- [ ] **Step 3: Full verification**

Run:
```bash
gofmt -l .
go vet ./...
go test ./... -race
go mod tidy && git diff --exit-code go.mod go.sum
```
Expected: `gofmt` prints nothing, vet prints nothing, every package `ok`, `go.mod`/`go.sum` unchanged (stdlib only).

- [ ] **Step 4: Commit and tag**

```bash
git add README.md docs/LEARNING.md
git commit -m "docs(v9): learning entry and README describe observability"
git tag v9
```

- [ ] **Step 5: Confirm earlier versions still pass**

Run: `go test ./... -race`
Expected: every package `ok`, including all V0–V8 suites.

---

## Execution Notes

- Task order matters: metrics before its consumers, logger before the worker seam, `Running`/`Depth` before the debug listener wires gauges.
- `cmd/forge` is touched by Tasks 6–10; each touch is one or two lines so the tree keeps compiling between tasks.
- If a test needs to wait for a log line written by another goroutine, prefer joining the goroutine (channel receive) over polling the buffer; the only concurrent writer in these tests is `slog` itself, which serializes.
