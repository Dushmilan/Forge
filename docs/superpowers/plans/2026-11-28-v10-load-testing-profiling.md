# V10 — Load Testing + Profiling Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make Forge's performance measurable, then measurably better: five `testing.B` suites with a reproducible `make bench`, CPU/memory profiles as the evidence, and one bounded optimization — the store stops re-reading its own file on every operation.

**Architecture:** Benchmarks live beside the tests they belong to and run only under `-bench`, so `go test ./... -race` is unchanged. The queue suite is an internal test (it measures the real push/pop path); store, API, and worker suites use the existing seams (plain file seeding, `Handler().ServeHTTP` with a draining consumer, a fake `executor.Runner`); `cmd/forge` gets a capstone benchmark wiring POST → queue → pool → store. A new `Makefile` carries `test`/`bench`/`profile`. The optimization is a load-once snapshot owner in `internal/store`: `New` reads the file once, mutations still write through atomically, and new RED tests pin the redefined visibility contract.

**Tech Stack:** Go 1.22.2, standard library only (`testing`, `runtime`, `net/http/httptest`, `encoding/json`, `os`, `path/filepath`, `container/heap` already in place). No new dependencies.

**Spec:** `docs/versions/V10.md`

## Global Constraints

- TDD per AGENTS.md: one failing test before each implementation slice. The Makefile task is the single, openly stated tooling exception; benchmarks are measurements and add no product code.
- No `time.Sleep` as synchronization — channels or bounded polls with a deadline only. The pipeline benchmark waits on a completion channel, never a sleep.
- No real subprocess in any benchmark: the worker and pipeline suites take a fake `executor.Runner` (`runnerFunc` in `internal/worker/worker_test.go` is the pattern).
- No sockets: API and pipeline benchmarks drive `Handler().ServeHTTP` with `httptest.NewRecorder`; TCP is the kernel's cost.
- Every benchmark: `b.ReportAllocs()`, `b.TempDir()`-rooted store, `b.ResetTimer()` after seeding. Seeding N records is ONE file write, never N `Create`/`Save` calls.
- N ∈ {10, 100, 1000} for store, API, and pipeline only. The queue is benchmarked at its real depth ceiling, `Capacity` (64), never above.
- Baselines go in the commit message body of the task that adds the suite; the optimization task quotes its before/after pair the same way; Task 9 copies them into `docs/LEARNING.md`.
- The optimization stays bounded: same package, same on-disk format, stdlib only, no storage-engine swap. V0–V9 behavior tests stay green.
- Store semantics after the change: `New` loads once; external post-construction edits are invisible; the owner's writes replace the file with its view; a corrupt/`null` file keeps failing every operation and is never overwritten; a failed write leaves memory ahead of disk and the next successful write persists it (no rollback).
- Concept comments in the house block-comment style; doc comments explain the Go idea, not syntax.
- Final verification: `gofmt -l .` empty, `go vet ./...` clean, `go test ./... -race` green, `go mod tidy` leaves `go.mod` unchanged.

## Review Focus

The failure modes the spec implies but no single benchmark names on its own. Each line is pinned by the task named.

1. **A benchmark that deadlocks at Capacity.** A POST benchmark with no consumer fills the queue's 64 slots and blocks `Enqueue` forever. Pinned by the drain goroutine in Task 4 and the worker pool plus completion channel in Task 6.
2. **A benchmark that measures the kernel or the harness.** Fork/exec, TCP, JSON-setup cost, or unreset timers would all be "faster" than forge. Pinned by fake runners, `ServeHTTP`, one-file seeding, and `ResetTimer` in Tasks 2–6.
3. **The snapshot hiding corruption or losing durability.** A cache that silently swallows a broken file, or one that breaks restart replay, is worse than slow. Pinned by the existing corrupt/`null`/restart tests staying green in Task 8 and by the sticky load error.
4. **O(N²) seeding.** Seeding N records with N whole-file writes pollutes setup and can dominate N=1000. Pinned by the one-file helpers in Tasks 3 and 5.
5. **A store file that grows without bound during a benchmark.** `BenchmarkCreate` and `BenchmarkPostNew` inherently grow the file — that growth is the measured reality. Pinned by a comment in each body and by `b.TempDir()` cleanup; the number must be read as "at this N, with the file this size".

---

### Task 1: Makefile and profile housekeeping

**Files:**
- Create: `Makefile`
- Modify: `.gitignore`

**Interfaces:**
- Consumes: nothing.
- Produces: `make test` (race + vet + gofmt gate), `make bench` (all suites, `-benchmem`), `make profile` (store, worker, pipeline CPU+memory profiles into `profiles/`).

- [ ] **Step 1: Write the Makefile**

```make
GO      ?= go
PROFILE ?= profiles

.PHONY: test bench profile

# test is the AGENTS.md definition of done, minus the tag.
test:
	$(GO) test ./... -race
	$(GO) vet ./...
	@test -z "$$(gofmt -l .)" || { echo "gofmt needed:"; gofmt -l .; exit 1; }

# bench is the load generator: every suite, allocations included.
# Benchmarks skip under plain `go test`, so this is the only way numbers happen.
bench:
	$(GO) test ./... -run '^$$' -bench . -benchmem

# profile captures evidence for the suites the plan expects to matter.
# pprof decides which function is guilty; the target only says where to look.
profile:
	@mkdir -p $(PROFILE)
	$(GO) test ./internal/store -run '^$$' -bench 'Benchmark(Save|Heartbeat)' -benchtime 2s -cpuprofile $(PROFILE)/store.cpu -memprofile $(PROFILE)/store.mem
	$(GO) test ./internal/worker -run '^$$' -bench BenchmarkHandle -benchtime 2s -cpuprofile $(PROFILE)/worker.cpu -memprofile $(PROFILE)/worker.mem
	$(GO) test ./cmd/forge -run '^$$' -bench BenchmarkPipeline -benchtime 2s -cpuprofile $(PROFILE)/pipeline.cpu -memprofile $(PROFILE)/pipeline.mem
	@echo "next: $(GO) tool pprof -top $(PROFILE)/store.cpu   (then -list <func>)"
```

- [ ] **Step 2: Add the profile directory to `.gitignore`**

Under the existing `# Coverage / profiling artifacts` block:

```
# Captured profiles (make profile)
/profiles/
```

- [ ] **Step 3: Verify the tooling**

Run: `make test`
Expected: race-clean tests, vet clean, no gofmt output.

Run: `make bench`
Expected: every package reports `[no tests to run]` (no benchmarks exist yet) and exits 0. `make profile` is NOT run yet — its benchmark names arrive in later tasks.

- [ ] **Step 4: Commit**

```bash
git add Makefile .gitignore
git commit -m "build(v10): add test/bench/profile targets"
```

---

### Task 2: Queue churn benchmarks

**Files:**
- Create: `internal/queue/bench_internal_test.go`

**Interfaces:**
- Consumes: `queue.New()`, `Queue.Enqueue(ctx, store.Record) error`, unexported `Queue.pop() (store.Record, bool)` — this is why the file lives in package `queue`.
- Produces: `BenchmarkEnqueueDequeue`, `BenchmarkEnqueueDequeueParallel`.

- [ ] **Step 1: Write the benchmarks**

```go
package queue

import (
	"context"
	"strconv"
	"testing"

	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/store"
)

// benchRecord cycles priorities so Less exercises both the priority branch and
// the arrival-order tie-break, the way a real mixed workload does.
func benchRecord(i int) store.Record {
	p := [...]job.Priority{job.PriorityLow, job.PriorityNormal, job.PriorityHigh, job.PriorityCritical}[i%4]
	return store.Record{ID: strconv.Itoa(i), Command: []string{"true"}, Status: job.StatusPending, Priority: p}
}

/*
BenchmarkEnqueueDequeue measures the steady-state churn the pool causes:
one record leaves, one arrives, depth held at Capacity. A depth-1 heap would
measure a different (easier) algorithm than the one the queue actually runs.
*/
func BenchmarkEnqueueDequeue(b *testing.B) {
	q := New()
	ctx := context.Background()
	for i := 0; i < Capacity; i++ {
		if err := q.Enqueue(ctx, benchRecord(i)); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := q.pop(); !ok {
			b.Fatal("queue emptied while holding Capacity+1 records")
		}
		if err := q.Enqueue(ctx, benchRecord(i)); err != nil {
			b.Fatal(err)
		}
	}
}

/*
BenchmarkEnqueueDequeueParallel makes mutex contention the measured thing:
several goroutines claim like the worker pool does. A goroutine that pops and
finds the heap empty skips a turn rather than failing — another goroutine
already took the last record, and the next iteration retries.
*/
func BenchmarkEnqueueDequeueParallel(b *testing.B) {
	q := New()
	ctx := context.Background()
	for i := 0; i < Capacity; i++ {
		if err := q.Enqueue(ctx, benchRecord(i)); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if _, ok := q.pop(); !ok {
				continue // a peer won the last record; total pushes never exceed pops
			}
			if err := q.Enqueue(ctx, benchRecord(i)); err != nil {
				b.Error(err)
				return
			}
			i++
		}
	})
}
```

- [ ] **Step 2: Run the benchmarks**

Run: `go test ./internal/queue -run '^$' -bench . -benchmem`
Expected: both benchmarks report ns/op and allocs/op; the parallel form finishes without hanging (the slot accounting keeps `Enqueue` non-blocking).

- [ ] **Step 3: Commit with the baseline**

```bash
git add internal/queue/bench_internal_test.go
git commit -m "bench(v10): queue push/pop churn at Capacity" -m "<paste the two ns/op and allocs/op lines from Step 2>"
```

---

### Task 3: Store benchmarks

**Files:**
- Create: `internal/store/bench_test.go`

**Interfaces:**
- Consumes: `store.New(dir)`, `Store.Create(Record) (Record, bool, error)`, `Store.Save(Record) error`, `Store.Heartbeat(id string, at time.Time) error`.
- Produces: `BenchmarkCreate`, `BenchmarkSave`, `BenchmarkHeartbeat`, each with sub-benchmarks `n=10`, `n=100`, `n=1000`; helper `seedStore(tb testing.TB, n int, status job.Status) *store.Store`.

- [ ] **Step 1: Write the seeding helper and benchmarks**

```go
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
```

- [ ] **Step 2: Run and read the shape**

Run: `go test ./internal/store -run '^$' -bench . -benchmem`
Expected: three benchmarks × three sizes; ns/op grows with n in every one (the whole-file load+write is the prior). Record the numbers — including the growth shape — in the commit body.

- [ ] **Step 3: Commit with the baseline**

```bash
git add internal/store/bench_test.go
git commit -m "bench(v10): store create/save/heartbeat across N" -m "<paste the nine ns/op / allocs/op lines and one sentence on the scaling shape>"
```

---

### Task 4: API admission benchmarks

**Files:**
- Create: `internal/api/bench_test.go`

**Interfaces:**
- Consumes: `api.New(ctx, q, st, c, res, log, m)`, `Server.Handler()`, `queue.New()`, `queue.Run(ctx, workers, handler)`, `store.New`, `metrics.New()`, `resource.New(nil)`, test stubs `fakeCanceller` and `discardLogger` from `server_test.go`.
- Produces: `BenchmarkPostNew`, `BenchmarkPostReplay`, each with `n=10`, `n=100`, `n=1000`; helper `seedAPI(b *testing.B, n int) *api.Server`.

- [ ] **Step 1: Write the seeding helper and benchmarks**

```go
package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/Dushmilan/Forge/internal/api"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/metrics"
	"github.com/Dushmilan/Forge/internal/queue"
	"github.com/Dushmilan/Forge/internal/resource"
	"github.com/Dushmilan/Forge/internal/store"
)

const replayKey = "replay-key"

/*
seedAPI builds a server over n pre-seeded records and starts a real consumer.
Without the consumer the 65th POST would block on queue backpressure and the
benchmark would measure a deadlock, not admission.
*/
func seedAPI(b *testing.B, n int) *api.Server {
	b.Helper()
	dir := b.TempDir()
	m := make(map[string]store.Record, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("seed-%04d", i)
		rec := store.Record{ID: id, Command: []string{"echo", "hi"}, Status: job.StatusPending}
		if i == 0 {
			rec.IdempotencyKey = replayKey
		}
		m[id] = rec
	}
	body, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		b.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "jobs.json"), body, 0o644); err != nil {
		b.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	q := queue.New()
	done := make(chan struct{})
	// A no-op handler is a consumer, not a worker: admission is the measured
	// path, so the queue must be draining but must not add job execution cost.
	go func() {
		q.Run(ctx, 1, func(context.Context, store.Record) {})
		close(done)
	}()
	b.Cleanup(func() {
		cancel()
		<-done
	})

	st := store.New(dir)
	return api.New(ctx, q, st, &fakeCanceller{}, resource.New(nil), discardLogger(), metrics.New())
}

var benchSizes = []int{10, 100, 1000}

func BenchmarkPostNew(b *testing.B) {
	body := []byte(`{"command":["echo","hi"]}`)
	for _, n := range benchSizes {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			srv := seedAPI(b, n)
			h := srv.Handler()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				// A fresh key every time: the measured path is admission,
				// and the store file grows exactly as it does in production.
				req := httptest.NewRequest(http.MethodPost, "/jobs", bytes.NewReader(body))
				req.Header.Set("Idempotency-Key", fmt.Sprintf("new-%d", i))
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code != http.StatusAccepted {
					b.Fatalf("POST = %d, want 202 (%s)", rec.Code, rec.Body)
				}
			}
		})
	}
}

func BenchmarkPostReplay(b *testing.B) {
	body := []byte(`{"command":["echo","hi"]}`)
	for _, n := range benchSizes {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			srv := seedAPI(b, n)
			h := srv.Handler()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				req := httptest.NewRequest(http.MethodPost, "/jobs", bytes.NewReader(body))
				req.Header.Set("Idempotency-Key", replayKey)
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					b.Fatalf("replay POST = %d, want 200 (%s)", rec.Code, rec.Body)
				}
			}
		})
	}
}
```

- [ ] **Step 2: Run and check both paths**

Run: `go test ./internal/api -run '^$' -bench . -benchmem`
Expected: all six sub-benchmarks finish (no hang at 64); new-key is 202, replay is 200 (a wrong intent would 409 and fail the benchmark).

- [ ] **Step 3: Commit with the baseline**

```bash
git add internal/api/bench_test.go
git commit -m "bench(v10): POST admission, new key and replay, across N" -m "<paste the six ns/op / allocs/op lines>"
```

---

### Task 5: Worker lifecycle benchmark

**Files:**
- Create: `internal/worker/bench_test.go`

**Interfaces:**
- Consumes: `worker.New(st, exec, cfg, acq, log, m)`, `Worker.Handle(ctx, rec)`, `runnerFunc`, `noAcquire`, `discardLogger` from `worker_test.go`.
- Produces: `BenchmarkHandle`; helper `seedRecords(tb testing.TB, n int) *store.Store`.

- [ ] **Step 1: Write the seeding helper and benchmark**

```go
package worker_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Dushmilan/Forge/internal/executor"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/metrics"
	"github.com/Dushmilan/Forge/internal/store"
	"github.com/Dushmilan/Forge/internal/worker"
)

// seedRecords writes n pending records in one file write, so setup never
// competes with the lifecycle the benchmark measures.
func seedRecords(tb testing.TB, n int) *store.Store {
	tb.Helper()
	dir := tb.TempDir()
	m := make(map[string]store.Record, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("bench-%06d", i)
		m[id] = store.Record{ID: id, Command: []string{"true"}, Status: job.StatusPending}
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

/*
BenchmarkHandle measures the whole lifecycle short of the process: claim, save
running, run the fake, save the terminal record. Heartbeat is disabled because
a ticker goroutine per iteration would measure scheduling noise; V5 already
proves the tick.
*/
func BenchmarkHandle(b *testing.B) {
	st := seedRecords(b, b.N)
	w := worker.New(st,
		runnerFunc(func(context.Context, job.Job) (executor.Result, error) {
			return executor.Result{}, nil
		}),
		worker.Config{MaxAttempts: 1, Timeout: time.Minute},
		noAcquire{}, discardLogger(), metrics.New())
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := fmt.Sprintf("bench-%06d", i)
		w.Handle(context.Background(), store.Record{ID: id, Command: []string{"true"}, Status: job.StatusPending})
	}
	b.StopTimer()
	rec, err := st.Get(fmt.Sprintf("bench-%06d", b.N-1))
	if err != nil {
		b.Fatal(err)
	}
	if rec.Status != job.StatusSucceeded {
		b.Fatalf("last job ended %s, want succeeded", rec.Status)
	}
}
```

- [ ] **Step 2: Run it**

Run: `go test ./internal/worker -run '^$' -bench BenchmarkHandle -benchmem`
Expected: ns/op per full lifecycle; final status assertion passes; no subprocess is started.

- [ ] **Step 3: Commit with the baseline**

```bash
git add internal/worker/bench_test.go
git commit -m "bench(v10): worker lifecycle with a fake runner" -m "<paste the ns/op and allocs/op line>"
```

---

### Task 6: Pipeline capstone benchmark

**Files:**
- Create: `cmd/forge/bench_test.go`

**Interfaces:**
- Consumes: `store.New`, `queue.New`, `queue.Run(ctx, workers, handler)`, `worker.New(st, exec, cfg, acq, log, m)`, `api.New(ctx, q, st, c, res, log, m).Handler()`, `metrics.New()`, `resource.New(nil)`.
- Produces: `BenchmarkPipeline` with sub-benchmarks `jobs=10`, `jobs=100`, `jobs=1000`, and a `jobs/sec` metric.

- [ ] **Step 1: Write the benchmark**

```go
package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Dushmilan/Forge/internal/api"
	"github.com/Dushmilan/Forge/internal/executor"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/metrics"
	"github.com/Dushmilan/Forge/internal/queue"
	"github.com/Dushmilan/Forge/internal/resource"
	"github.com/Dushmilan/Forge/internal/store"
	"github.com/Dushmilan/Forge/internal/worker"
)

// fakeRunner satisfies executor.Runner without starting a process: the
// pipeline benchmark measures forge, and a real fork/exec would measure the
// kernel. The worker test package has the same seam; package main gets its
// own so the benchmark stands alone.
type fakeRunner func(context.Context, job.Job) (executor.Result, error)

func (f fakeRunner) Run(ctx context.Context, j job.Job) (executor.Result, error) { return f(ctx, j) }

/*
BenchmarkPipeline is V9's wiring under load: POST → queue → worker pool →
store, with the real API handler, the real pool, and a fake process. Each
iteration submits a batch of n jobs and waits on a completion channel until
every Handle has returned — channels, not sleeps, keep the drain honest.
*/
func BenchmarkPipeline(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("jobs=%d", n), func(b *testing.B) {
			ctx, cancel := context.WithCancel(context.Background())
			log := slog.New(slog.NewTextHandler(io.Discard, nil))
			st := store.New(b.TempDir())
			q := queue.New()
			met := metrics.New()
			pool := resource.New(nil)
			w := worker.New(st,
				fakeRunner(func(context.Context, job.Job) (executor.Result, error) {
					return executor.Result{}, nil
				}),
				worker.Config{MaxAttempts: 1, Timeout: time.Minute},
				pool, log, met)

			// Buffered for one batch: a worker never blocks delivering a
			// completion while the benchmark submits the next batch.
			completions := make(chan struct{}, n)
			done := make(chan struct{})
			h := api.New(ctx, q, st, w, pool, log, met).Handler()
			go func() {
				q.Run(ctx, 4, func(c context.Context, rec store.Record) {
					w.Handle(c, rec)
					completions <- struct{}{}
				})
				close(done)
			}()
			b.Cleanup(func() {
				cancel()
				<-done
			})

			body := []byte(`{"command":["true"]}`)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for j := 0; j < n; j++ {
					req := httptest.NewRequest(http.MethodPost, "/jobs", bytes.NewReader(body))
					req.Header.Set("Idempotency-Key", fmt.Sprintf("%d-%d", i, j))
					rec := httptest.NewRecorder()
					h.ServeHTTP(rec, req)
					if rec.Code != http.StatusAccepted {
						b.Fatalf("POST = %d, want 202 (%s)", rec.Code, rec.Body)
					}
				}
				for j := 0; j < n; j++ {
					<-completions // one signal per finished Handle, final save included
				}
			}
			b.StopTimer()

			all, err := st.List()
			if err != nil {
				b.Fatal(err)
			}
			if len(all) != n*b.N {
				b.Fatalf("stored %d records, want %d", len(all), n*b.N)
			}
			for _, rec := range all {
				if rec.Status != job.StatusSucceeded {
					b.Fatalf("job %s ended %s, want succeeded", rec.ID, rec.Status)
				}
			}
			b.ReportMetric(float64(n*b.N)/b.Elapsed().Seconds(), "jobs/sec")
		})
	}
}
```

- [ ] **Step 2: Run it**

Run: `go test ./cmd/forge -run '^$' -bench BenchmarkPipeline -benchmem`
Expected: three sub-benchmarks, each with ns/op, allocs/op, and jobs/sec; every job succeeded; the `cleanup` join returns (no goroutine leak under `-race`).

- [ ] **Step 3: Commit with the baseline**

```bash
git add cmd/forge/bench_test.go
git commit -m "bench(v10): pipeline capstone, jobs/sec across N" -m "<paste the three sets of numbers>"
```

---

### Task 7: Profiling pass and live capture

**Files:**
- Create: `scripts/profile-live.sh`
- Modify: `Makefile` only if the profile target's benchmark patterns need adjusting to reality

**Interfaces:**
- Consumes: `make profile`, `forge serve -debug-addr`, the pprof handlers V9 wired.
- Produces: findings (top functions, allocation sites, escape reports), recorded in the commit body for Task 9 to copy; a scripted live capture.

- [ ] **Step 1: Capture and read the profiles**

Run: `make profile`
Then, in order:

```bash
go tool pprof -top profiles/store.cpu
go tool pprof -list Create profiles/store.cpu
go tool pprof -top profiles/worker.cpu
go tool pprof -top profiles/pipeline.cpu
go tool pprof -sample_index=alloc_space -top profiles/store.mem
```

Expected: the store's CPU profile attributes the bulk to `os.ReadFile`, `json.Unmarshal`, `json.MarshalIndent`, and the write/rename path — with `keyIndex` a small fraction. If pprof convicts something else, say so plainly in the findings and let the profile pick the target (the spec's policy). Do not change product code in this task.

- [ ] **Step 2: Escape analysis on the convicted package**

Run: `go build -gcflags='-m' ./internal/store 2>&1 | grep -E 'escapes|moved to heap'`
Expected: a list of allocation decisions. Note which are forge's (records copied into maps, JSON buffers) and which the language forces (interface conversions, `fmt`). Record both; only the first is a candidate.

- [ ] **Step 3: Write the scripted live capture**

Fixed loopback ports keep the script able to find the API it just started;
both must be free. A bounded submission loop supplies load for the whole
capture window.

```bash
#!/usr/bin/env bash
# Reproducible live profile: fixed loopback ports, background load, a 30s CPU
# profile, then shutdown. A manual teaching step — not part of `make test`.
set -euo pipefail

API_ADDR=127.0.0.1:8080
DEBUG_ADDR=127.0.0.1:6060

data=$(mktemp -d)
bin=$(mktemp -u)
serve_pid=""
load_pid=""
cleanup() {
    [ -n "$load_pid" ] && kill "$load_pid" 2>/dev/null || true
    [ -n "$serve_pid" ] && kill "$serve_pid" 2>/dev/null || true
    rm -rf "$data" "$bin"
}
trap cleanup EXIT

go build -o "$bin" ./cmd/forge
"$bin" serve -addr "$API_ADDR" -data "$data" -workers 4 \
    -debug-addr "$DEBUG_ADDR" >/dev/null &
serve_pid=$!

# Readiness without a sleep: retry until the debug listener answers.
curl -sf --retry 10 --retry-delay 1 --retry-connrefused \
    "http://$DEBUG_ADDR/debug/vars" >/dev/null

# Bounded background load for the duration of the capture. The pause is load
# shaping, not synchronization: without it curl saturates the loopback.
(
    for _ in $(seq 1 5000); do
        curl -sf -X POST "http://$API_ADDR/jobs" \
            -d '{"command":["true"]}' >/dev/null || true
        sleep 0.01
    done
) &
load_pid=$!

curl -sf "http://$DEBUG_ADDR/debug/vars"
mkdir -p profiles
curl -sf -o profiles/live.cpu \
    "http://$DEBUG_ADDR/debug/pprof/profile?seconds=30"
echo "profile written: go tool pprof -top profiles/live.cpu"
```

Expected: gauges JSON on stdout, `profiles/live.cpu` written, and the script
exits 0 with both processes killed by the trap.

- [ ] **Step 4: Commit the evidence and the script**

```bash
git add scripts/profile-live.sh
chmod +x scripts/profile-live.sh
git commit -m "docs(v10): profile evidence and scripted live capture" -m "<paste pprof top lines, the escape analysis summary, and one sentence on what the profile convicts>"
```

---

### Task 8: Load-once snapshot owner (the optimization)

**Files:**
- Modify: `internal/store/store.go`
- Test: `internal/store/store_test.go` (new tests only; existing tests untouched)

**Interfaces:**
- Consumes: everything the store already exposes; no signature changes.
- Produces: `Store` gains `records map[string]Record` and `loadErr error`; `New` loads eagerly; all operations serve from memory and write through.

- [ ] **Step 1: Write the failing visibility tests**

```go
/*
TestStoreIsSnapshotOwnerAfterConstruction pins V10's redefined contract: an
instance reads jobs.json once, at New, and is authoritative from then on. An
external writer that edits the file afterwards is invisible — Forge is a
single-owner process until V11.
*/
func TestStoreIsSnapshotOwnerAfterConstruction(t *testing.T) {
	dir := t.TempDir()
	s := store.New(dir) // no file yet: the snapshot is an empty store

	ext := `{"ext": {"id": "ext", "command": ["true"], "status": "pending"}}`
	if err := os.WriteFile(filepath.Join(dir, "jobs.json"), []byte(ext), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := s.Get("ext"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Get after external edit = %v, want ErrNotFound (snapshot owner)", err)
	}
	if got, err := s.List(); err != nil || len(got) != 0 {
		t.Errorf("List after external edit = %v, %v; want an empty snapshot", got, err)
	}
}

/*
TestSnapshotOwnerWritesOverExternalEdits pins the write half: a mutation
persists the owner's whole view, so an external record does not survive it.
*/
func TestSnapshotOwnerWritesOverExternalEdits(t *testing.T) {
	dir := t.TempDir()
	s := store.New(dir)

	ext := `{"ext": {"id": "ext", "command": ["true"], "status": "pending"}}`
	if err := os.WriteFile(filepath.Join(dir, "jobs.json"), []byte(ext), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(store.Record{ID: "mine", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatal(err)
	}

	body, err := os.ReadFile(filepath.Join(dir, "jobs.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), `"ext"`) {
		t.Error(`external record "ext" survived an owner write; memory is supposed to be authoritative`)
	}
	if !strings.Contains(string(body), `"mine"`) {
		t.Error(`owner record "mine" missing from the file`)
	}
}
```

- [ ] **Step 2: Run them to verify they are RED**

Run: `go test ./internal/store -run 'TestStoreIsSnapshotOwnerAfterConstruction|TestSnapshotOwnerWritesOverExternalEdits'`
Expected: both FAIL — today's store re-reads the file, so `Get("ext")` finds it and `Save` preserves it.

- [ ] **Step 3: Implement the snapshot owner**

In `internal/store/store.go`:

1. Replace the `Store` fields with:

```go
type Store struct {
	mu      sync.Mutex
	dir     string
	// records is the owner's authoritative view, loaded once by New.
	records map[string]Record
	// loadErr is sticky: a file that could not be read at construction must
	// fail every operation rather than be overwritten by a later write.
	loadErr error
}
```

2. `New` loads eagerly, still without returning an error:

```go
func New(dir string) *Store {
	s := &Store{dir: dir}
	m, err := s.load()
	if err != nil {
		s.loadErr = err
		return s
	}
	s.records = m
	return s
}
```

3. `Save`, `Create`, `Heartbeat`, `List`, and `Get` drop their `m, err := s.load()` and instead, after `s.mu.Lock()`, check the sticky error and use `s.records`:

```go
if s.loadErr != nil {
	return /* method's zero values */, s.loadErr
}
```

Method by method: `Save`/`Heartbeat` return the error; `Create` returns
`Record{}, false, s.loadErr`; `List` returns `nil, s.loadErr`; `Get` returns
`Record{}, s.loadErr`.

`insertLocked(m, r)` keeps its shape; callers pass `s.records`, and `writeLocked` marshals `s.records`. `Create` still derives the key index from the in-memory map on each keyed admission (a later candidate, not this version's target). The state machine, field-ownership, and "keyed records only through Create" rules are unchanged.

4. Update doc comments: the package-level comment states the owner contract; `New` says it loads once and can still never fail (an unreadable file is remembered); `Save` keeps the mutex rationale but says the read-modify-write now runs against memory, with the file as durability; `writeLocked` still describes tmp+rename.

No rollback on a failed write: memory keeps the attempted change and the next successful write persists it. Say so in `insertLocked`'s comment in one sentence.

- [ ] **Step 4: Verify the store package is GREEN**

Run: `go test ./internal/store -race`
Expected: the two new tests pass, and every V1–V9 store test still passes — corrupt and `null` files still fail every operation (sticky error), restart replay still finds its key (the second `New` reads after the first's write), and concurrent saves/creates stay race-clean.

If any existing test fails, stop: it means an instance was relying on post-construction external visibility, and the spec says that is not part of this version. Report it rather than reshaping the test.

- [ ] **Step 5: Verify the whole tree**

Run: `go test ./... -race && go vet ./... && test -z "$(gofmt -l .)"`
Expected: clean. In particular `internal/api`'s store-failure test must still see a 500 — a data path that cannot be read produces a sticky load error, not a silent empty store.

- [ ] **Step 6: Re-benchmark and compare**

Run: `go test ./internal/store -run '^$' -bench . -benchmem`
Expected: `BenchmarkSave` and `BenchmarkHeartbeat` lose the whole-file `ReadFile` + `Unmarshal` half of each operation; `Get`/`List`-shaped costs drop to map lookups (not benchmarked directly, visible in the pipeline). `BenchmarkCreate` still pays the key-index scan and the whole-file marshal — the remaining cost, not a regression. Paste the before (Task 3's commit message) and after numbers side by side.

- [ ] **Step 7: Commit with the delta**

```bash
git add internal/store/store.go internal/store/store_test.go
git commit -m "perf(v10): store loads jobs.json once and writes through" -m "<paste before/after ns/op and allocs/op for Save, Heartbeat, Create>"
```

---

### Task 9: Learning entry, README, definition of done

**Files:**
- Modify: `docs/LEARNING.md`
- Modify: `README.md`

**Interfaces:**
- Consumes: the numbers and findings recorded in Tasks 2–8.
- Produces: the V10 documentation trail and the `v10` tag.

- [ ] **Step 1: Append the V10 entry to `docs/LEARNING.md`**

Follow the template exactly, filling in the real numbers:

```markdown
## V10 — Load testing + profiling

- **Concept:** `testing.B` is a test whose assertion is a number: the harness
  ramps `b.N` until the measurement is stable, so the benchmark body must do
  one unit of work per iteration and nothing else. `b.ReportAllocs` and
  `-benchmem` make allocations a first-class metric; `b.RunParallel` measures
  contention rather than throughput; `-cpuprofile`/`-memprofile` plus
  `go tool pprof` turn a number into a function and a line; `-gcflags=-m` is
  the compiler explaining its own escape decisions.
- **What I built:** five benchmark suites (queue churn, store create/save/
  heartbeat, API admission and replay, worker lifecycle, and the pipeline
  capstone as jobs/sec), a `Makefile` with `test`/`bench`/`profile`, a
  scripted live capture, and one optimization: the store loads `jobs.json`
  once and becomes its authoritative in-memory owner, still writing through
  atomically. Copy the before/after `ns/op` and `allocs/op` pairs verbatim
  from the commit message of the task that added the store suites and the
  task that made the store a snapshot owner; name the benchmark and the size.
- **What surprised me:** copy the function and line the CPU profile convicted
  from the profiling task's commit body, and contrast it with what the escape
  analysis reported — one sentence each, no speculation beyond the output.
- **Idiom worth remembering:** the one benchmark-specific technique that made
  the numbers trustworthy — `b.ResetTimer` after one-file seeding, refusing
  sockets and subprocesses, or the draining consumer that keeps the queue
  from deadlocking at Capacity. Name the one this implementation actually
  relied on most.
- **Next time:** state what the profile left in place deliberately: `Create`
  still scans the key index per admission, the JSON file is still the whole
  database, and the snapshot owner is single-process by construction. V11
  changes the ownership question, not the benchmark.
```

- [ ] **Step 2: Update the README**

- Status line: `V0–V10 are done, tagged v0–v10. Next up is V11 — horizontal scaling.`
- Ladder table: V10 row `✅`.
- Add `## How it works (V10)`: `make bench` as the load generator, `make profile` and the live script, one paragraph on the snapshot owner and what it deliberately does not observe, and the before/after headline number.
- Layout section: add `Makefile`, `scripts/`, and `profiles/` (gitignored).

- [ ] **Step 3: Run the full definition of done**

```bash
gofmt -l .          # empty
go vet ./...        # clean
go test ./... -race # all packages pass
go mod tidy && git diff --exit-code go.mod go.sum
make bench          # reproduces every baseline
```

Expected: everything clean; no benchmark runs under `go test`.

- [ ] **Step 4: Commit and tag**

```bash
git add docs/LEARNING.md README.md
git commit -m "docs(v10): learning entry, README, definition of done"
git tag v10
```
