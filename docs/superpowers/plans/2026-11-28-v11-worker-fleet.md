# V11 — Worker Fleet over HTTP Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Move job execution to N remote worker processes while the owning server remains the single writer of truth — leases, fencing tokens, TTL expiry, a persisted retry budget — with byte-for-byte V10 behavior when the fleet is off.

**Architecture:** Three JSON endpoints on a separate `-fleet-addr` listener (`/claim` long-poll, `/heartbeat`, `/complete`) sit on new lease methods of the V10 snapshot store; `Queue.Next` is the shared parking seam that enforces `ReadyAt` for both the local pool and remote claims; a fleet-gated ticker sweeps stale leases through `store.Expire`; a new `forge worker` subcommand runs one attempt per claim through the V8 sandbox and reports the outcome.

**Tech Stack:** Go stdlib only — `net/http`, `encoding/json`, `sync`, `context`, `time`, `container/heap`; `testing` + `net/http/httptest`. No new dependencies.

**Spec:** `docs/versions/V11.md`

## Global Constraints

- Stdlib only; no new module dependencies (`go mod tidy` leaves `go.mod` unchanged).
- TDD: every implementation step follows a test you watched fail. Docs and benchmarks are the only non-behavior work.
- Errors wrapped with `%w`; sentinels compared with `errors.Is`/`errors.As`; no `panic` outside `main`/`init`.
- `context.Context` is the first parameter of blocking functions; channels are closed by the sender; always run `go test ./... -race`.
- `-fleet-addr` empty ⇒ byte-for-byte V10: no fleet listener, no sweeper ticker, `Recover` treats running records as orphans.
- `-lease-ttl` default 10s, validated `> 0`, documented as ≥ 3× any worker's heartbeat.
- Capacity stays 64; `POST /jobs`, `GET /jobs/{id}`, `DELETE /jobs/{id}`, and the 202/200/409/503 contract are unchanged.
- Lease fields are `lease_token,omitempty`, `lease_owner,omitempty`, `ready_at,omitempty`; pre-V11 files load byte-identically and `insertLocked` protects all three.
- The server is the only writer of `jobs.json`; the fleet port has no TLS and no auth (trusted network, documented).
- `gofmt` clean, `go vet` clean; doc comments start with the declaration name and name the Go concept.
- A remote attempt that times out consumes a retry from the persisted budget; only delete marks a job cancelled.

## Review Focus

The five failure modes the spec implies that no single task names on its own. Each is pinned by the test named.

1. **A zombie worker after expiry.** A late `/complete` or `/heartbeat` from the old lease must never change state — 409 and an untouched record. Pinned: Task 4 `TestFenceInvariantNoLeaseOnPending` and Task 10 `TestE2EKillTheWorker`.
2. **A claim that loses its record between pop and claim.** A record cancelled between `Next` and `Claim` must not be re-pushed (a poison loop) and its acquired resources must be released. Pinned: Task 6 `TestClaimDoesNotRepushCancelledRecord`.
3. **A resource leak on any claim-abort or finish path.** Acquire failure, Claim rejection, completion, expiry, and release must leave the pool's capacity exactly restored, once. Pinned: Task 6 `TestClaimReleasesOnAbort` and `TestCompleteReleasesExactlyOnce`.
4. **The local pool bypassing `ReadyAt`.** A retried job must not hot-loop in the in-process pool: `Run` must never dispatch a future-`ReadyAt` record. Pinned: Task 4 `TestRunParksOnFutureReadyAt`.
5. **Server restart.** With the fleet on, a running record is not an orphan, and a persisted lease still fences after restart. Pinned: Task 5 `TestRecoverLeavesRunningAloneWithFleet` and Task 1 `TestClaimSurvivesRestart`.

---

### Task 1: Store lease fields and Claim

**Files:**
- Modify: `internal/store/store.go`
- Test: `internal/store/store_test.go`

**Interfaces:**
- Produces: `Record{LeaseToken int64; LeaseOwner string; ReadyAt *time.Time}` (JSON `lease_token,omitempty`, `lease_owner,omitempty`, `ready_at,omitempty`); `ErrLeaseLost`; `func (s *Store) Claim(id, owner string, now time.Time) (Record, error)` — pending only, else `fmt.Errorf`-wrapped `job.ErrInvalidTransition`; increments `Attempts`, sets running, `LastHeartbeat=&now`, `LeaseToken++`, `LeaseOwner=owner`, `ReadyAt=nil`; returns a clone.
- `cloneRecord` clones `ReadyAt` (new pointer); `insertLocked`'s protected list gains `LeaseToken`, `LeaseOwner`, `ReadyAt`.
- Package comment: the server is the single writer; leases enforce it; a multi-writer store is still out of scope.

- [ ] **Step 1: Write the failing tests**

```go
func TestClaimTakesPendingRecord(t *testing.T) {
	st := store.New(t.TempDir())
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	if _, _, err := st.Create(store.Record{ID: "j1", Command: []string{"true"}}); err != nil {
		t.Fatal(err)
	}
	got, err := st.Claim("j1", "w-1", now)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != job.StatusRunning || got.Attempts != 1 || got.LeaseToken != 1 || got.LeaseOwner != "w-1" {
		t.Fatalf("claim = %+v", got)
	}
	if got.LastHeartbeat == nil || !got.LastHeartbeat.Equal(now) {
		t.Fatalf("heartbeat = %v, want %v", got.LastHeartbeat, now)
	}
	got.Command[0] = "evil" // a slice is a header; the returned record must not alias the store
	if again, _ := st.Get("j1"); again.Command[0] != "true" {
		t.Fatal("claim result aliases the store")
	}
}

func TestClaimRejectsNonPendingRecord(t *testing.T) {
	// claim once; a second Claim errors and leaves token/owner unchanged
}

func TestClaimSurvivesRestart(t *testing.T) {
	// claim on st1; st2 := store.New(same dir); Get shows running, token 1, owner "w-1"
}

func TestSavePreservesLeaseFields(t *testing.T) {
	// claim; Save(a copy with LeaseToken 99, LeaseOwner "evil", LastHeartbeat zero)
	// Get keeps token 1, owner "w-1", and the claimed heartbeat
}
```

- [ ] **Step 2: Run to verify they fail**

Run: `go test ./internal/store -run 'TestClaim|TestSavePreservesLeaseFields'`
Expected: FAIL — `unknown field LeaseToken` / `st.Claim undefined`.

- [ ] **Step 3: Implement**

Add the three fields to `Record`; `ErrLeaseLost = errors.New("lease token rejected")`; `Claim` under one lock: lookup, pending check, mutate a local copy, store, `writeLocked`, return `cloneRecord`. Extend `cloneRecord` and the protected-field switch in `insertLocked` to all three. Rewrite the package comment's single-writer paragraph.

- [ ] **Step 4: Run to verify they pass**

Run: `go test ./internal/store -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/store/store.go internal/store/store_test.go
git commit -m "feat(v11): store claims pending records with a fencing token"
```

---

### Task 2: Touch and Finish

**Files:**
- Modify: `internal/store/store.go`
- Test: `internal/store/store_test.go`

**Interfaces:**
- Produces: `type Outcome struct { Result executor.Result; Err string; Succeeded bool; RetryAt *time.Time }`; `func (s *Store) Touch(id string, token int64, now time.Time) error`; `func (s *Store) Finish(id, token int64, now time.Time, o Outcome) (Record, error)`.
- `Touch`: running + token match required; sets `LastHeartbeat=&now`.
- `Finish`: running + token match; `Succeeded` → succeeded; failure with `RetryAt` → pending + `ReadyAt=RetryAt`; failure without → failed; clears `LeaseOwner`, never bumps `LeaseToken`, persists `Result`/`Err`, sets `LastHeartbeat=&now`.

- [ ] **Step 1: Write the failing tests**

```go
func TestTouchRejectsStaleToken(t *testing.T) {
	// claim with token 1; Touch("id", 2, now) → errors.Is(err, store.ErrLeaseLost)
}

func TestTouchRejectsNonRunningRecord(t *testing.T) {
	// pending record; Touch → errors.Is(err, store.ErrNotRunning)
	// claimed record; Touch(now+1s) refreshes LastHeartbeat
}

func TestFinishSuccessCompletesLease(t *testing.T) {
	// claim; Finish(id, 1, now, Outcome{Succeeded: true, Result: executor.Result{ExitCode: 0, Stdout: "ok"}})
	// → status succeeded, Result.Stdout "ok", LeaseOwner "", LeaseToken still 1
}

func TestFinishFailureSchedulesRetry(t *testing.T) {
	// claim; retryAt := now.Add(100*time.Millisecond)
	// Finish(id, 1, now, Outcome{Err: "exit 1", RetryAt: &retryAt})
	// → pending, ReadyAt equals retryAt, LeaseOwner "", Attempts unchanged
}

func TestFinishFailureWithoutRetryFails(t *testing.T) {
	// Outcome{Err: "exit 1"} → failed, Err "exit 1"
}

func TestFinishRejectsStaleOrNonRunning(t *testing.T) {
	// stale token → ErrLeaseLost; pending record → ErrNotRunning
}

func TestClaimAfterRetryBumpsToken(t *testing.T) {
	// claim(token 1) → Finish retry → Claim again → token 2
}
```

- [ ] **Step 2: Run to verify they fail**

Run: `go test ./internal/store -run 'TestTouch|TestFinish|TestClaimAfterRetry'`
Expected: FAIL — `Outcome undefined` / `st.Touch undefined`.

- [ ] **Step 3: Implement**

Both methods share one shape: lock → lookup (`ErrNotFound`) → status check (`ErrNotRunning`) → token check (`ErrLeaseLost`) → mutate local copy → store → `writeLocked` → return clone. `Finish` chooses the target status from `Outcome`.

- [ ] **Step 4: Run to verify they pass**

Run: `go test ./internal/store -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/store/store.go internal/store/store_test.go
git commit -m "feat(v11): heartbeat and finish are token-checked"
```

---

### Task 3: Expire, CancelLease, fence invariant

**Files:**
- Modify: `internal/store/store.go`
- Test: `internal/store/store_test.go`

**Interfaces:**
- Produces: `func (s *Store) Expire(id string, retryAt *time.Time) (Record, error)` — running only, else `ErrNotRunning`; `LeaseToken++`, `LeaseOwner=""`, `retryAt != nil` → pending + `ReadyAt=retryAt`, else failed.
- Produces: `func (s *Store) CancelLease(id string) (Record, error)` — pending or running → cancelled, `LeaseToken++`, `LeaseOwner=""`; terminal → `ErrNotRunning`.

- [ ] **Step 1: Write the failing tests**

```go
func TestExpireRequeuesWithFreshToken(t *testing.T) {
	// claim (token 1, attempt 1); retryAt := now.Add(time.Second)
	// Expire("j1", &retryAt) → pending, ReadyAt set, LeaseOwner "", LeaseToken 2, Attempts 1
}

func TestExpireExhaustedFails(t *testing.T) {
	// claim; Expire("j1", nil) → failed, LeaseOwner ""
}

func TestExpireRejectsNonRunning(t *testing.T) {
	// pending → errors.Is(err, store.ErrNotRunning)
}

func TestCancelLeaseFromPendingAndRunning(t *testing.T) {
	// pending → cancelled, token 0→1; claimed → cancelled, owner "", token 1→2
}

func TestFenceInvariantNoLeaseOnPending(t *testing.T) {
	// table of paths: claim→expire, claim→finish-retry, claim→cancel(then CancelLease on pending)
	// for every record List() returns: Status != running ⇒ LeaseOwner == ""
}

func TestExpireClonesReadyAt(t *testing.T) {
	// after Expire, *got.ReadyAt = later; re-Get unchanged (a pointer is shared by assignment)
}
```

- [ ] **Step 2: Run to verify they fail**

Run: `go test ./internal/store -run 'TestExpire|TestCancelLease|TestFence'`
Expected: FAIL — `st.Expire undefined`.

- [ ] **Step 3: Implement**

`Expire` and `CancelLease` as specced, sharing the guarded-update shape. `CancelLease` is the only path that moves pending→cancelled, which is what lets the composite canceller beat a remote claim.

- [ ] **Step 4: Run to verify they pass**

Run: `go test ./internal/store -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/store/store.go internal/store/store_test.go
git commit -m "feat(v11): expiry and cancel bump the fence and clear the owner"
```

---

### Task 4: Queue.Next — one parking seam for local and remote

**Files:**
- Modify: `internal/queue/queue.go`, `internal/queue/heap.go` (only if a helper is needed)
- Test: `internal/queue/queue_internal_test.go` (package `queue`)

**Interfaces:**
- Produces: `func (q *Queue) Next(ctx context.Context) (store.Record, bool)` — takes the best record whose `ReadyAt` is nil or not after `now`; if only future records remain, parks on `ctx.Done()`, `notify`, or a timer to the earliest `ReadyAt`; returns `false` on ctx done. `work` calls `Next` instead of `pop`, keeping its post-take ctx re-check.

- [ ] **Step 1: Write the failing tests**

```go
func TestNextReturnsReadyRecord(t *testing.T) {
	// Enqueue one record without ReadyAt → Next(ctx) returns it once, then false with a cancelled ctx
}

func TestNextPicksReadyBehindFuture(t *testing.T) {
	// future record (ReadyAt now+time.Hour) enqueued first, ready record second
	// Next returns the ready one; the future one stays in the heap
}

func TestNextParksUntilCtxDone(t *testing.T) {
	// only a future record; ctx cancelled before the call → (zero, false) without dispatching
}

func TestRunParksOnFutureReadyAt(t *testing.T) {
	// only a future record; go q.Run(ctx, 1, handler); cancel ctx; wait for Run to return
	// handler must never have been called (select on a channel, no sleeps)
}

func TestNextAndRunShareAllRecords(t *testing.T) {
	// enqueue 20 ready records; one Run worker and one Next consumer drain concurrently
	// every record id is seen exactly once (counts per consumer sum to 20, no duplicates)
}
```

- [ ] **Step 2: Run to verify they fail**

Run: `go test ./internal/queue -run 'TestNext|TestRunParks'`
Expected: FAIL — `q.Next undefined`.

- [ ] **Step 3: Implement**

Under `mu`, scan the heap for takeable items (fewer than 65 entries — a scan is cheaper than a second index) and pick the best by priority then seq; `heap.Remove` it and return its slot, re-waking peers as `pop` does. Track the earliest future `ReadyAt` in the same pass. Outside the lock: `select` on ctx.Done / notify / `time.NewTimer(earliest.Sub(now))` (no timer when no future item), then loop. `work` keeps its "cancellation wins over delivery" check after `Next` returns true. Document the scan: a heap ordered by priority cannot answer "first ready", and the queue is capped at 64.

- [ ] **Step 4: Run to verify they pass**

Run: `go test ./internal/queue -race`
Expected: PASS, including the V2–V5 queue tests.

- [ ] **Step 5: Commit**

```bash
git add internal/queue/queue.go internal/queue/queue_internal_test.go
git commit -m "feat(v11): queue parks on ReadyAt at one shared seam"
```

---

### Task 5: Sweep stale leases; fleet-aware boot recovery

**Files:**
- Modify: `internal/recovery/recovery.go`
- Test: `internal/recovery/recovery_test.go`

**Interfaces:**
- Produces: `Config{MaxAttempts int; LeaseTTL time.Duration; Backoff time.Duration; Fleet bool}`.
- Produces: `func Sweep(st *store.Store, cfg Config, now time.Time) ([]store.Record, error)` — every running record whose `LastHeartbeat` is nil or older than `LeaseTTL` goes through `st.Expire` with `retryAt = now + backoff(Attempts)` when `Attempts < MaxAttempts`, else nil; returns the expired records (now pending or failed).
- `Recover` leaves running records untouched when `cfg.Fleet` (a remote worker may own them); pending requeue behavior is unchanged.
- Unexported `backoffFor(base time.Duration, attempt int) time.Duration` — saturating doubling; comment says why it duplicates worker's: an in-process wait and a persisted `ReadyAt` are different mechanisms.

- [ ] **Step 1: Write the failing tests**

```go
func TestSweepExpiresStaleLease(t *testing.T) {
	// cfg{MaxAttempts: 3, LeaseTTL: 10 * time.Second, Backoff: 100 * time.Millisecond, Fleet: true}
	// claim at now-11s (Claim sets LastHeartbeat=now; Touch with the old time instead)
	// Sweep(st, cfg, now) returns one record: pending, ReadyAt == now+100ms, LeaseToken 2, LeaseOwner ""
}

func TestSweepFailsExhaustedLease(t *testing.T) {
	// Attempts == MaxAttempts → failed, not pending
}

func TestSweepIgnoresFreshAndPendingRecords(t *testing.T) {
	// heartbeat now-9s stays running; a pending record is untouched
}

func TestRecoverLeavesRunningAloneWithFleet(t *testing.T) {
	// cfg{Fleet: true}: a running record stays running; existing non-fleet test still requeues
}
```

- [ ] **Step 2: Run to verify they fail**

Run: `go test ./internal/recovery -run 'TestSweep|TestRecoverLeaves'`
Expected: FAIL — `Sweep undefined` / `cfg.Fleet undefined`.

- [ ] **Step 3: Implement**

`Sweep`: `List`, filter running + stale, compute `retryAt`, `Expire`, collect. `Recover`: skip running records when `cfg.Fleet`, keep the existing branch otherwise.

- [ ] **Step 4: Run to verify they pass**

Run: `go test ./internal/recovery -race`
Expected: PASS, including V5's recovery tests.

- [ ] **Step 5: Commit**

```bash
git add internal/recovery/recovery.go internal/recovery/recovery_test.go
git commit -m "feat(v11): sweeper expires stale leases; boot leaves remote leases alone"
```

---

### Task 6: Fleet server — claim, heartbeat, complete

**Files:**
- Create: `internal/fleet/server.go`
- Test: `internal/fleet/server_test.go` (package `fleet_test`)

**Interfaces:**
- Produces: `type Config struct { MaxAttempts int; Backoff, LeaseTTL time.Duration }`; `func New(q *queue.Queue, st *store.Store, pool *resource.Pool, cfg Config, log *slog.Logger, m *metrics.Metrics) *Server`; `func (s *Server) Handler() http.Handler`; `func (s *Server) Release(id string)` — delete-then-call under the server mutex, idempotent.
- Routes: `POST /claim?wait=5ms` (`wait` is a `time.ParseDuration` string, default `1s`, capped by the request context; header `X-Worker-Id` required), `POST /heartbeat` body `{id, token}`, `POST /complete` body `{id, token, exit_code, stdout, stderr, error}`. A granted claim responds with the store record's own JSON (the client reads `lease_token` from it).
- Claim order: `Next` (204 when none) → `pool.Acquire` → `st.Claim`; on Claim error re-`Get`: still pending → re-push; otherwise drop; always release on abort. Retry completions re-enqueue; a refused enqueue is logged, not fatal.

- [ ] **Step 1: Write the failing tests**

```go
func TestClaimReturnsLeasedRecord(t *testing.T) {
	// seed pending record + q.Enqueue; POST /claim with X-Worker-Id: w-1
	// → 200; body has id, status running, lease_token 1, lease_owner w-1
}

func TestClaimRequiresWorkerIDHeader(t *testing.T) { /* → 400 */ }

func TestClaimWaitTimeoutReturns204(t *testing.T) { /* empty queue, wait=5ms → 204 */ }

func TestClaimDoesNotRepushCancelledRecord(t *testing.T) {
	// record in queue but pending→cancelled in the store (CancelLease)
	// POST /claim → 204, q.Depth() == 0 (a re-push here would poison-loop forever)
}

func TestClaimReleasesOnAbort(t *testing.T) {
	// a record needing ["gpu"] (cap 1) whose claim aborts must free the slot:
	// the next claim on another gpu record succeeds
}

func TestHeartbeatRefreshesAndRejectsStale(t *testing.T) {
	// claim; POST /heartbeat token 1 → 204 and LastHeartbeat advances;
	// token 2 → 409 with ErrLeaseLost in the body's error string
}

func TestCompleteSuccess(t *testing.T) {
	// claim; POST /complete exit_code 0 stdout "ok" → 200; store succeeded + result
}

func TestCompleteFailureRetriesAndReenqueues(t *testing.T) {
	// MaxAttempts 2; exit_code 1 → pending with ReadyAt ≈ now+backoff, q.Depth() == 1
}

func TestCompleteStaleOrUnknown(t *testing.T) { /* stale token → 409; unknown id → 404 */ }

func TestCompleteReleasesExactlyOnce(t *testing.T) {
	// complete a gpu record; call srv.Release(id) again (no panic);
	// then claim a second gpu record — capacity is intact
}
```

- [ ] **Step 2: Run to verify they fail**

Run: `go test ./internal/fleet -run TestClaim`
Expected: FAIL — package has no non-test files / undefined `fleet.New`.

- [ ] **Step 3: Implement**

One mux with the three handlers, JSON in/out, `X-Worker-Id` gate, held map `map[string]func()` released via `Release`. Claim: wait parsed from the query (default 1s, capped by `ctx.Done`), acquire-then-claim, abort paths as specced. Heartbeat and complete map `ErrNotFound`→404, `ErrLeaseLost`/`ErrNotRunning`→409, else 500; complete re-enqueues retries and logs a refused enqueue. Metric calls (`FleetClaim`, `FencedReject`, `LeaseExpired`) are left to Task 8, which adds the counters and wires them.

- [ ] **Step 4: Run to verify they pass**

Run: `go test ./internal/fleet -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/fleet/server.go internal/fleet/server_test.go
git commit -m "feat(v11): fleet server claims, heartbeats, and finishes over HTTP"
```

---

### Task 7: Fleet client — claim, attempt, heartbeat, report

**Files:**
- Create: `internal/fleet/client.go`
- Test: `internal/fleet/client_test.go` (package `fleet_test`)

**Interfaces:**
- Produces: `type ClientConfig struct { Take int; Timeout, Heartbeat time.Duration; Exec executor.Runner; Log *slog.Logger }`; `func NewClient(base, id string, cfg ClientConfig) *Client`; `Claim(ctx, wait time.Duration) (store.Record, bool, error)`; `Heartbeat(ctx, id string, token int64) error`; `Complete(ctx, id string, token int64, res executor.Result, errMsg string) error`; `Run(ctx) error`.
- Mapping: 409 → wrapped `store.ErrLeaseLost`; 404 → `store.ErrNotFound`; other non-2xx → error with the body.
- `Run`: semaphore of `Take`; claim loop with a 1s wait; `runOne` gives the attempt `context.WithTimeout(ctx, Timeout)`, runs `Exec.Run`, heartbeats on a ticker until the attempt ends, abandons the attempt on `ErrLeaseLost`, and drops a 409 complete.

- [ ] **Step 1: Write the failing tests**

```go
func TestClientClaimDecodesRecord(t *testing.T) {
	// httptest stub returns a leased record JSON → (rec, true, nil); 204 → (zero, false, nil)
}

func TestClientMapsLeaseErrors(t *testing.T) {
	// heartbeat 409 → errors.Is(err, store.ErrLeaseLost); 404 → errors.Is(err, store.ErrNotFound)
	// complete 409 → ErrLeaseLost
}

func TestClientRunExecutesAndCompletes(t *testing.T) {
	// stub: /claim returns one record then 204s; /complete closes a channel
	// fake Runner returns executor.Result{ExitCode: 0, Stdout: "ok"} and records the job
	// wait on the channel, cancel ctx, Run returns; complete payload had token + exit_code 0
}

func TestClientRunKillsAttemptOnLeaseLost(t *testing.T) {
	// stub /heartbeat returns 409; Runner blocks on ctx.Done() (returns ctx.Err())
	// assert the attempt context was cancelled; /complete was never called
}
```

- [ ] **Step 2: Run to verify they fail**

Run: `go test ./internal/fleet -run TestClient`
Expected: FAIL — `NewClient undefined`.

- [ ] **Step 3: Implement**

Split `Run` into `claimOnce`, `runOne`, `heartbeatOnce`, `report` — each directly testable. The heartbeat ticker stops via a closed channel and is joined before `report`; `ErrLeaseLost` from any heartbeat cancels the attempt context and skips `report`.

- [ ] **Step 4: Run to verify they pass**

Run: `go test ./internal/fleet -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/fleet/client.go internal/fleet/client_test.go
git commit -m "feat(v11): worker client claims, runs, heartbeats, and reports"
```

---

### Task 8: cmd wiring — fleet listener, sweeper, composite canceller, metrics

**Files:**
- Modify: `cmd/forge/main.go`, `internal/metrics/metrics.go`
- Test: `cmd/forge/main_test.go`, `internal/metrics/metrics_test.go` (existing test asserts named keys only; add a case for the three new ones)

**Interfaces:**
- Produces: `-fleet-addr ""` (third listener, own `http.Server`, bound before the pool starts), `-lease-ttl 10s` (validated `> 0`).
- Produces: unexported `type canceller struct { w *worker.Worker; st *store.Store; fs *fleet.Server }` implementing `api.Canceller`: always `w.Cancel(id)`; if `fs != nil`, `Get` and `CancelLease` for pending, or `CancelLease` + `fs.Release(id)` for running.
- Produces: fleet-gated sweeper goroutine (ticker `leaseTTL/2`, joined on shutdown) running `recovery.Sweep` → `fs.Release` → `q.Enqueue`.
- Produces metrics counters `fleet_claims`, `leases_expired`, `fenced_rejections` with methods `FleetClaim()`, `LeaseExpired()`, `FencedReject()`; `fleet.Server` calls `FleetClaim` on a granted claim and `FencedReject` on 409.

- [ ] **Step 1: Write the failing tests**

```go
func TestServeRejectsNonPositiveLeaseTTL(t *testing.T) {
	// run([]string{"serve", "-lease-ttl", "0"}) → exit code 2, stderr mentions lease-ttl
}

func TestCancellerStampsPendingWithFleet(t *testing.T) {
	// fleet on: pending record → Cancel(id) → cancelled in the store
}

func TestCancellerCancelsRunningLease(t *testing.T) {
	// claimed record → Cancel(id) → cancelled, owner "", token bumped
}

func TestMetricsFleetCounters(t *testing.T) {
	// FleetClaim/LeaseExpired/FencedReject appear in the expvar JSON at 1
}
```

- [ ] **Step 2: Run to verify they fail**

Run: `go test ./cmd/forge ./internal/metrics -run 'TestServeRejectsNonPositiveLeaseTTL|TestCanceller|TestMetricsFleet'`
Expected: FAIL — flag unregistered / `fleet_claims` missing.

- [ ] **Step 3: Implement**

Parse and validate the flags (`-lease-ttl <= 0` → log + 2). Build the fleet server when `-fleet-addr` is set: listen on its own `net.Listen`, own `http.Server`; start the sweeper goroutine; pass the composite canceller to `api.New`; `recovery.Recover` with `Fleet: fleetAddr != ""` plus `LeaseTTL`/`Backoff`; extend `shutdownServers` with the fleet server; join the sweeper. Wire the metric calls in `fleet/server.go`.

- [ ] **Step 4: Run to verify they pass**

Run: `go test ./cmd/forge ./internal/metrics -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add cmd/forge/main.go cmd/forge/main_test.go internal/metrics/metrics.go internal/metrics/metrics_test.go internal/fleet/server.go
git commit -m "feat(v11): serve hosts a fleet listener with a lease sweeper"
```

---

### Task 9: `forge worker` subcommand

**Files:**
- Modify: `cmd/forge/main.go`
- Test: `cmd/forge/main_test.go`

**Interfaces:**
- Produces: `run` dispatches `args[0] == "worker"` to `runWorker(ctx, args[1:], stdout, stderr) int` with flags `-server` (required), `-id` (default hostname), `-take 1`, `-job-timeout 30s`, `-heartbeat 1s`; all durations validated `> 0`; builds `fleet.NewClient(server, id, ClientConfig{Take, Timeout, Heartbeat, Exec: executor.Executor{}, Log})` and returns 0 when `Run` returns nil after ctx cancellation.

- [ ] **Step 1: Write the failing tests**

```go
func TestWorkerRequiresServer(t *testing.T) {
	// run([]string{"worker"}) → 2, stderr mentions -server
}

func TestWorkerRejectsNonPositiveTake(t *testing.T) {
	// run([]string{"worker", "-server", "http://127.0.0.1:1", "-take", "0"}) → 2
}
```

- [ ] **Step 2: Run to verify they fail**

Run: `go test ./cmd/forge -run TestWorker`
Expected: FAIL — `worker` falls through to the CLI job path.

- [ ] **Step 3: Implement**

Mirror the `serve` dispatch: notify-context, flag set, validations returning 2, then `client.Run(ctx)` with the zero-value `executor.Executor` (V8 sandbox with the default temp root).

- [ ] **Step 4: Run to verify they pass**

Run: `go test ./cmd/forge -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add cmd/forge/main.go cmd/forge/main_test.go
git commit -m "feat(v11): forge worker runs a fleet client"
```

---

### Task 10: End to end — real commands, leases, expiry, cancellation

**Files:**
- Create: `internal/fleet/e2e_test.go` (package `fleet_test`)

**Interfaces:**
- Consumes: `fleet.New`, `fleet.NewClient`, `recovery.Sweep`, `executor.Executor{SandboxRoot: t.TempDir()}`.
- Test stack: real store, queue, metrics, resource pool, fleet server behind `httptest`, real client, real `executor.Executor`. Zero `time.Sleep`: completion is signalled by channels, expiry by `Sweep` with a chosen `now`.

- [ ] **Step 1: Write the failing tests**

```go
func TestE2ESuccessfulCommand(t *testing.T) {
	// record command ["true"]; client.Run in a goroutine; wait until the store shows succeeded
}

func TestE2EFailingCommandRetriesThenFails(t *testing.T) {
	// command ["false"], MaxAttempts 2, Backoff 5ms → attempts 2, status failed
}

func TestE2ETimeoutConsumesARetry(t *testing.T) {
	// command ["sleep", "5"], Timeout 50ms, MaxAttempts 1 → failed after one attempt
	// (a remote timeout is a failed attempt; only delete marks cancelled)
}

func TestE2EKillTheWorker(t *testing.T) {
	// client.Claim only (no heartbeat); recovery.Sweep(now+TTL+1s) → pending, token bumped;
	// client.Complete(old token) → errors.Is(ErrLeaseLost); next Claim gets token+1
}

func TestE2ECancelledPendingIsNeverClaimed(t *testing.T) {
	// pending record → CancelLease → Claim returns empty (204), q.Depth() == 0
}
```

- [ ] **Step 2: Run to verify they fail**

Run: `go test ./internal/fleet -run TestE2E`
Expected: FAIL — the behaviors are not wired yet (for example a retry may not re-enqueue).

- [ ] **Step 3: Implement**

No new production code expected; fix wiring gaps the tests expose (each fix gets its own failing assertion first, per TDD). Keep every wait channel-driven.

- [ ] **Step 4: Run to verify they pass**

Run: `go test ./internal/fleet -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/fleet/e2e_test.go
git commit -m "test(v11): end-to-end fleet runs, retries, expiry, and cancellation"
```

---

### Task 11: Loopback round-trip benchmark

**Files:**
- Create: `internal/fleet/bench_test.go` (package `fleet_test`)

**Interfaces:**
- Produces: `BenchmarkFleetRoundTrip` — httptest fleet server + client; per iteration: create a pending record (unique ID), enqueue, claim, heartbeat once, complete exit 0; `b.ReportAllocs()`; the harness cost (loopback HTTP + JSON) is the measured thing.

- [ ] **Step 1: Write the benchmark**

```go
func BenchmarkFleetRoundTrip(b *testing.B) {
	// b.ReportAllocs(); st/queue/pool/metrics + httptest.NewServer + client
	// b.ResetTimer(); per iteration: st.Create + q.Enqueue + Claim + Heartbeat + Complete
	// b.StopTimer(); assert the last record is succeeded
}
```

- [ ] **Step 2: Run it**

Run: `go test ./internal/fleet -run '^$' -bench BenchmarkFleetRoundTrip -benchmem -count=1`
Expected: a stable ns/op and allocs/op figure.

- [ ] **Step 3: Commit with the baseline in the body**

```bash
git add internal/fleet/bench_test.go
git commit -m "bench(v11): fleet round trip over loopback" -m "Baseline (this machine): <ns/op, B/op, allocs/op from the run above>"
```

---

### Task 12: Learning entry, README, definition of done, tag

**Files:**
- Modify: `docs/LEARNING.md`, `README.md`, `docs/versions/V11.md` (only if a decision changed)
- Test: `go test ./... -race`

**Interfaces:**
- Consumes: numbers from the Task 11 commit body and the V11 semantics.

- [ ] **Step 1: Write the LEARNING entry**

```markdown
## V11 — horizontal scaling: a worker fleet over HTTP

**Concept:** leases and fencing — a monotonic token compared inside the same
critical section that writes; TTL expiry as live recovery; context
cancellation crossing a process boundary.

**What I built:** /claim (long-poll, ReadyAt parking at the shared queue seam),
/heartbeat, /complete; store Claim/Touch/Finish/Expire/CancelLease; fleet
sweeper; trust boundary on a separate listener; `forge worker`.

**What surprised me:** <fill from the build — e.g. which race the tests caught>

**Idiom worth remembering:** <fill — e.g. delete-then-call for exactly-once>

**Next time:** multi-writer store, queue persistence, fleet auth.
```

- [ ] **Step 2: Update README** — status V0–V11 done; ladder V11 row; a "How it works (V11)" section (endpoints, lease fields, `-lease-ttl`, the `worker` subcommand, the measured round trip).

- [ ] **Step 3: Definition of done**

Run: `gofmt -l . && go vet ./... && go test ./... -race`
Expected: no output from gofmt, vet clean, all packages ok.

- [ ] **Step 4: Commit and tag**

```bash
git add docs/LEARNING.md README.md docs/versions/V11.md
git commit -m "docs(v11): learning entry, readme, definition of done"
git tag v11
```
