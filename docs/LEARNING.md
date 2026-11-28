# Learning Log

One entry per version. The point is to record what *I* learned about Go, not
what the code does. Write it after the version's tests are green.

Template:

```
## Vn — <theme>
- **Concept:**
- **What I built:**
- **What surprised me:**
- **Idiom worth remembering:**
- **Next time:**
```

---

## V0 — Single-process executor

- **Concept:**
  - Named types + `iota` enums, and `fmt.Stringer` (interfaces are satisfied
    *implicitly* — no `implements` keyword).
  - Errors as values: sentinels (`errors.New`), wrapping with `%w`, and
    inspecting with `errors.Is` (sentinels) vs `errors.As` (concrete types).
  - `os/exec` for real subprocesses; distinguishing a start failure from a
    non-zero exit.
  - Implicit interfaces again with `io.Writer`, which is what makes `main`
    testable.
- **What I built:** `internal/job` (Job, Status, Validate), `internal/executor`
  (Executor, Result, Runner seam), and a testable `cmd/forge` entrypoint that
  prints usage, runs one command, and propagates its exit code.
- **What surprised me:** That interfaces are satisfied by shape alone. I went
  looking for where `Status` declares `String()` and there is nothing to find:
  the method exists, `fmt` uses it. `io.Writer` is the same trick at scale; one
  `&bytes.Buffer` in a test replaces the process's stdout without any mocking
  machinery. And `os/exec` reports two different failures: `sh -c 'exit 3'` is
  a process that ran and failed, a missing binary never started at all. Keeping
  those distinct is what lets the exit code survive the trip.
- **Idiom worth remembering:** Hand the output seams in as parameters.
  `run(args, stdout, stderr)` still executes the command, but tests can replace
  the terminal with buffers; `main` stays the only layer that calls `os.Exit`.
  Keep process termination in `main` and return exit codes from the testable
  core. Wrap with `%w` at the boundary and inspect with `errors.Is` at the
  decision; a sentinel wrapped twice is still findable.
- **Next time:** Name the behavior before reaching for a table. The CLI's
  usage, exit-code, and happy-path tests stayed separate because each pins a
  different contract; a table earns its place when cases share the same
  assertion.

## V1 — API + persistent jobs

- **Concept:**
  - `net/http` handlers and the Go 1.22 method+pattern mux
    (`"GET /jobs/{id}"`, `r.PathValue`) — routing without a dependency.
  - `encoding/json` round trips: `json.Marshaler`/`json.Unmarshaler` on a
    named type, pointer receivers for decode, and why errors become strings
    to cross a JSON boundary.
  - File persistence: read-modify-write under a mutex, atomic write via
    temp file + `os.Rename`, `fs.ErrNotExist` as "empty, not broken".
  - `crypto/rand` for server-generated IDs; `httptest` and `t.TempDir()`
    for tests that never touch the network or the real disk.
  - `context` + `signal.NotifyContext` to shut a server down without
    sleeping — channels as the synchronization primitive.
- **What I built:** `internal/store` (JSON file store), `internal/api`
  (POST /jobs runs synchronously and persists; GET /jobs/{id} reads it
  back), and a `forge serve` subcommand that hosts them until interrupted.
- **What surprised me:** That the concurrency arrived before I added a
  job-worker goroutine. `net/http` serves each request on its own goroutine, so
  the store needed a mutex in V1. V1 already used one `go` statement to serve
  HTTP and join it on shutdown; V2 was the first version that moved execution
  off the request path. Atomic replacement took a few careful lines: write a
  temp file beside the target, then `os.Rename` over it. Readers see either the
  old complete file or the new complete file, not a half-written one. That
  gives atomic visibility; without `fsync` on the file and directory, it does
  not guarantee that an acknowledged write survives power loss.
- **Idiom worth remembering:** `fs.ErrNotExist` means empty, not broken. A
  missing `jobs.json` on a fresh data dir is a first boot, not a corruption
  event, and treating it that way deletes a whole error path.
  `signal.NotifyContext` turns Ctrl-C into a context the server already speaks;
  the shutdown path then calls `Shutdown`, closes the listener if needed, and
  joins the serving goroutine before returning.
- **Next time:** Pin the JSON contract before the handlers. Errors cross the
  boundary as strings and nothing else; deciding that first kept `api` from
  trying to carry Go `error` values across a boundary `errors.Is` cannot cross.

## V2 — Queue + worker

- **Concept:**
  - A buffered `chan` IS a thread-safe FIFO queue — the "queue + mutex +
    condition variable" reflex is the pre-Go design; the channel replaces
    all three.
  - The worker loop: `for { select { case <-ctx.Done(): return; case rec := <-ch: handle(rec) } }` —
    one goroutine, two wakeup reasons, no polling.
  - Blocking channel sends as backpressure, and putting the send *inside*
    a `select` with `ctx.Done()` so an enqueue can't deadlock shutdown.
  - `select` chooses pseudo-randomly between simultaneously-ready cases —
    so "cancellation wins over delivery" needs an explicit re-check, it is
    not the default.
  - Testing goroutines honestly: gates (channels the handler waits on) and
    deadlines instead of `time.Sleep`.
- **What I built:** `internal/queue` (channel + single-goroutine loop), an
  async API (`POST /jobs` answers 202 with a pending record; `GET` observes
  `pending → running → final` live), and `forge serve` wiring one context
  through both server and worker.
- **What surprised me:** That `select` does not prioritize. When `ctx.Done()`
  and the queue are ready in the same instant, Go chooses pseudo-randomly
  between them; "cancellation wins over delivery" is a rule I had to write
  myself, as an explicit re-check after every wake. And the container: one
  buffered channel replaced the queue-plus-mutex-plus-condition-variable
  design I arrived with, all three of them, in a single declaration.
- **Idiom worth remembering:** A blocking send belongs inside a `select` with
  `ctx.Done()`. An enqueue that can block must also be able to give up, or
  shutdown deadlocks on a full queue. And test goroutines with gates and
  deadlines: block the handler on a channel the test controls, put a timeout on
  the observation, never `time.Sleep` toward an outcome.
- **Next time:** Write down the wakeup contract before choosing the container.
  Two wakeup reasons (work arrived, stop) made a channel ideal; the version
  where a record can be queued but not yet takeable has to demote that channel
  to a signal. I could have named that seam in advance.

## V3 — Concurrent workers

- **Concept:**
  - Competing consumers on a single channel: spawning `N` goroutines that
    all receive from `q.jobs` turns a single worker into a worker pool with
    zero extra locking on the queue — the channel runtime hands each record
    to exactly one receiver.
  - `sync.WaitGroup` for fan-out/join: `wg.Add(1)` on the parent goroutine
    *before* `go func()`, `defer wg.Done()` inside the child, and
    `wg.Wait()` to block until the last in-flight worker finishes.
  - The race detector (`-race`) and shared collaborators: once `N` workers
    call the same handler closure simultaneously, every shared side effect
    (`store.Store` file updates, `stderr` error writes) must be synchronized.
  - Proving concurrency without `time.Sleep`: a channel barrier that only
    opens when all `N` workers have entered the handler at once.
- **What I built:** A `WaitGroup`-backed worker pool in `internal/queue`
  (`Queue.Run(ctx, workers, handler)`), race-safe `stderr` reporting in
  `newJobHandler`, and `-workers` (default 4) on `forge serve`.
- **What surprised me:** That the suite was green and `-race` still failed. N
  workers writing errors to one `stderr` is a race the functional assertions
  never observe; the detector did, and the mutex went exactly where the shared
  writes were. The pleasant half: the pool itself cost zero queue changes,
  because a channel already hands each record to exactly one receiver.
- **Idiom worth remembering:** The WaitGroup contract in one breath: `Add(1)`
  on the parent before the `go`, `defer wg.Done()` as the child's first act,
  `Wait` to join. Prove concurrency with a barrier instead of a sleep: every
  worker signals on entry, the test proceeds only once all N have arrived, so
  "they really ran together" is observed, not assumed.
- **Next time:** Make `-race` the default, not an audit. I ran it after the
  pool worked and it caught races the green tests had blessed; from this
  version on it rides in every test command, because a race that survives a
  passing suite is the expensive kind.

## V4 — Retries + cancellation

- **Concept:**
  - `context` as three distinct lifetimes: the server's (shutdown), the
    job's (DELETE/timeout), and the attempt's. `context.WithoutCancel`
    detaches execution from shutdown — V3's "running jobs finish" survives —
    while `WithTimeout` and the registered `CancelFunc` still stop it.
  - `exec.CommandContext` is the whole cancellation mechanism at the process
    boundary: the child is killed when the context ends, and preferring
    `ctx.Err()` over "signal: killed" keeps `errors.Is` useful.
  - `time.NewTimer` inside a `select` with `ctx.Done()`: backoff is a wait
    that can be interrupted, never a `time.Sleep` that ignores shutdown.
  - A mutex-guarded claim registry (cancel funcs + tombstones) makes
    "cancel a queued job" deterministic without a store compare-and-swap:
    only the worker goroutine writes statuses.
  - `defer` as the cleanup ledger: `cancel()`, `timer.Stop()`, registry
    release — each one runs on every return path, including cancellation.
- **What I built:** context-aware `executor.Runner`; a `worker` package with
  retries, exponential backoff, timeouts, and cancel-by-id; `StatusCancelled`;
  `DELETE /jobs/{id}`; `-max-attempts`, `-retry-backoff`, `-job-timeout`.
- **What surprised me:** That Go ships `context.WithoutCancel`. The attempt
  had to survive server shutdown yet still die on job cancellation or timeout,
  and detaching a context from its parent is a named standard-library call,
  not a wrapper goroutine of my own. The second: a context-killed child reports
  "signal: killed", which erases the reason. Preferring `ctx.Err()` over the
  signal string is what keeps `errors.Is(err, context.Canceled)` true across
  the process boundary.
- **Idiom worth remembering:** Treat `defer` as a cleanup ledger: the cancel
  func, the backoff timer's `Stop`, the registry slot, each registered at
  acquisition, so cancellation and success exit through the same door. Backoff
  is a `time.NewTimer` inside a `select` on `ctx.Done()`, a wait that shutdown
  can interrupt, where `time.Sleep` would ignore it.
- **Next time:** Name the context lifetimes before wiring them. "Server, job,
  attempt" written down turned every question (does Ctrl-C stop a running
  attempt? does DELETE?) into a lookup. The tombstone followed from honesty
  about the container: a record already sent to a channel cannot be un-sent,
  so cancelling a queued job means marking it, not removing it.

## V5 — Heartbeats + failure recovery

- **Concept:**
  - `time.Ticker` is only half a heartbeat: the goroutine that owns the
    ticker must also be stopped and **joined** before the record's final
    save. Stopping without waiting leaves one more tick that can land after
    the terminal status; the join is what makes "the last write wins" true.
  - Persisted time is a data-model decision. `*time.Time` distinguishes
    "never ran" (nil, omitted from JSON) from the zero instant, which
    `time.Time` would silently serialize as `0001-01-01T00:00:00Z` on every
    pending job.
  - Field ownership beats one big lock: the worker writes whole records and
    the ticker writes one timestamp, so `Save` preserves a stored
    `LastHeartbeat` instead of letting a stale snapshot rewind it. Two
    writers, two fields, one mutex — no lost update.
  - A state machine is more useful as a table than as prose:
    `Status.CanTransition` makes the lifecycle executable, and enforcing it
    inside `store.Save`'s locked read-modify-write makes an illegal move
    fail instead of corrupting the file.
  - Startup reconciliation is its own operation: a `running` record at boot
    is an orphan by definition, because this process owns the store. The
    interrupted attempt was already counted, so recovery resumes the budget
    rather than resetting it — a crash costs one attempt, not the whole job.
- **What I built:** the `Status.CanTransition` table and
  `job.ErrInvalidTransition`; `Record.LastHeartbeat`, `store.Heartbeat`, and
  `store.List`; a heartbeat ticker joined before every outcome save; attempt
  resumption in `worker.Handle`; the `internal/recovery` startup pass; and
  `-heartbeat-interval` on `forge serve`.
- **What surprised me:** That stopping a `Ticker` is not the same as being
  done with it. `Stop()` prevents future ticks but leaves the heartbeat
  goroutine racing the final save; only joining it makes "last write wins"
  actually true. Equally: recovery needed an edge the normal state machine
  forbids (`running → pending`), so the store — not the worker — has to own
  that exception.
- **Idiom worth remembering:** The stop-signal join — `ticker.Stop()`,
  close a `done` channel, `<-done`, *then* save — as the only way to end a
  background writer deterministically. And `*time.Time` for a timestamp that
  may not exist: nil omits the field, while `time.Time` would stamp year 1
  onto every pending job.
- **Next time:** Write down who owns each field before adding a second
  writer. That `Save` preserves `LastHeartbeat` was a correction; had I
  decided "ticker owns liveness, worker owns status" first, the rule would
  have been in `Save` from the start.

## V6 — Idempotency

- **Concept:**
  - A `map` is a *derived index*, not necessarily stored state. The key → id
    lookup is rebuilt from the durable records on every admission, inside the
    lock that already serializes writes. Storing the index would add a second
    structure that can disagree with the records; deriving it means one file,
    one atomic rename, and no migration.
  - Check-and-insert is atomic only if the check and the write share the same
    critical section. `Create` holds `s.mu` across read → index → insert, so
    two concurrent retries cannot both observe "key absent" and both write.
    A try-lock or a retry loop would be a workaround for a lock held too
    narrowly.
  - `omitempty` is a compatibility tool: a field that is absent from the JSON
    is absent from every file written before this version, so old stores load
    unchanged.
  - "Exactly-once" is a claim about a boundary, not a system. V6 makes
    *creation* at-most-once per key; V5 keeps *execution* at-least-once.
    Saying which boundary a guarantee covers is part of the design.
  - A retry must never re-enqueue. The server cannot distinguish "never
    queued" from "queued, response lost", so re-enqueueing trades a stall for
    a double run. Recovery — not retry — is what repairs a lost enqueue.
  - Validation must precede admission. Otherwise a malformed submission binds
    its key to nothing, and the client's corrected retry is told its job
    already exists.
- **What I built:** `Record.IdempotencyKey`, `store.Create` with a derived
  key index and one shared `insertLocked`, the `Idempotency-Key` contract on
  `POST /jobs` (202 new / 200 replay / 409 mismatch / 400 oversize), and
  end-to-end replay tests that count the command's side effect rather than
  trusting its status.
- **What surprised me:** How much of the version was deciding *where* the
  guarantee lives, not writing it. Dedupe is a dozen lines inside a lock I
  already had; the real work was ordering validation before `Create`,
  stopping `Save` from erasing a key, and accepting that a replay must not
  re-enqueue even when that leaves a job stalled until restart.
- **Idiom worth remembering:** Derive an index inside the critical section
  instead of persisting it. `map[string]string` built from the loaded
  records under `s.mu` is O(n), but it cannot disagree with the file and
  needs no migration. A stored index is just another piece of state that can
  be wrong.
- **Next time:** Nail the external contract — status codes and who owns each
  decision — before the store method. Once the 202/200/409 table existed, it
  was obvious command comparison belonged in `api`; before it, I wanted to
  push it into `store`.

## V7 — Priority and resource scheduling

- **Concept:** `container/heap` is compensation for a data structure Go does
  not ship: you implement `heap.Interface`, and `Less` is where the policy
  lives. It is a **min**-heap, so "highest priority comes out first" means
  comparing with `>`. A heap is not stable, so FIFO inside one priority needs
  a sequence number the record does not otherwise carry. A buffered channel is
  a counting semaphore — acquiring is a receive from the channel, releasing is
  a send back into it — and a channel of capacity 1 makes a coalescing wakeup
  signal. Acquiring
  several resources in one global order is what prevents circular wait.
- **What I built:** `job.Priority` and `ValidateResources`; `Record.Priority`
  and `Record.Resources` with `omitempty` so V1–V6 files still load;
  `pendingHeap` and the heap-backed `Queue` whose `slots` channel keeps V2's
  backpressure and whose `notify` channel replaced the job channel as the
  worker's wakeup; `internal/resource` with `Pool.Acquire` releasing every
  partially held token on cancellation; the `worker.Acquirer` gate; and the
  API admission table plus `-resources gpu=2,db=4`.
- **What surprised me:** That the job channel had to go, not be extended. I
  expected to add a priority check around `Enqueue` and keep the channel, but
  a channel has no way to say "not this one yet" — receiving *is* the choice.
  Once the heap held the pending records, the channel came back as the
  wakeup, where "one bit, duplicates are fine" is exactly what it is good at.
- **Idiom worth remembering:** A wakeup channel is not a work channel. Sending
  non-blockingly on a capacity-1 channel turns N "something arrived" events
  into one "go look" without ever blocking the producer, and popping may
  re-signal if the pop left records behind. Compare that with `sync.Cond`,
  which cannot be `select`ed against `ctx.Done()`.
- **Next time:** Write the deadlock argument before the acquisition code. The
  sorted-name rule and "release everything you already hold" were one sentence
  in the spec and the part I re-derived most slowly; the mutation test (make
  `Acquire` a no-op, watch two `gpu` jobs interleave) proved the guard faster
  than rereading it.

## V8 — Sandboxed execution

- **Concept:** Assigning `cmd.Env` is a *replacement*, not a patch — the field
  is the whole list the child receives, so "clear the environment" is not a
  loop of `Unsetenv`s for the variables you thought of, it is a one-line
  decision about which variables exist. Cancellation is a property of a
  process *group*, not a pid, and the group only exists if you create it:
  `SysProcAttr.Setpgid: true` and `syscall.Kill(-pid, sig)` are an inseparable
  pair — the negative pid addresses the group that `Setpgid` made, and sending
  it without one is `ESRCH`. Capturing into `bytes.Buffer` means `os/exec`
  owns a pipe and a copying goroutine per stream, so `Wait` blocks until EOF,
  not merely until the child exits — a process that escaped the group (or a
  background child after a clean exit 0) holds the write end forever, and
  `WaitDelay` is the bound that converts an unbounded `Wait` into a bounded
  one. `os.MkdirTemp` + `defer os.RemoveAll` is filesystem scoping: each run gets
  its own working directory, so jobs do not share a working directory by
  default, but that is not isolation — same-UID processes can still discover
  each other, and an escaped descendant can outlive `Wait` and keep using
  the removed directory. The directory's lifetime is tied to `Run` (it is
  removed when `Run` returns), and the `defer` registered before `cmd.Run`
  is what makes the cleanup cover every return path, not just the success
  one.
- **What I built:** `Executor.SandboxRoot` (zero value → `os.TempDir()`, so
  `Executor{}` stays a working Runner); a per-run `MkdirTemp` sandbox removed
  with a deferred `RemoveAll`; `cmd.Env` replaced with `PATH` only; the
  `Setpgid` + group-`SIGKILL` pair wired through `cmd.Cancel`; `cmd.WaitDelay`
  of one second; and tests proving the grandchild of a shell dies with the
  job, the `setsid` escapee does not hang `Run`, exit 0 with a held stream
  fails as `exec.ErrWaitDelay`, and a job id of `../../evil` never names the
  directory.
- **What surprised me:** The `ESRCH` discovery. I wrote `kill(-childpid)`
  first and reasoned from the man page that it would address the child's
  group; it failed with errno 3, because a child that was never put in its own
  group *inherits forge's group*, and `-childpid` names a group nobody made.
  No amount of manual reading said that as loudly as one run did. Equally
  surprising: `Wait` does not wait for the process, it waits for the pipes —
  my mental model of "child exited, Wait returns" simply was not what the
  standard library does, and `WaitDelay` exists precisely because neither of
  us can close a stranger's pipe.
- **Idiom worth remembering:** Pair rules go in the same commit: `Setpgid` and
  the negative pid, or the kill silently misses. And prefer the
  order-dependent `defer` over the clever cleanup: `MkdirTemp` before the
  command starts, `RemoveAll` deferred immediately — so the directory outlives
  every error return but never a live child.
- **Next time:** Say what the mechanism does *not* do before the tests. "A
  clean room, not a jail" — written in the spec — is what produced the
  escapee-is-still-alive assertion rather than an accidental green test.
  Confinement (namespaces, cgroups) is a different charter; don't let the
  word "sandbox" quietly promise it.

## V9 — Observability

- **Concept:** A logger is two pieces: the `Logger` you call and the
  `slog.Handler` that decides format, level, and destination. Build the
  handler once at the edge — `NewJSONHandler` or `NewTextHandler` with
  `HandlerOptions.Level` — and every package below only adds fields;
  `With("job", id)` returns a child logger that carries them without
  repeating them. The handler is safe for concurrent use, so V3's mutex
  around an arbitrary `io.Writer` was not moved, it was deleted.
  `expvar` is a second, older idea: a `Map` of named `expvar.Var`s that
  renders itself as JSON. A counter is stored state (`Int.Add`); a gauge is
  a function (`expvar.Func`) evaluated at scrape time, which is why queue
  depth and running jobs cannot go stale. A `statusWriter` exists because
  `ServeHTTP` returns nothing: the status is only knowable if you capture
  `WriteHeader`, with `Write` implying 200 and a handler that writes nothing
  also implying 200.
- **What I built:** a per-instance `internal/metrics` package (six counters,
  a mutex-guarded duration summary rendered as `{count,total_ms,max_ms}`, and
  scrape-time gauges); `queue.Depth` and `worker.Running` as the gauge
  sources; `-log-format` and `-log-level` at the command edge; child-logger
  lifecycle events in the worker (never job output); a request-logging
  middleware in the API with `jobs_submitted` counting only the 202 path; and
  an opt-in `-debug-addr` server carrying `/debug/vars` and an explicit pprof
  handler set. Tests cover replay and 503 not counting, 404/500 levels, a
  bind failure exiting before any job runs, and the debug routes missing from
  the job API.
- **What surprised me:** `expvar.NewMap` calls `Publish`. I picked it
  precisely to avoid the global registry and still got a duplicate-name panic
  on the second test server; `new(expvar.Map).Init()` is the per-instance
  constructor. Second, a missing key and a zero are different JSON — the
  first scrape had no `jobs_submitted` at all until someone submitted, so the
  counters are now initialized to zero to keep the shape stable. Third,
  `slog` made the writer safe: `bytes.Buffer` is still not goroutine-safe,
  but the JSON handler locks around it, so the old 8-goroutine test passes
  with no mutex of ours in the path.
- **Idiom worth remembering:** inject cross-cutting dependencies at the
  constructor (`worker.New(..., log, met)`) and keep them out of package
  globals. Wire gauges as closures — `SetGauges(func() int64 { return
  int64(q.Depth()) }, ...)` — so `metrics` never imports `queue` or `worker`.
  Pair a second listener with its own shutdown and join; a `Server` nobody
  shuts down is a goroutine leak that only `-race` on shutdown notices.
- **Next time:** state the limits with the feature: per-process metrics, no
  auth or TLS on the debug port, no history. Writing "exposed, not
  interpreted" down is what keeps V10's profiling work from looking like a
  V9 omission.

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
  atomically. Before (`3d5c1a6`) → after (`b329f32`), `BenchmarkSave`:
  n=100 `704870 → 308279` ns/op and `1440 → 415` allocs/op; n=1000
  `7270793 → 3691056` ns/op and `14079 → 4020` allocs/op.
  `BenchmarkHeartbeat` lost the same read half: n=1000
  `7686128 → 3830745` ns/op, `14082 → 4019` allocs/op. The pipeline
  capstone holds ~100 jobs/sec at every batch size.
- **What surprised me:** the CPU profile convicted `load` at 47.43%
  (`ReadFile` + `json.Unmarshal`) and `writeLocked` at 45.87%
  (`MarshalIndent` + rename) — the whole-file I/O, not the key-index work I
  had expected to be the cost. Escape analysis then reported nothing
  removable: every heap site is language-forced or the owner's own state. The
  win came from deleting a read, not from allocation tricks.
- **Idiom worth remembering:** `b.ResetTimer` after one-file seeding. Building
  the N-record fixture as a single `json.MarshalIndent` write is O(N), and
  stopping the clock across it is what kept every number a measurement of the
  operation instead of the fixture.
- **Next time:** state what the profile left in place deliberately: `Create`
  still scans the key index per admission, the JSON file is still the whole
  database, and the snapshot owner is single-process by construction. V11
  changes the ownership question, not the benchmark.

## V11 — Horizontal scaling: a worker fleet over HTTP

- **Concept:** a lease is truth moved to a token: the store bumps a
  per-record `LeaseToken` inside the same critical section that changes the
  record's status, so a write is legal only if it presents the current
  token — fencing, not trust. `context.WithTimeout` on a long-poll turns a
  wait budget into an HTTP deadline; a heartbeat's 409 is cancellation
  crossing a process boundary; a ticker turns TTL expiry into live recovery.
- **What I built:** `POST /claim` (long-poll with `ReadyAt` parking at the
  one shared `Queue.Next` seam), `POST /heartbeat`, `POST /complete`; store
  `Claim`/`Touch`/`Finish`/`Expire`/`CancelLease` with `ErrLeaseLost`; a
  fleet-gated sweeper behind `-lease-ttl`; the fleet on its own
  `-fleet-addr` listener; and `forge worker`, a stateless client that runs
  one attempt per claim through the sandbox. The loopback capstone
  (`BenchmarkFleetRoundTrip`) puts the whole claim → run → heartbeat →
  complete round trip at ~7.1ms/op and 5 928 allocs/op, store writes
  included.
- **What surprised me:** the cancelled-record poison loop. If an aborted
  claim re-pushed whatever it had popped, a record cancelled while queued
  would be popped, refused by `Claim` with a transition error, re-pushed,
  popped again — a hot loop nothing would catch unless a test asserted the
  depth stays zero. The fix is doctrine, not cleverness: re-push only when
  a fresh `Get` still says pending, because a cancelled record must never
  return to the queue. Second surprise: the fence error in `/complete` must
  NOT release resources — by then the lease may belong to a new owner, and
  capacity is matched by token, not by record ID. Third surprise, found by
  review after the tag: reading a status and then acting on it are two separate
  lock acquisitions. `Cancel` read `pending`, called `CancelLease` a moment
  later, and a fleet claim won the record in between, taking its capacity with
  an owner that would never release it. The fix is cheap because `Release` is
  idempotent: release after every successful `CancelLease`, and the genuinely
  pending case releases nothing.
- **Idiom worth remembering:** delete-then-call for exactly-once release.
  `Release` deletes the held entry under the mutex, then calls the release
  closure outside it, so concurrent releases cannot double-release or hold
  the lock across a closure, and a stale completion releasing nothing is a
  no-op instead of a bug.
- **Next time:** say the honest omissions out loud: no multi-writer store
  (several servers over one file), no queue persistence (`jobs.json` holds
  records, the queue does not), no fleet auth or TLS. A server restart also
  forgets the held-resources map — a bounded oversubscription window until
  in-flight leases expire — while the persisted token keeps remote leases
  valid across the restart.
