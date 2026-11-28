# Forge

A job-execution engine built one Go version at a time — learning the language
by building it. Each version (V0 → V11) introduces one set of core Go
concepts: structs and interfaces, then HTTP, channels, `sync`, `context`,
`container/heap`, `os/exec`, `slog`, pprof, and beyond.

**Status:** V0–V11 are done, tagged `v0`–`v11`. The ladder is complete.

## Quick start

Requires Go 1.22+.

```sh
go build ./cmd/forge
./forge echo hello        # -> hello, exit 0
./forge sh -c 'exit 3'    # -> error on stderr, exit 3
```

`forge` propagates the executed command's own exit code, so it composes like
any other Unix tool. Called with no arguments it prints usage and exits 2.

### As a server (V1)

```sh
go build ./cmd/forge
./forge serve -addr :8080 -data ./data -workers 4 \
  -max-attempts 3 -retry-backoff 100ms -job-timeout 30s \
  -heartbeat-interval 1s -resources gpu=2,db=4 \
  -log-format text -log-level info -debug-addr 127.0.0.1:9090
```

`-debug-addr` is optional and off by default. When set, it serves
`/debug/vars` (metrics) and `/debug/pprof/` on that address only — never on
the job API port.

```sh
curl -X POST localhost:8080/jobs -d '{"command": ["echo", "hello"]}'   # 202 + pending record
curl -X POST localhost:8080/jobs \
  -H 'Idempotency-Key: order-42' \
  -d '{"command": ["echo", "hello"]}'       # 202; retry the same key -> 200, same id
curl localhost:8080/jobs/<id>                                          # 200 + record (poll for final status)
curl -X DELETE localhost:8080/jobs/<id>                                # 202: cancel queued or running
curl -X POST localhost:8080/jobs \
  -d '{"command": ["train"], "priority": "high", "resources": ["gpu"]}'  # 202; refused 400 if not runnable here
```

Jobs run asynchronously (V2): the POST returns 202 with a `pending` record
as soon as it is queued, and `GET` shows the record moving
`pending → running → succeeded|failed|cancelled` as a worker runs it. As of V3
a pool of worker goroutines (`-workers`, default 4) drains the queue
concurrently, so a slow job no longer blocks the ones behind it. As of V4 a
failed attempt is retried with exponential backoff up to `-max-attempts`, every
job runs under `-job-timeout`, and `DELETE` cancels a queued or running job.
As of V5 a running job refreshes `last_heartbeat` every `-heartbeat-interval`,
and a restart repairs what the previous process left behind: interrupted jobs
are requeued (spending the attempt they had started), leftover pending jobs run
again, and a job that has exhausted its budget is failed instead of
crash-looping. Recovery is at-least-once — a job interrupted after its side
effect can run again. As of V6 a submission may carry an `Idempotency-Key`:
a retry with the same key returns the original job (200) instead of creating a
second one, so creation is at-most-once per key while execution stays
at-least-once. As of V7 a submission may name a `priority` (`low`, `normal`,
`high`, `critical`) and the `resources` it needs; the queue serves the highest
priority first, and a job holds every resource it named for as long as it runs.
The server refuses a claim it cannot run — an unconfigured resource is a 400,
not a job that waits forever. As of V9 the server emits structured events
(`-log-format text|json`, `-log-level`), counts submissions, attempts,
outcomes, retries and attempt durations, and exposes queue depth and running
jobs as gauges. Every submitted job is persisted to `<data>/jobs.json`.

Run the tests:

```sh
go test ./... -race
```

## How it works (V0)

V0 is deliberately single-process and synchronous — no concurrency, no
persistence, no HTTP. Data flows one way:

```
args ──▶ cmd/forge ──▶ job.Job ──▶ executor.Executor ──▶ Result + error
         (builds a        (validates     (runs it via os/exec,
          Job, prints      its fields)    captures stdout/exit)
          the result)
```

- [`internal/job`](internal/job) — the `Job` struct, a `Status` enum, and
  validation that returns wrapped errors (`fmt.Errorf` with `%w`).
- [`internal/executor`](internal/executor) — `Executor.Run` executes a job's
  command with `os/exec`, distinguishing "failed to start" from "exited
  non-zero".
- [`cmd/forge`](cmd/forge) — a testable CLI entrypoint: `main` only calls
  `os.Exit`, everything else lives in `run(args, stdout, stderr)`.

## How it works (V1)

`forge serve` adds an HTTP face and a memory. `POST /jobs` decodes the
command, runs it **synchronously** (the request blocks — there is no queue
yet, and V2's whole point is that this stops being true), persists a
`Record`, and answers 201; `GET /jobs/{id}` reads it back:

```
POST /jobs ──▶ api.Server ──▶ executor.Runner ──▶ store.Save ──▶ 201 + Record
GET /jobs/{id} ──────────────▶ store.Get ──────────────────────▶ 200 / 404
```

- [`internal/store`](internal/store) — one JSON file, atomic writes
  (temp file + `os.Rename`), a mutex because `net/http` serves each
  request on its own goroutine.
- [`internal/api`](internal/api) — handlers on Go 1.22's method+pattern
  mux; errors are always JSON (`{"error": "…"}`).

## How it works (V2)

V2 moves execution off the request path. The API's only job is to persist
and enqueue; one worker goroutine drains the queue:

```
POST /jobs ──▶ api.Server ──▶ store.Save (pending) ──▶ queue.Enqueue ──▶ 202
                                    ▲                       │
                 worker goroutine: running ─▶ Runner ─▶ final Save
                                    └──── queue.Run(ctx, handler)
```

- [`internal/queue`](internal/queue) — a buffered channel (capacity 64) and
  a one-goroutine `select` loop; a full queue blocks the sender
  (backpressure), and cancellation ends the loop without a shutdown
  deadlock.

## How it works (V3)

V3 turns that one worker into a pool. `-workers N` starts `N` goroutines
that all receive from the same channel: a Go channel hands each record to
exactly one receiver, so the workers compete for jobs with no extra lock.
`sync.WaitGroup` makes `Run` block until the last in-flight worker finishes,
so Ctrl-C still lets running jobs complete:

```
POST /jobs ──▶ api.Server ──▶ queue.Enqueue ──▶ ┌─ worker 1 ─┐
                                               ├─ worker 2 ─┤──▶ handler
                                               └─ worker N ─┘
                 queue.Run(ctx, workers, handler) ──▶ wg.Wait() on shutdown
```

- [`internal/queue`](internal/queue) — `Run(ctx, workers, handler)` fans out
  `N` goroutines over the channel and joins them with a `sync.WaitGroup`.
- [`cmd/forge`](cmd/forge) — `serve -workers N` (default 4); the job handler
  serializes its `stderr` error writes so concurrent workers stay `-race`
  clean (the handler itself moved to `internal/worker` in V4).

## How it works (V4)

V4 gives each job a lifetime. A failed attempt is retried with exponential
backoff until `-max-attempts`; every job runs under `-job-timeout`; and
`DELETE /jobs/{id}` stops a job — running or still queued:

```
POST /jobs ──▶ queue ──▶ worker.Handle ──▶ executor.Run(ctx, job)
                              │                  │
                              │        exec.CommandContext kills on cancel
                              │
                 registry: running[id] = cancel func
                           cancelled[id] = tombstone (still in channel)
```

- [`internal/worker`](internal/worker) — claim/cancel registry, retry loop,
  `time.NewTimer` backoff that wakes on cancellation.
- [`internal/executor`](internal/executor) — takes a `context.Context` and
  wraps `ctx.Err()` so `errors.Is(err, context.Canceled)` works.
- [`internal/api`](internal/api) — `DELETE /jobs/{id}` answers 202 (409 if the
  job already ended); cancellation is asynchronous, so poll `GET`.

## How it works (V5)

V5 gives the process a memory. The store is the source of truth across a
restart, so `forge serve` starts by reconciling it with reality:

```
                 startup
                    │
        recovery.Recover(store)
                    │
   pending ─────────┼──▶ requeue
   running, budget ─┼──▶ pending + interruption note ──▶ requeue
   running, spent ──┼──▶ failed
   terminal ────────┴──▶ untouched
                    │
              start worker pool, then enqueue the recovered records
```

- [`internal/recovery`](internal/recovery) — the startup table above. A
  `running` record is an orphan by definition: this process just started and
  is the only one allowed to run jobs. Attempts are persisted, so a crash
  costs one attempt and a job that kills the process ends `failed` instead of
  looping forever.
- [`internal/store`](internal/store) — `LastHeartbeat *time.Time` (nil means
  "never ran"; JSON omits it), `Heartbeat(id, at)` as the single writer, and
  `List()` for a deterministic snapshot. `Save` never writes a stored
  heartbeat, so a worker's whole-record save can never rewind liveness.
- [`internal/worker`](internal/worker) — a `time.Ticker` goroutine refreshes
  liveness while an attempt runs; it is stopped and joined before the final
  save, so no tick can land after the terminal status.
- [`internal/job`](internal/job) — `Status.CanTransition` is an explicit
  transition table, and `store.Save` rejects anything it does not allow,
  including the recovery-only `running → pending` edge.

## How it works (V6)

A submission carries an optional key, and the store — not the handler — decides
whether it is new:

```
POST /jobs  Idempotency-Key: order-42
      │
      ├── key > 255 bytes ──────────────▶ 400, nothing stored
      ├── bad body / bad command ────────▶ 400, key never bound
      │
   store.Create(record)  ── one lock: read → derive key→id → maybe write
      │
      ├── key is new ────────────────────▶ 202 + record, enqueue
      └── key already names a record
              ├── same command ──────────▶ 200 + stored record, NO enqueue
              └── different command ─────▶ 409, stored job untouched
```

- [`internal/store`](internal/store) — `Record.IdempotencyKey` (opaque bytes,
  omitted from JSON when absent) and `Create`, the admission path. The key → id
  index is derived from the loaded records inside the existing mutex and is
  never persisted, so `jobs.json` stays one atomic write. `Save` never writes
  the key, exactly as it never writes `LastHeartbeat`: whole-record saves from
  the worker cannot erase identity.
- [`internal/api`](internal/api) — reads the header, validates *before*
  admitting (a rejected body does not burn its key), and owns the 409 policy.
  A replay returns before `Enqueue`: double execution is worse than a stall,
  and V5's startup recovery repairs a record that was persisted but never
  queued.
- Keys never expire and are never normalized. The CLI and `DELETE` are
  unchanged.

The guarantee is split by boundary, and V6 only claims the first one:

| | Guarantee |
|---|---|
| **Creation** (V6) | at-most-once per key: one key, one record, one enqueue |
| **Execution** (V5) | at-least-once: an interrupted attempt runs again |

## How it works (V7)

V6's FIFO channel cannot reorder, so V7 replaces the container and keeps the
channel only as a signal:

```
POST /jobs {"priority":"high","resources":["gpu"]}
      │
      ├── unknown / duplicate / >8 resource, unknown priority ──▶ 400, stores nothing
      │
   Enqueue ──▶ slots (64 tokens) ──▶ pendingHeap
                                        │ Less: priority ↓, then seq ↑
                    worker ──▶ pop best ◀┘
                       │
                resource.Acquire(ctx, names)   one token per name, sorted
                       │                       (same order everywhere: no circular wait)
                       ▼
                 attempt loop — retries reuse the same token
```

- [`internal/queue`](internal/queue) — `pendingHeap` implements
  `container/heap.Interface`. `Less` is the policy, and `container/heap` is a
  **min**-heap, so a higher priority compares with `>`. The heap is not stable,
  so each record carries a sequence number assigned at `Enqueue`: without it,
  FIFO within a priority would only be accidentally true. `notify` (capacity 1)
  is a wakeup, not a job: it merges duplicate signals, and a pop re-signals if
  it left work behind. `slots` is the V2 backpressure contract kept intact — a
  full queue still blocks the sender — and pops a token back.
- [`internal/resource`](internal/resource) — one buffered channel per named
  resource: a Go channel used as a counting semaphore. Names are acquired in
  sorted order, so two workers claiming `[db, gpu]` and `[gpu, db]` cannot
  deadlock, and a cancellation releases every unit already held.
- [`internal/worker`](internal/worker) — `Acquirer` is the consumer-defined
  interface (the worker asks for capacity; it does not know a pool exists).
  Acquisition happens before the retry loop, so a retrying job keeps its units
  and never loses them to another job mid-run.
- [`internal/api`](internal/api) — admission refuses what the server cannot
  run, *before* a record exists. A replayed `Idempotency-Key` compares the whole
  intent (command, priority, resources), not just the command.
- [`cmd/forge`](cmd/forge) — `-resources gpu=2,db=4`; a malformed spec is a
  startup error, because a typo'd capacity must never silently mean "no limit".

Known limit: a job waiting for capacity holds a worker, so one oversubscribed
resource can stall unrelated jobs behind it. There is no preemption and no
aging, so a stream of `critical` jobs can starve `low` ones. Capacity is
per-process, which V11 has to change.

## How it works (V8)

V8 gives every job a room of its own instead of running it inside forge's
working directory and environment. Each run starts with a fresh
`os.MkdirTemp` directory (pattern `forge-job-`; the name never derives from
the job id) as the child's cwd, deleted once `Wait` returns — retries get a
new one per attempt — and the child's environment is *replaced* wholesale:
`cmd.Env` is the whole list, so the child sees forge's `PATH` and nothing
else. Because a job that spawns children would otherwise outlive its kill,
the child leads its own process group (`Setpgid`) and cancellation sends
`SIGKILL` to the whole group (`syscall.Kill(-pid)`), so grandchildren of a
shell die with the job. Captured output is pipes, and a process that escaped
the group can hold them open after the child is gone; `cmd.WaitDelay` (one
second) makes `os/exec` cut those streams so `Run` returns instead of
hanging — and a job that exits 0 while a background child keeps the pipe open
fails with `exec.ErrWaitDelay` rather than blocking forever. The honest
limit: this is a clean room, not a jail. No namespaces, cgroups, or chroot —
a job can still write anywhere the forge user may write. `Setpgid` and
negative pids are Unix-only, and V8 says so.

## How it works (V9)

V9 makes the running process explain itself. One logger is built at the
edge from flags and passed down; one metrics instance is owned by `serve`
and shared by the API and the worker:

```
runServe
  ├─ newLogger(-log-format, -log-level) ──▶ worker (With("job", id))
  │                                       └▶ api (request middleware)
  ├─ metrics.New() ──▶ counters / duration / gauges
  │        └─ /debug/vars  (only on -debug-addr)
  └─ /debug/pprof/        (only on -debug-addr)
```

- [`internal/metrics`](internal/metrics) — a per-instance `expvar.Map`, not
  the global registry: `expvar.Publish` panics if a name is registered twice,
  and tests start `serve` many times in one process. Counters are stored
  values updated with `Map.Add`; gauges are `expvar.Func`s evaluated at
  scrape time, which is how `queue_depth` and `jobs_running` stay current.
  The duration summary is a mutex-guarded triple behind one key, because
  `expvar.Int` cannot describe a composite value.
- [`internal/worker`](internal/worker) — a `With("job", id)` child logger
  reports started/succeeded/retrying/failed/cancelled with attempt and
  duration fields. Job stdout/stderr never reaches a log. The V3 mutex around
  `stderr` is gone: a `slog.Handler` is safe for concurrent use and serializes
  its own writes.
- [`internal/api`](internal/api) — a request-logging middleware wraps the mux.
  `statusWriter` records the first `WriteHeader` (and infers 200 from `Write`),
  so a 500 logs at `WARN` and everything else at `INFO`. `jobs_submitted`
  counts only the 202 path: replays and 503s return before the increment.
- [`cmd/forge`](cmd/forge) — `-log-format`/`-log-level`, and an opt-in
  `-debug-addr`. The debug server is a second `http.Server` with an explicit
  pprof handler set; it is bound before the worker pool starts and shut down
  with the API. A bind failure exits before any job runs.

Honest limits: metrics are per-process and disappear on restart, the debug
listener has no authentication or TLS (bind it to localhost or a trusted
network), and pprof is exposed, not interpreted — profiling-driven work is
V10.

## How it works (V10)

V10 makes performance measurable, then moves one measured number:

```sh
make bench                 # testing.B suites: queue, store, API, worker, pipeline (jobs/sec)
make profile               # -cpuprofile/-memprofile per suite, then `go tool pprof`
scripts/profile-live.sh    # forge serve + bounded load + a 30s pprof capture
```

The profile convicted the store: every operation loaded and rewrote the whole
`jobs.json` (`load` 47%, `writeLocked` 46% of store CPU). The one
optimization: `store.New` reads the file once and the in-memory map is
authoritative from then on; every mutation still marshals the whole view and
atomically renames it. That removed the per-operation read+unmarshal —
`BenchmarkSave` at n=1000 went 7.27ms → 3.69ms/op and 14 079 → 4 020
allocs/op — while the write half, the key-index scan in `Create`, and the
one-file database stay as V1–V6 built them.

Pinned contract: a running instance is the owner and does not observe
external post-construction edits to the file (two-instance sequential use
and restart replay still work). Cross-instance visibility and ownership are
V11's question, not a V10 promise.

Benchmarks are measurements, not behavior tests: they live beside the tests,
skip under `go test ./... -race`, and reproduce with `make bench`.

## How it works (V11)

V11 moves execution off the owning process while keeping one owner of truth:

```sh
./forge serve -addr :8080 -data ./data -fleet-addr 127.0.0.1:9091 -lease-ttl 10s
./forge worker -server http://127.0.0.1:9091 -id w1 -take 2 \
  -job-timeout 30s -heartbeat 1s
```

`-fleet-addr` is off by default. When set, the server hosts three endpoints
on their own listener — never on the job API port:

- `POST /claim?wait=1s` — long-polls the queue, takes the record's resources
  from the server's pool, claims it in the store (attempts++, `running`,
  `lease_token`++, `lease_owner`), and answers with the record and its token.
  `ready_at` parking happens at the shared queue seam, so a local pool
  worker cannot bypass backoff either.
- `POST /heartbeat` — `{id, token}`; the server stamps its own clock, so
  worker clock skew cannot corrupt a lease.
- `POST /complete` — `{id, token, exit_code, stdout, stderr, error}`; the
  server adjudicates the persisted retry budget and schedules `ready_at`
  with the same doubling backoff the in-process worker used.

Workers run one attempt per claim through the V8 sandbox, honor
`-job-timeout`, heartbeat every `-heartbeat`, and kill the attempt when the
server answers 409: the lease was expired or cancelled. The server sweeps
once per `-lease-ttl`/2: a running record silent for `-lease-ttl` is expired
— token bumped, owner cleared, requeued with backoff, or failed when its
budget is spent — so a dead worker's job runs again and the zombie's late
writes die at the fence.

Pinned semantics: at-least-once delivery, fenced by the token; the server is
the only writer of `jobs.json` (V10's pin, now enforced rather than assumed);
the local pool and the fleet drain the same queue; lease fields are
omitempty, so pre-V11 files load byte-identically. A multi-writer store —
several servers sharing one file — is deliberately not V11. The fleet port
has no authentication or TLS: bind it to a trusted network. Keep
`-lease-ttl` at three times or more of every worker's heartbeat.

## The ladder

| Ver | Theme                          | Go concepts introduced                          | Status |
|-----|--------------------------------|--------------------------------------------------|--------|
| V0  | Single-process executor        | structs, interfaces, error handling, `testing`   | ✅     |
| V1  | API + persistent jobs          | `net/http`, handlers, JSON, file/SQL persistence | ✅     |
| V2  | Queue + worker                 | channels, goroutines, basic worker loop          | ✅     |
| V3  | Concurrent workers             | `sync`, `WaitGroup`, worker pool, race detector  | ✅     |
| V4  | Retries + cancellation         | `context`, timers, backoff, `defer`              | ✅     |
| V5  | Heartbeats + failure recovery  | tickers, timeouts, state machines                | ✅     |
| V6  | Idempotency                    | maps, keys, dedupe, atomicity                    | ✅     |
| V7  | Priority/resource scheduling   | `container/heap`, semaphores, interfaces         | ✅     |
| V8  | Sandboxed execution            | `os/exec`, processes, signals, filesystem        | ✅     |
| V9  | Observability                  | `slog`, `expvar`, `pprof`, metrics               | ✅     |
| V10 | Load testing + profiling       | `testing.B`, pprof, escape analysis              | ✅     |
| V11 | Horizontal scaling             | distributed state, coordination                  | ✅     |

Versions are built strictly in order — no concept is pulled forward from a
later rung.

## Known gaps and deferred work

Deliberately out of scope, recorded so they read as decisions:

- **Multi-writer store.** One server owns `jobs.json`; several servers over one
  file need a new persistence design, not flags.
- **Queue persistence.** Records live in `jobs.json`; the pending queue is
  in-memory and rebuilt by startup recovery.
- **Fleet authentication/TLS.** The fleet port trusts its network; bind it
  accordingly.
- **Restart-safe resource ownership.** The held-resources map is in-memory, so
  a restart can temporarily oversubscribe resources while old attempts keep
  renewing; the window ends when those attempts finish, time out, or their
  leases expire.

Small fixes deferred from review:

- `handleClaim` answers 500 when the claimer disconnects during resource
  acquisition, where the long-poll contract wants a 204.
- A non-positive `wait` value is not rejected.
- `hold` has no defensive double-claim guard (unreachable while `Claim`
  requires a pending record).
- V10 benches: the worker bench asserts only the last job, `make bench` does
  not pin `-p=1`, and `scripts/profile-live.sh` uses `mktemp -u`.

## Project layout

```
Forge/
├── AGENTS.md              # rules for how this repo is built (TDD, the ladder)
├── go.mod                 # module github.com/Dushmilan/Forge
├── Makefile               # test / bench / profile (V10)
├── cmd/forge/main.go      # CLI + `forge serve` + `forge worker` front end
├── internal/
│   ├── job/               # Job, Status, validation, JSON marshaling
│   ├── executor/          # synchronous command execution
│   ├── store/             # JSON file persistence (V1); snapshot owner (V10)
│   ├── queue/             # channel + worker loop (V2)
│   ├── worker/            # retries, backoff, timeouts, cancellation (V4)
│   ├── recovery/          # startup reconciliation of orphaned records (V5)
│   ├── resource/          # named capacity as counting semaphores (V7)
│   ├── metrics/           # counters, gauges, duration summary (V9)
│   ├── fleet/             # claim/heartbeat/complete over HTTP; worker client (V11)
│   └── api/               # HTTP handlers (V1, async since V2)
├── scripts/
│   └── profile-live.sh    # live pprof capture under load (V10)
├── profiles/              # captured profiles, gitignored (V10)
└── docs/
    ├── LEARNING.md        # one entry per version: what Go concept clicked
    └── versions/V0.md …   # spec for each version
```

## Learn more

- [`docs/LEARNING.md`](docs/LEARNING.md) — the learning log: what each version
  taught, in the author's words.
- [`docs/versions/`](docs/versions) — the spec for each version (concept,
  deliverables, test checklist, out of scope).
- [`AGENTS.md`](AGENTS.md) — the development process: vertical slices, TDD,
  and the definition of done for every version.
