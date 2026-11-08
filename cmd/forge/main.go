// Command forge is the Forge command-line front end. In V0 it runs exactly one
// job, given on the command line, and exits.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Dushmilan/Forge/internal/api"
	"github.com/Dushmilan/Forge/internal/executor"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/metrics"
	"github.com/Dushmilan/Forge/internal/queue"
	"github.com/Dushmilan/Forge/internal/recovery"
	"github.com/Dushmilan/Forge/internal/resource"
	"github.com/Dushmilan/Forge/internal/store"
	"github.com/Dushmilan/Forge/internal/worker"
)

func main() {
	/**
	main is the only place allowed to call os.Exit; everything testable lives
	in run, which returns the exit code instead.
	**/
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

/*
run builds a Job from the command-line arguments, executes it, writes the
captured output, and returns the process exit code. Taking io.Writer instead
of *os.File is another implicit interface: os.Stdout and a bytes.Buffer both
satisfy io.Writer, so tests can capture output without touching the real
terminal.
*/
func run(args []string, stdout, stderr io.Writer) int {
	/*
		The serve subcommand is recognized by name BEFORE the args are
		treated as a job command, so `forge serve` starts a server instead of
		trying to execute a program named "serve".
	*/
	if len(args) > 0 && args[0] == "serve" {
		/*
			signal.NotifyContext translates OS signals (Ctrl-C, SIGTERM) into
			ctx cancellation — context is the one knob every blocking call in
			Go already understands.
		*/
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop() // stop deregisters the signal handlers on the way out
		return runServe(ctx, args[1:], stdout, stderr)
	}

	if len(args) == 0 {
		fmt.Fprintln(stderr, "usage: forge <command> [args...]")
		return 2
	}

	j := job.Job{ID: "cli", Command: args}

	var e executor.Executor
	res, err := e.Run(context.Background(), j)
	if err != nil {
		fmt.Fprintf(stderr, "forge: %v\n", err)
		// Propagate the command's own exit code when it ran and failed, so
		// callers can compose Forge like any other Unix tool. Fall back to 1
		// when the process never started (no exit code to report).
		if res.ExitCode != 0 {
			return res.ExitCode
		}
		return 1
	}

	fmt.Fprint(stdout, res.Stdout)
	return 0
}

// runServe parses serve flags, wires store + API into an http.Server, and
// serves until ctx is cancelled. It returns an exit code rather than
// calling os.Exit, keeping main the only place that terminates the process
// — the same discipline as run.
func runServe(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	// A FlagSet (not the global flag.CommandLine) means serve's flags are
	// parsed in isolation and testable — the global one would panic on a
	// second Parse.
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", ":8080", "address to listen on")
	data := fs.String("data", "data", "directory holding jobs.json")
	workers := fs.Int("workers", 4, "number of worker goroutines")
	maxAttempts := fs.Int("max-attempts", 3, "attempts per job")
	retryBackoff := fs.Duration("retry-backoff", 100*time.Millisecond, "first retry delay (doubles per attempt)")
	jobTimeout := fs.Duration("job-timeout", 30*time.Second, "per-job deadline")
	heartbeatInterval := fs.Duration("heartbeat-interval", time.Second, "how often a running job refreshes its heartbeat")
	resources := fs.String("resources", "", "resource capacities, e.g. gpu=2,db=4")
	logFormat := fs.String("log-format", "text", "log format: text or json")
	logLevel := fs.String("log-level", "info", "log level: debug, info, warn, error")
	debugAddr := fs.String("debug-addr", "", "address for /debug/vars and /debug/pprof (empty disables)")
	if err := fs.Parse(args); err != nil {
		return 2 // flag misuse is a usage error, like no-args in run
	}
	/*
		The logger is built before any validation runs: a bad flag value is
		still an event, and it must come out in the format and at the
		threshold the operator asked for. slog.Handler owns encoding and
		filtering, so every call site below only supplies fields — that is
		what makes -log-format a one-line decision at the edge.
	*/
	log, err := newLogger(stderr, *logFormat, *logLevel)
	if err != nil {
		fmt.Fprintf(stderr, "forge: %v\n", err)
		return 2 // no logger exists yet to report its own construction failure
	}
	caps, err := parseResources(*resources)
	if err != nil {
		log.Error("invalid -resources", "error", err)
		return 2 // a typo'd capacity must not become "no limits"
	}
	if *workers < 1 {
		log.Error("-workers must be >= 1")
		return 2 // a pool of zero would accept 202s and never run them
	}
	if *maxAttempts < 1 {
		log.Error("-max-attempts must be >= 1")
		return 2 // zero attempts would accept jobs and never run them
	}
	if *retryBackoff <= 0 {
		log.Error("-retry-backoff must be > 0")
		return 2 // a non-positive timer fires immediately: a hot retry loop
	}
	if *jobTimeout <= 0 {
		log.Error("-job-timeout must be > 0")
		return 2 // every job would be cancelled the moment it starts
	}
	if *heartbeatInterval <= 0 {
		log.Error("-heartbeat-interval must be > 0")
		return 2 // time.NewTicker panics on a non-positive interval
	}

	var e executor.Executor
	st := store.New(*data)
	q := queue.New()
	met := metrics.New()
	pool := resource.New(caps)
	w := worker.New(st, e, worker.Config{
		MaxAttempts: *maxAttempts,
		Backoff:     *retryBackoff,
		Timeout:     *jobTimeout,
		Heartbeat:   *heartbeatInterval,
	}, pool, log, met)
	/*
		Gauges are functions, not stored values: each scrape asks "how many
		now?", which is why SetGauges takes closures rather than numbers.
		The int → int64 conversions keep the metrics package free of imports
		from queue and worker.
	*/
	met.SetGauges(
		func() int64 { return int64(q.Depth()) },
		func() int64 { return int64(w.Running()) },
	)
	/*
		Recover before any worker exists: the repair must be the only writer
		while it runs, and the queue must never see a half-repaired record.
		Binding the listener comes next, before the pool: a serve that cannot
		bind must fail before a recovered command has a side effect. Starting
		the pool before enqueuing is the last ordering rule — a recovery set
		larger than the queue's 64-slot buffer would otherwise block the
		startup goroutine forever with no receiver.
	*/
	requeue, err := recovery.Recover(st, recovery.Config{MaxAttempts: *maxAttempts})
	if err != nil {
		log.Error("recovery failed", "error", err)
		return 1 // serving on a store we could not repair would hide the problem
	}
	srv := &http.Server{
		Addr:    *addr,
		Handler: api.New(ctx, q, st, w, pool, log, met).Handler(),
	}

	// Listen ourselves instead of srv.ListenAndServe() so we can print the
	// REAL address: with -addr ":0" the OS picked an ephemeral port that
	// only the listener knows.
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Error("listen failed", "error", err)
		return 1
	}
	/*
		The debug surface is a separate trust boundary with its own listener
		and its own http.Server. It binds here, before any worker starts, so
		a port collision is a clean startup failure instead of a running
		system that silently lost its metrics. It is never added to the API
		mux: submission traffic must not reach pprof.
	*/
	var adminSrv *http.Server
	var adminLn net.Listener
	if *debugAddr != "" {
		adminLn, err = net.Listen("tcp", *debugAddr)
		if err != nil {
			log.Error("debug listen failed", "error", err)
			_ = ln.Close() // the API listener is already open; do not leak it
			return 1
		}
		adminMux := http.NewServeMux()
		adminMux.Handle("/debug/vars", met.Handler())
		/*
			pprof is a handler set, not a magic endpoint. Importing
			net/http/pprof also registers these on http.DefaultServeMux as a
			side effect; this process never serves that global mux, so the
			handlers are wired explicitly here.
		*/
		adminMux.HandleFunc("/debug/pprof/", pprof.Index)
		adminMux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		adminMux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		adminMux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		adminMux.HandleFunc("/debug/pprof/trace", pprof.Trace)
		adminSrv = &http.Server{Handler: adminMux}
	}
	/*
		One context governs server AND worker pool: the same signal that
		stops accepting requests also stops every worker loop. Queue.Run
		waits on its internal WaitGroup until all in-flight jobs finish, so
		closing workerDone guarantees the whole pool has joined.
	*/
	workerDone := make(chan struct{})
	go func() {
		q.Run(ctx, *workers, w.Handle)
		close(workerDone) // closing (not just returning) lets the shutdown path JOIN
	}()
	if len(requeue) > 0 {
		log.Info("recovered jobs", "count", len(requeue))
		for _, rec := range requeue {
			if err := q.Enqueue(ctx, rec); err != nil {
				log.Error("requeue failed", "job", rec.ID, "error", err)
			}
		}
	}
	fmt.Fprintf(stdout, "listening on %s\n", ln.Addr())
	if adminLn != nil {
		fmt.Fprintf(stdout, "debug listening on %s\n", adminLn.Addr())
	}

	/*
		Two servers, two Serve loops, one lifecycle: each gets a Shutdown and
		a join on the same ctx.Done path below. adminDone is closed even when
		the debug listener is disabled, so shutdown has a single shape.
	*/
	adminDone := make(chan struct{})
	if adminSrv != nil {
		go func() {
			defer close(adminDone)
			if err := adminSrv.Serve(adminLn); err != nil &&
				!errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
				log.Error("debug serve failed", "error", err)
			}
		}()
	} else {
		close(adminDone)
	}

	// Serve in a goroutine; the main goroutine selects between the two
	// outcomes. This goroutine exists to bridge ctx → Shutdown, not to run
	// jobs — running them is the worker pool started above.
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	select {
	case <-ctx.Done():
		/*
			Two servers, two budgets: a debug request can outlive its own
			shutdown without spending the job API's drain time.
		*/
		shutdownServers(srv, adminSrv, 5*time.Second, 2*time.Second)
		<-adminDone
		// Belt and braces: if Shutdown raced ahead of Serve registering the
		// listener, closing it ourselves still guarantees Serve returns.
		// net.ErrClosed (from that close) and http.ErrServerClosed (from
		// Shutdown) both mean "we meant to stop" — not a failure.
		_ = ln.Close()
		<-serveErr // join: don't return until the serving goroutine has
		/*
			Restore default signal handling BEFORE joining the worker: the
			join below can take as long as the in-flight job runs, and the
			user must still be able to force-quit with a second Ctrl-C.
			(Not unit-tested: signal.Reset's effect is "kill the process",
			which no in-process test can observe without dying.)
		*/
		signal.Reset(os.Interrupt, syscall.SIGTERM)
		/*
			Join the worker pool. The spec's shutdown contract — every
			running job COMPLETES before we return — is only true because we
			wait here: main calls os.Exit right after runServe, which would
			kill the workers mid-handler. Queue.Run returns only after its
			WaitGroup says every in-flight worker has finished, so this
			channel is that guarantee.
		*/
		<-workerDone
		return 0
	case err := <-serveErr:
		if adminSrv != nil {
			_ = adminSrv.Close()
		}
		<-adminDone
		if err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			log.Error("serve failed", "error", err)
			return 1
		}
		return 0
	}
}

/*
shutdownServers drains the debug server first, then the job API, each with its
own deadline. One shared context let a 30s CPU profile consume the whole API
budget; the diagnostic surface must never delay real request draining.
*/
func shutdownServers(apiSrv, adminSrv *http.Server, apiTimeout, adminTimeout time.Duration) {
	if adminSrv != nil {
		adminCtx, cancelAdmin := context.WithTimeout(context.Background(), adminTimeout)
		_ = adminSrv.Shutdown(adminCtx)
		cancelAdmin()
	}
	apiCtx, cancelAPI := context.WithTimeout(context.Background(), apiTimeout)
	defer cancelAPI()
	_ = apiSrv.Shutdown(apiCtx)
}

/*
newLogger is the only place a slog.Handler is chosen. Logger values are cheap
copies of a handler; constructing one per process at the edge keeps format and
level policy out of every package that logs.
*/
func newLogger(w io.Writer, format, level string) (*slog.Logger, error) {
	lvl, err := parseLevel(level)
	if err != nil {
		return nil, err
	}
	opts := &slog.HandlerOptions{Level: lvl}
	switch format {
	case "text":
		return slog.New(slog.NewTextHandler(w, opts)), nil
	case "json":
		return slog.New(slog.NewJSONHandler(w, opts)), nil
	default:
		return nil, fmt.Errorf("unknown log format %q (want text or json)", format)
	}
}

// parseLevel maps the CLI's four names onto slog's ordered levels. An unknown
// name is an error rather than a silent default: a typo must not quietly hide
// debug lines an operator expected.
func parseLevel(s string) (slog.Level, error) {
	switch s {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("unknown log level %q (want debug, info, warn, error)", s)
	}
}

// parseResources turns "gpu=2,db=4" into a capacity map for resource.New.
// It returns nil for the empty spec so the unconfigured server is the plain
// no-resources case: a non-nil empty map would be a different value for the
// same meaning. Every entry is validated here, at startup, because a worker
// can only ever wait for capacity that exists — a typo'd name or a zero
// capacity discovered at request time would block a job that can never run.
func parseResources(spec string) (map[string]int, error) {
	if spec == "" {
		return nil, nil
	}
	caps := make(map[string]int)
	for _, entry := range strings.Split(spec, ",") {
		name, val, ok := strings.Cut(entry, "=")
		if !ok {
			return nil, fmt.Errorf("entry %q is not name=count", entry)
		}
		if name == "" {
			return nil, fmt.Errorf("entry %q has an empty resource name", entry)
		}
		if _, dup := caps[name]; dup {
			return nil, fmt.Errorf("resource %q is listed twice", name)
		}
		n, err := strconv.Atoi(val)
		if err != nil {
			return nil, fmt.Errorf("resource %q: %q is not a number", name, val)
		}
		if n <= 0 {
			return nil, fmt.Errorf("resource %q: capacity %d must be > 0", name, n)
		}
		caps[name] = n
	}
	return caps, nil
}
