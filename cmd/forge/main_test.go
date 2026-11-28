package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Dushmilan/Forge/internal/executor"
	"github.com/Dushmilan/Forge/internal/fleet"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/metrics"
	"github.com/Dushmilan/Forge/internal/queue"
	"github.com/Dushmilan/Forge/internal/resource"
	"github.com/Dushmilan/Forge/internal/store"
	"github.com/Dushmilan/Forge/internal/worker"
)

// TestRunWithNoArgsPrintsUsage pins the CLI contract for a missing command:
// a usage line on stderr and the conventional exit code 2 (the shell's "misuse"
// code). Without an explicit branch this would fall through to validation and
// report exit 1, which connotes a runtime failure rather than bad input.
func TestRunWithNoArgsPrintsUsage(t *testing.T) {
	var stdout, stderr bytes.Buffer

	code := run(nil, &stdout, &stderr)

	if code != 2 {
		t.Errorf("run() = %d, want 2", code)
	}
	if stderr.Len() == 0 {
		t.Error("stderr is empty, want a usage message")
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty", stdout.String())
	}
}

// TestRunPropagatesCommandExitCode pins that the CLI reports the command's own
// exit code, not a generic 1. Tools compose by exit code, so "sh -c 'exit 3'"
// must yield 3.
func TestRunPropagatesCommandExitCode(t *testing.T) {
	var stdout, stderr bytes.Buffer

	code := run([]string{"sh", "-c", "exit 3"}, &stdout, &stderr)

	if code != 3 {
		t.Errorf("run() = %d, want 3", code)
	}
	if stderr.Len() == 0 {
		t.Error("stderr is empty, want failure detail")
	}
}

// TestRunExecutesCommand pins the CLI happy path. run() returns an exit code
// rather than calling os.Exit directly, which is what makes the command line
// testable: the test supplies a bytes.Buffer where main supplies os.Stdout.
func TestRunExecutesCommand(t *testing.T) {
	var stdout, stderr bytes.Buffer

	code := run([]string{"echo", "hello"}, &stdout, &stderr)

	if code != 0 {
		t.Fatalf("run() = %d, want 0 (stderr: %s)", code, stderr.String())
	}
	if got := strings.TrimSpace(stdout.String()); got != "hello" {
		t.Errorf("stdout = %q, want %q", got, "hello")
	}
}

// lineWriter collects Write output and emits each complete line on ch, so a
// test can wait for "listening on …" without sleeping: it blocks on a
// channel receive, which is synchronization, not polling.
type lineWriter struct {
	mu  sync.Mutex
	buf []byte
	ch  chan string
}

func newLineWriter() *lineWriter {
	return &lineWriter{ch: make(chan string, 8)}
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf = append(w.buf, p...)
	for {
		i := bytes.IndexByte(w.buf, '\n')
		if i < 0 {
			break
		}
		w.ch <- string(w.buf[:i])
		w.buf = w.buf[i+1:]
	}
	return len(p), nil
}

// TestRunServeServesThenShutsDown pins the whole serve lifecycle against
// Review Focus-style reality: it binds a real port (:0 = pick any free
// one), answers a real HTTP request, and exits 0 when ctx is cancelled —
// with no time.Sleep anywhere. Cancellation is the synchronization.
func TestRunServeServesThenShutsDown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	out := newLineWriter()
	code := make(chan int, 1)
	go func() {
		code <- runServe(ctx, []string{"-addr", "127.0.0.1:0", "-data", t.TempDir()}, out, io.Discard)
	}()

	// Block until the server announces its address — a channel receive, not
	// a sleep, so the test cannot flake on timing.
	var addr string
	select {
	case line := <-out.ch:
		addr = strings.TrimPrefix(line, "listening on ")
		if addr == line {
			t.Fatalf("unexpected startup line %q", line)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runServe never printed its listening address")
	}

	// A real request proves the API is wired into the server, not just
	// that a socket opened. 404 for a job nobody created.
	resp, err := http.Get("http://" + addr + "/jobs/ghost")
	if err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d, want 404", resp.StatusCode)
	}

	cancel()
	select {
	case c := <-code:
		if c != 0 {
			t.Errorf("runServe() = %d, want 0 on clean shutdown", c)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runServe did not shut down after cancel")
	}
}

// TestRunServeBadFlag pins that flag misuse exits 2 (usage), like the
// no-args CLI path — not 1, which means "something ran and failed".
func TestRunServeBadFlag(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := runServe(context.Background(), []string{"-bogus"}, &stdout, &stderr); code != 2 {
		t.Errorf("runServe(-bogus) = %d, want 2", code)
	}
}

// TestRunServeRunsJobsInBackground pins the V2 headline end to end: a real
// POST answers 202 without waiting, and the record reaches a terminal
// status on its own. The GET poll is deadline-bounded observation, not a
// guessed sleep: it cannot flake on timing, only bound the wait — and it
// reads the same status field a client would.
func TestRunServeRunsJobsInBackground(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	out := newLineWriter()
	code := make(chan int, 1)
	go func() {
		code <- runServe(ctx, []string{"-addr", "127.0.0.1:0", "-data", t.TempDir()}, out, io.Discard)
	}()

	var addr string
	select {
	case line := <-out.ch:
		addr = strings.TrimPrefix(line, "listening on ")
		if addr == line {
			t.Fatalf("unexpected startup line %q", line)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runServe never printed its listening address")
	}

	resp, err := http.Post("http://"+addr+"/jobs", "application/json",
		strings.NewReader(`{"command": ["echo", "hello"]}`))
	if err != nil {
		t.Fatalf("POST failed: %v", err)
	}
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST status = %d, want 202", resp.StatusCode)
	}
	var rec store.Record
	if err := json.NewDecoder(resp.Body).Decode(&rec); err != nil {
		t.Fatalf("POST body is not JSON: %v", err)
	}
	resp.Body.Close()

	deadline := time.Now().Add(10 * time.Second)
	for {
		r, err := http.Get("http://" + addr + "/jobs/" + rec.ID)
		if err != nil {
			t.Fatalf("GET failed: %v", err)
		}
		var got store.Record
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			r.Body.Close()
			t.Fatalf("GET body is not JSON: %v", err)
		}
		r.Body.Close()
		switch got.Status {
		case job.StatusSucceeded:
			if got.Result.Stdout != "hello\n" {
				t.Errorf("stdout = %q, want %q", got.Result.Stdout, "hello\n")
			}
		case job.StatusFailed:
			t.Fatalf("job failed: %+v", got)
		default:
			if time.Now().After(deadline) {
				t.Fatalf("job never finished; last status %v", got.Status)
			}
			time.Sleep(time.Millisecond) // poll interval only; the deadline is the guarantee
			continue
		}
		break
	}

	cancel()
	select {
	case c := <-code:
		if c != 0 {
			t.Errorf("runServe() = %d, want 0 on clean shutdown", c)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runServe did not shut down after cancel")
	}
}

// TestRunServeFinishesRunningJobOnShutdown pins the spec's shutdown
// contract end to end (Review Focus 2): ctx cancellation while a job is
// RUNNING must not let runServe return until that job has finished and its
// final status is on disk. Without a worker join, runServe returns in
// milliseconds and the record is stuck "running" forever.
func TestRunServeFinishesRunningJobOnShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	data := t.TempDir()
	out := newLineWriter()
	code := make(chan int, 1)
	go func() {
		code <- runServe(ctx, []string{"-addr", "127.0.0.1:0", "-data", data}, out, io.Discard)
	}()

	var addr string
	select {
	case line := <-out.ch:
		addr = strings.TrimPrefix(line, "listening on ")
		if addr == line {
			t.Fatalf("unexpected startup line %q", line)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runServe never printed its listening address")
	}

	resp, err := http.Post("http://"+addr+"/jobs", "application/json",
		strings.NewReader(`{"command": ["sleep", "1"]}`))
	if err != nil {
		t.Fatalf("POST failed: %v", err)
	}
	var rec store.Record
	if err := json.NewDecoder(resp.Body).Decode(&rec); err != nil {
		t.Fatalf("POST body is not JSON: %v", err)
	}
	resp.Body.Close()

	// Wait until the record reads "running" — the job is genuinely
	// mid-flight when we cancel, which is the whole point of this test.
	deadline := time.Now().Add(10 * time.Second)
	for {
		r, err := http.Get("http://" + addr + "/jobs/" + rec.ID)
		if err != nil {
			t.Fatalf("GET failed: %v", err)
		}
		var got store.Record
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			r.Body.Close()
			t.Fatalf("GET body is not JSON: %v", err)
		}
		r.Body.Close()
		if got.Status == job.StatusRunning {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("job never reached running; last status %v", got.Status)
		}
		time.Sleep(time.Millisecond) // poll interval only; the deadline is the guarantee
	}

	cancel() // Ctrl-C while the job is running

	// Without the worker join, runServe returns almost immediately — that
	// premature return is the bug this test pins.
	select {
	case c := <-code:
		t.Fatalf("runServe returned %d while the job was still mid-flight", c)
	case <-time.After(200 * time.Millisecond):
		// good: runServe is waiting for the in-flight job
	}

	select { // ...and now it must return, because the job will finish
	case c := <-code:
		if c != 0 {
			t.Errorf("runServe() = %d, want 0 on clean shutdown", c)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runServe never returned after the in-flight job finished")
	}

	b, err := os.ReadFile(filepath.Join(data, "jobs.json"))
	if err != nil {
		t.Fatalf("read store file: %v", err)
	}
	var m map[string]store.Record
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("decode store file: %v", err)
	}
	stored, ok := m[rec.ID]
	if !ok {
		t.Fatal("record vanished from the store")
	}
	if stored.Status != job.StatusSucceeded {
		t.Errorf("final status = %v, want succeeded — the job must complete before shutdown returns", stored.Status)
	}
}

/*
TestRunServeInvalidWorkersFlag pins Review Focus 4: a worker pool of 0 or
fewer goroutines would accept jobs and never run them, so runServe rejects
-workers < 1 at flag validation time with exit code 2 (usage error).

Each case also asserts WHY it was rejected. An undefined flag also exits 2,
so "exit 2 + stderr" alone passes even when the flag does not exist — the
substring pins that the numeric cases were rejected by value validation and
the garbage case by the flag parser, not by the flag being missing.
*/
func TestRunServeInvalidWorkersFlag(t *testing.T) {
	tests := []struct {
		val     string
		wantSub string
	}{
		{"0", "-workers must be >= 1"},
		{"-1", "-workers must be >= 1"},
		{"not-a-number", "invalid value"},
	}
	for _, tt := range tests {
		t.Run(tt.val, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := runServe(context.Background(), []string{"-workers", tt.val}, &stdout, &stderr)
			if code != 2 {
				t.Errorf("runServe(-workers %s) = %d, want 2", tt.val, code)
			}
			if !strings.Contains(stderr.String(), tt.wantSub) {
				t.Errorf("stderr = %q, want it to contain %q", stderr.String(), tt.wantSub)
			}
		})
	}
}

/*
TestRunServeRunsJobsConcurrently proves V3's headline end to end: when a
slow job ("sleep 1") is already running on forge serve, a fast job
("echo fast") submitted behind it completes BEFORE the slow job finishes,
and shutdown still waits for the slow job to complete cleanly.
*/
func TestRunServeRunsJobsConcurrently(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	out := newLineWriter()
	code := make(chan int, 1)
	go func() {
		code <- runServe(ctx, []string{"-addr", "127.0.0.1:0", "-data", t.TempDir(), "-workers", "2"}, out, io.Discard)
	}()

	var addr string
	select {
	case line := <-out.ch:
		addr = strings.TrimPrefix(line, "listening on ")
		if addr == line {
			t.Fatalf("unexpected startup line %q", line)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runServe never printed its listening address")
	}

	deadline := time.Now().Add(10 * time.Second)

	// 1. Submit the slow job and wait until a worker marks it running.
	slowResp, err := http.Post("http://"+addr+"/jobs", "application/json",
		strings.NewReader(`{"command": ["sleep", "1"]}`))
	if err != nil {
		t.Fatalf("POST slow failed: %v", err)
	}
	var slowRec store.Record
	if err := json.NewDecoder(slowResp.Body).Decode(&slowRec); err != nil {
		t.Fatalf("decode slow POST: %v", err)
	}
	slowResp.Body.Close()

	for {
		r, err := http.Get("http://" + addr + "/jobs/" + slowRec.ID)
		if err != nil {
			t.Fatalf("GET slow failed: %v", err)
		}
		var got store.Record
		_ = json.NewDecoder(r.Body).Decode(&got)
		r.Body.Close()
		if got.Status == job.StatusRunning {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("slow job never reached running; last status %v", got.Status)
		}
		time.Sleep(time.Millisecond) // poll interval; the deadline is the guarantee
	}

	// 2. Submit the fast job while worker 1 is busy with sleep 1.
	fastResp, err := http.Post("http://"+addr+"/jobs", "application/json",
		strings.NewReader(`{"command": ["echo", "fast"]}`))
	if err != nil {
		t.Fatalf("POST fast failed: %v", err)
	}
	var fastRec store.Record
	if err := json.NewDecoder(fastResp.Body).Decode(&fastRec); err != nil {
		t.Fatalf("decode fast POST: %v", err)
	}
	fastResp.Body.Close()

	for {
		r, err := http.Get("http://" + addr + "/jobs/" + fastRec.ID)
		if err != nil {
			t.Fatalf("GET fast failed: %v", err)
		}
		var got store.Record
		_ = json.NewDecoder(r.Body).Decode(&got)
		r.Body.Close()
		if got.Status == job.StatusSucceeded {
			if got.Result.Stdout != "fast\n" {
				t.Errorf("fast stdout = %q, want %q", got.Result.Stdout, "fast\n")
			}
			break
		}
		if got.Status == job.StatusFailed {
			t.Fatalf("fast job failed: %+v", got)
		}
		if time.Now().After(deadline) {
			t.Fatalf("fast job never finished; last status %v", got.Status)
		}
		time.Sleep(time.Millisecond) // poll interval; the deadline is the guarantee
	}

	// The slow job must STILL be running — proving the fast job overtook it.
	r, err := http.Get("http://" + addr + "/jobs/" + slowRec.ID)
	if err != nil {
		t.Fatalf("GET slow check failed: %v", err)
	}
	var slowNow store.Record
	_ = json.NewDecoder(r.Body).Decode(&slowNow)
	r.Body.Close()
	if slowNow.Status != job.StatusRunning {
		t.Errorf("slow job status = %v, want running while fast job already finished", slowNow.Status)
	}

	cancel()
	select {
	case c := <-code:
		if c != 0 {
			t.Errorf("runServe() = %d, want 0", c)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runServe did not shut down after cancel")
	}
}

/*
TestRunServeInvalidLifetimeFlags pins the usage-error contract for the V4
knobs. Each value would make the worker nonsensical (zero attempts, an
immediate backoff loop, an already-expired deadline), so all exit 2.
*/
func TestRunServeInvalidLifetimeFlags(t *testing.T) {
	tests := []struct {
		flag, val, wantSub string
	}{
		{"-max-attempts", "0", "-max-attempts must be >= 1"},
		{"-max-attempts", "-2", "-max-attempts must be >= 1"},
		{"-max-attempts", "nope", "invalid value"},
		{"-retry-backoff", "0s", "-retry-backoff must be > 0"},
		{"-retry-backoff", "-1s", "-retry-backoff must be > 0"},
		{"-retry-backoff", "nope", "invalid value"},
		{"-job-timeout", "0s", "-job-timeout must be > 0"},
		{"-job-timeout", "-1s", "-job-timeout must be > 0"},
		{"-job-timeout", "nope", "invalid value"},
		{"-heartbeat-interval", "0s", "-heartbeat-interval must be > 0"},
		{"-heartbeat-interval", "-1s", "-heartbeat-interval must be > 0"},
		{"-heartbeat-interval", "nope", "invalid value"},
	}
	for _, tt := range tests {
		t.Run(tt.flag+"="+tt.val, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := runServe(context.Background(), []string{tt.flag, tt.val}, &stdout, &stderr)
			if code != 2 {
				t.Errorf("runServe(%s %s) = %d, want 2", tt.flag, tt.val, code)
			}
			if !strings.Contains(stderr.String(), tt.wantSub) {
				t.Errorf("stderr = %q, want it to contain %q", stderr.String(), tt.wantSub)
			}
		})
	}
}

// serveAddr starts runServe on an ephemeral port and returns its address plus
// the exit-code channel. Tests wait on the startup line — no sleeps.
func serveAddr(t *testing.T, ctx context.Context, args ...string) (string, <-chan int) {
	t.Helper()
	return serveAddrData(t, ctx, t.TempDir(), args...)
}

// serveAddrData is serveAddr with a caller-owned data directory, for tests
// that must seed the store before the process starts (crash recovery).
func serveAddrData(t *testing.T, ctx context.Context, data string, args ...string) (string, <-chan int) {
	t.Helper()
	out := newLineWriter()
	code := make(chan int, 1)
	full := append([]string{"-addr", "127.0.0.1:0", "-data", data}, args...)
	go func() { code <- runServe(ctx, full, out, io.Discard) }()

	select {
	case line := <-out.ch:
		addr := strings.TrimPrefix(line, "listening on ")
		if addr == line {
			t.Fatalf("unexpected startup line %q", line)
		}
		return addr, code
	case <-time.After(10 * time.Second):
		t.Fatal("runServe never printed its listening address")
		return "", nil
	}
}

// waitStatus polls GET until want, returning the record. The deadline bounds
// the observation; the poll interval is not the guarantee.
func waitStatus(t *testing.T, addr, id string, want job.Status) store.Record {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		r, err := http.Get("http://" + addr + "/jobs/" + id)
		if err != nil {
			t.Fatalf("GET %s: %v", id, err)
		}
		var got store.Record
		decodeErr := json.NewDecoder(r.Body).Decode(&got)
		r.Body.Close()
		if decodeErr != nil {
			t.Fatalf("GET %s body: %v", id, decodeErr)
		}
		if got.Status == want {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("job %s never reached %v; last status %v (%s)", id, want, got.Status, got.Err)
		}
		time.Sleep(time.Millisecond)
	}
}

func postJob(t *testing.T, addr, command string) store.Record {
	t.Helper()
	resp, err := http.Post("http://"+addr+"/jobs", "application/json", strings.NewReader(command))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	var rec store.Record
	if err := json.NewDecoder(resp.Body).Decode(&rec); err != nil {
		t.Fatalf("decode POST: %v", err)
	}
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST status = %d, want 202", resp.StatusCode)
	}
	return rec
}

/*
TestRunServeRetriesFailedJob pins the V4 headline end to end: a failing
command runs exactly MaxAttempts times and is stored failed.
*/
func TestRunServeRetriesFailedJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, code := serveAddr(t, ctx, "-workers", "1", "-max-attempts", "2", "-retry-backoff", "1ms", "-job-timeout", "5s")

	rec := postJob(t, addr, `{"command": ["sh", "-c", "exit 1"]}`)
	got := waitStatus(t, addr, rec.ID, job.StatusFailed)
	if got.Attempts != 2 {
		t.Errorf("Attempts = %d, want 2", got.Attempts)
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

/*
TestRunServeDeleteCancelsRunningJob pins the DELETE path with a real child
process: the sleep is killed and the record ends cancelled.
*/
func TestRunServeDeleteCancelsRunningJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, code := serveAddr(t, ctx, "-workers", "1", "-job-timeout", "30s")

	rec := postJob(t, addr, `{"command": ["sleep", "10"]}`)
	waitStatus(t, addr, rec.ID, job.StatusRunning)

	req, err := http.NewRequest(http.MethodDelete, "http://"+addr+"/jobs/"+rec.ID, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("DELETE: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("DELETE status = %d, want 202", resp.StatusCode)
	}

	got := waitStatus(t, addr, rec.ID, job.StatusCancelled)
	if got.Err != "job cancelled" {
		t.Errorf("Err = %q, want %q", got.Err, "job cancelled")
	}

	cancel()
	select {
	case <-code:
	case <-time.After(10 * time.Second):
		t.Fatal("runServe did not shut down after the job was cancelled")
	}
}

/*
TestRunServeJobTimeoutCancels pins the deadline path: no client action, the
job stops itself and is stored cancelled with a timeout message.
*/
func TestRunServeJobTimeoutCancels(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, code := serveAddr(t, ctx, "-workers", "1", "-job-timeout", "100ms")

	rec := postJob(t, addr, `{"command": ["sleep", "10"]}`)
	got := waitStatus(t, addr, rec.ID, job.StatusCancelled)
	if !strings.Contains(got.Err, "timed out") {
		t.Errorf("Err = %q, want a timeout message", got.Err)
	}

	cancel()
	select {
	case <-code:
	case <-time.After(10 * time.Second):
		t.Fatal("runServe did not shut down")
	}
}

/*
TestRunServeRecoversInterruptedJob pins V5's headline: records left behind by
a dead process are requeued and finish after a restart. The seed IS the crash:
jobs.json written before serve exists, one record running mid-attempt and one
still buffered as pending. The interrupted attempt counts, so the orphan
finishes at attempt 2, not 1.
*/
func TestRunServeRecoversInterruptedJob(t *testing.T) {
	data := t.TempDir()
	st := store.New(data)
	if err := st.Save(store.Record{
		ID:       "orphan",
		Command:  []string{"echo", "recovered"},
		Status:   job.StatusRunning,
		Attempts: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.Save(store.Record{
		ID:      "queued",
		Command: []string{"echo", "queued"},
		Status:  job.StatusPending,
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, code := serveAddrData(t, ctx, data, "-workers", "1", "-max-attempts", "3", "-retry-backoff", "1ms", "-job-timeout", "5s")

	for _, tt := range []struct {
		id       string
		attempts int
	}{
		{"orphan", 2},
		{"queued", 1},
	} {
		got := waitStatus(t, addr, tt.id, job.StatusSucceeded)
		if got.Attempts != tt.attempts {
			t.Errorf("%s Attempts = %d, want %d", tt.id, got.Attempts, tt.attempts)
		}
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

/*
TestRunServeBindsBeforeRunningRecoveredJobs pins the startup order: a serve
that cannot bind must fail before any recovered command has a side effect.
Recovery is a repair, not permission to execute; jobs may only run once the
process can actually serve.
*/
func TestRunServeBindsBeforeRunningRecoveredJobs(t *testing.T) {
	occupier, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupier.Close()

	data := t.TempDir()
	marker := filepath.Join(t.TempDir(), "ran")
	st := store.New(data)
	if err := st.Save(store.Record{
		ID:      "never",
		Command: []string{"sh", "-c", "touch " + marker},
		Status:  job.StatusPending,
	}); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	code := runServe(context.Background(), []string{
		"-addr", occupier.Addr().String(),
		"-data", data,
		"-workers", "1",
		"-job-timeout", "5s",
	}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("runServe() = %d, want 1 on a busy address; stderr %q", code, stderr.String())
	}

	// A wrongly started worker would run the command moments after the
	// error. The deadline bounds the observation; 1ms is the poll interval.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(marker); err == nil {
			t.Fatal("job ran even though the server failed to bind")
		}
		time.Sleep(time.Millisecond)
	}
}

// postKeyed submits with an Idempotency-Key and returns the status code and
// the record the server answered with.
func postKeyed(t *testing.T, addr, key, command string) (int, store.Record) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/jobs", strings.NewReader(command))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	var rec store.Record
	if err := json.NewDecoder(resp.Body).Decode(&rec); err != nil {
		t.Fatalf("POST body: %v", err)
	}
	return resp.StatusCode, rec
}

/*
TestRunServeReplaysIdempotentSubmission pins the contract end to end: the
command's side effect happens once, and the retry gets 200 with the original
id. Counting lines in a marker file proves execution, which the status alone
cannot.
*/
func TestRunServeReplaysIdempotentSubmission(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "runs")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, code := serveAddrData(t, ctx, t.TempDir(), "-workers", "1", "-job-timeout", "5s")

	body := `{"command": ["sh", "-c", "echo run >> ` + marker + `"]}`
	firstCode, first := postKeyed(t, addr, "once", body)
	if firstCode != http.StatusAccepted {
		t.Fatalf("first status = %d, want 202", firstCode)
	}
	got := waitStatus(t, addr, first.ID, job.StatusSucceeded)

	secondCode, second := postKeyed(t, addr, "once", body)
	if secondCode != http.StatusOK {
		t.Fatalf("replay status = %d, want 200", secondCode)
	}
	if second.ID != got.ID {
		t.Errorf("replay id = %q, want %q", second.ID, first.ID)
	}

	b, err := os.ReadFile(marker)
	if err != nil {
		t.Fatalf("read marker: %v", err)
	}
	if lines := strings.Count(string(b), "run\n"); lines != 1 {
		t.Errorf("command ran %d time(s), want 1", lines)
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

/*
TestRunServeReplaySurvivesRestart pins durability at the process boundary: a
new serve over the same data directory answers the retry with the original
terminal record and does not run the command again.
*/
func TestRunServeReplaySurvivesRestart(t *testing.T) {
	data := t.TempDir()
	marker := filepath.Join(t.TempDir(), "runs")
	body := `{"command": ["sh", "-c", "echo run >> ` + marker + `"]}`

	ctx1, cancel1 := context.WithCancel(context.Background())
	addr1, code1 := serveAddrData(t, ctx1, data, "-workers", "1", "-job-timeout", "5s")
	firstCode, first := postKeyed(t, addr1, "once", body)
	if firstCode != http.StatusAccepted {
		t.Fatalf("first status = %d, want 202", firstCode)
	}
	done := waitStatus(t, addr1, first.ID, job.StatusSucceeded)
	cancel1()
	select {
	case <-code1:
	case <-time.After(10 * time.Second):
		t.Fatal("first serve did not shut down")
	}

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	addr2, code2 := serveAddrData(t, ctx2, data, "-workers", "1", "-job-timeout", "5s")
	defer func() { cancel2(); <-code2 }()

	secondCode, second := postKeyed(t, addr2, "once", body)
	if secondCode != http.StatusOK {
		t.Fatalf("replay after restart = %d, want 200", secondCode)
	}
	if second.ID != done.ID || second.Status != job.StatusSucceeded {
		t.Errorf("replay = %+v, want the original succeeded record %s", second, done.ID)
	}

	b, err := os.ReadFile(marker)
	if err != nil {
		t.Fatalf("read marker: %v", err)
	}
	if lines := strings.Count(string(b), "run\n"); lines != 1 {
		t.Errorf("command ran %d time(s) across the restart, want 1", lines)
	}
}

// TestParseResources pins the -resources grammar. A capacity the operator
// cannot type ("2x", 0, -1) must be refused at startup: a zero-capacity gate
// is unreachable capacity, so the server would accept jobs that can never run.
func TestParseResources(t *testing.T) {
	for _, tt := range []struct {
		spec    string
		want    map[string]int
		wantErr bool
	}{
		{"", nil, false},
		{"gpu=1", map[string]int{"gpu": 1}, false},
		{"gpu=2,db=4", map[string]int{"gpu": 2, "db": 4}, false},
		{"gpu", nil, true},         // no '='
		{"gpu=x", nil, true},       // not a number
		{"gpu=0", nil, true},       // zero capacity is unreachable capacity
		{"gpu=-1", nil, true},      // negative is nonsense
		{"gpu=1,gpu=2", nil, true}, // duplicate name
		{"=1", nil, true},          // empty name
		{",", nil, true},           // empty entries
	} {
		t.Run(tt.spec, func(t *testing.T) {
			got, err := parseResources(tt.spec)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("parseResources(%q) = %v, want an error", tt.spec, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseResources(%q): %v", tt.spec, err)
			}
			if !maps.Equal(got, tt.want) {
				t.Errorf("parseResources(%q) = %v, want %v", tt.spec, got, tt.want)
			}
		})
	}
}

// TestRunServeInvalidResourcesExits2 pins the CLI contract: a bad capacity spec
// is a usage error, not a server that starts with no limits.
func TestRunServeInvalidResourcesExits2(t *testing.T) {
	var stdout, stderr bytes.Buffer

	if code := run([]string{"serve", "-resources", "gpu=0"}, &stdout, &stderr); code != 2 {
		t.Errorf("run(serve -resources gpu=0) = %d, want 2", code)
	}
	if stderr.Len() == 0 {
		t.Error("stderr is empty, want an explanation of the bad capacity")
	}
}

/*
TestRunServePriorityBeatsArrival pins the headline end to end. A blocker job
holds the only worker while two more are submitted; when the blocker is
released, priority decides the rest. The gate file, not a sleep, is what makes
the ordering deterministic.
*/
func TestRunServePriorityBeatsArrival(t *testing.T) {
	dir := t.TempDir()
	gate := filepath.Join(dir, "gate")
	log := filepath.Join(dir, "order")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, code := serveAddrData(t, ctx, t.TempDir(), "-workers", "1", "-job-timeout", "10s")

	blocker := fmt.Sprintf(`{"command":["sh","-c","while [ ! -f %s ]; do sleep 0.01; done; echo blocker >> %s"]}`, gate, log)
	low := fmt.Sprintf(`{"command":["sh","-c","echo low >> %s"]}`, log)
	high := fmt.Sprintf(`{"command":["sh","-c","echo high >> %s"]}`, log)

	// Fill the worker first so both others are still pending when priority matters.
	blockerRec := postJob(t, addr, blocker)
	waitStatus(t, addr, blockerRec.ID, job.StatusRunning)
	postPriority(t, addr, low, "low")
	postPriority(t, addr, high, "high")

	if err := os.WriteFile(gate, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	waitStatus(t, addr, blockerRec.ID, job.StatusSucceeded)
	waitFor(t, func() bool { return countLines(t, log) == 3 })
	if got := readLines(t, log); !slices.Equal(got, []string{"blocker", "high", "low"}) {
		t.Errorf("run order = %v, want blocker, high, low", got)
	}
	cancel()
	<-code
}

/*
TestRunServeResourceCapacitySerializes pins the semaphore end to end: two gpu
jobs with capacity 1 must not interleave their start/end markers.
*/
func TestRunServeResourceCapacitySerializes(t *testing.T) {
	dir := t.TempDir()
	log := filepath.Join(dir, "log")
	body := fmt.Sprintf(`{"command":["sh","-c","echo start >> %s; sleep 0.1; echo end >> %s"],"resources":["gpu"]}`, log, log)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, code := serveAddrData(t, ctx, t.TempDir(), "-workers", "2", "-resources", "gpu=1", "-job-timeout", "10s")

	a := postJob(t, addr, body)
	b := postJob(t, addr, body)
	waitStatus(t, addr, a.ID, job.StatusSucceeded)
	waitStatus(t, addr, b.ID, job.StatusSucceeded)

	if got := readLines(t, log); !slices.Equal(got, []string{"start", "end", "start", "end"}) {
		t.Errorf("log = %v, want start,end,start,end (no overlap)", got)
	}
	cancel()
	<-code
}

/*
TestRunServeRejectsUnknownResource pins the admission table at the process
boundary: no capacity configured, so the claim never becomes a job.
*/
func TestRunServeRejectsUnknownResource(t *testing.T) {
	data := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, code := serveAddrData(t, ctx, data)

	body := `{"command":["true"],"resources":["gpu"]}`
	resp, err := http.Post("http://"+addr+"/jobs", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("POST status = %d, want 400", resp.StatusCode)
	}

	cancel()
	<-code
	all, err := store.New(data).List()
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(all) != 0 {
		t.Errorf("stored %d records, want 0: %+v", len(all), all)
	}
}

// postPriority submits body with a priority field spliced in, so a test can
// keep the command JSON readable and still exercise the scheduling header.
func postPriority(t *testing.T, addr, body, priority string) store.Record {
	t.Helper()
	full := strings.TrimSuffix(body, "}") + `,"priority":"` + priority + `"}`
	return postJob(t, addr, full)
}

// readLines returns the non-empty lines of path, or nil while it does not exist
// yet — the log is written by the jobs, so its absence is a legitimate state.
func readLines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var lines []string
	for _, l := range strings.Split(string(b), "\n") {
		if l != "" {
			lines = append(lines, l)
		}
	}
	return lines
}

func countLines(t *testing.T, path string) int {
	t.Helper()
	return len(readLines(t, path))
}

// waitFor polls cond until it holds. The deadline is the bound; the interval is
// not the guarantee.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition never became true")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestNewLoggerHonorsFormatAndLevel pins that the handler — not any call
// site — decides the encoding and the threshold.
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

// TestRunServeLogsValidationErrorAsJSON pins the ordering: the logger exists
// before the flag values it must report on are validated.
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

// readAddr waits for one startup line and returns the address it announces.
// Receiving from out.ch is synchronization: no sleep and no polling.
func readAddr(t *testing.T, out *lineWriter, prefix string) string {
	t.Helper()
	select {
	case line := <-out.ch:
		addr := strings.TrimPrefix(line, prefix)
		if addr == line {
			t.Fatalf("startup line = %q, want prefix %q", line, prefix)
		}
		return addr
	case <-time.After(10 * time.Second):
		t.Fatalf("runServe never printed %q", prefix)
		return ""
	}
}

// TestRunServeDebugListenerServesMetricsAndPprof pins the opt-in debug surface:
// its own listener, the same metrics instance the worker uses, pprof, and the
// guarantee that none of it leaks onto the job API's address.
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

// TestRunServeDebugBindFailureExitsBeforeServing pins the ordering rule: the
// debug listener is bound before the pool starts, so a busy debug address is a
// clean startup failure — no workers, no announced API listener.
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

/*
TestShutdownServersGivesEachServerItsOwnBudget pins the fix for a shared
deadline: a debug request that outlives shutdown must consume only the admin
budget, leaving the API its full drain time. The admin handler signals that it
is running, so the test never races the request with the cancel.
*/
func TestShutdownServersGivesEachServerItsOwnBudget(t *testing.T) {
	entered := make(chan struct{})
	admin := &http.Server{Handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(entered)
		select {} // hold the connection past the admin deadline
	})}
	adminLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	adminDone := make(chan struct{})
	go func() {
		defer close(adminDone)
		_ = admin.Serve(adminLn)
	}()

	api := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	})}
	apiLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	apiDone := make(chan struct{})
	go func() {
		defer close(apiDone)
		_ = api.Serve(apiLn)
	}()

	go func() {
		resp, err := http.Get("http://" + adminLn.Addr().String() + "/debug/vars")
		if err == nil {
			resp.Body.Close()
		}
	}()
	<-entered

	start := time.Now()
	shutdownServers(api, admin, nil, 2*time.Second, 50*time.Millisecond, 50*time.Millisecond)
	elapsed := time.Since(start)

	admin.Close() // force the stuck connection closed so the goroutines end
	api.Close()
	<-adminDone
	<-apiDone

	if elapsed >= time.Second {
		t.Errorf("shutdownServers took %v; the admin budget must not consume the API budget", elapsed)
	}
}

// TestServeRejectsNonPositiveLeaseTTL pins the -lease-ttl validation. A zero
// or negative TTL would mark every lease stale the instant it is granted, so
// the flag is a startup usage error (exit 2) reported by the logger — the same
// discipline as -job-timeout and -heartbeat-interval.
func TestServeRejectsNonPositiveLeaseTTL(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runServe(context.Background(), []string{
		"-lease-ttl", "0", "-data", t.TempDir(),
	}, &stdout, &stderr)
	if code != 2 {
		t.Errorf("runServe(-lease-ttl 0) = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "lease-ttl must be > 0") {
		t.Errorf("stderr = %q, want the lease-ttl validation message", stderr.String())
	}
}

// newFleetCanceller builds a composite canceller over a real store, a real
// fleet server, and a real worker. Only local state is needed: the canceller
// reads the record's status to decide which owner the cancel must inform —
// the local worker's map, the store's pending slot, or the fleet's held lease.
func newFleetCanceller(t *testing.T) (*store.Store, *fleet.Server, *canceller) {
	t.Helper()
	st := store.New(t.TempDir())
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	met := metrics.New()
	q := queue.New()
	pool := resource.New(nil)
	fs := fleet.New(q, st, pool, fleet.Config{
		MaxAttempts: 2, Backoff: time.Millisecond, LeaseTTL: time.Minute,
	}, log, met)
	w := worker.New(st, fakeRunner(func(context.Context, job.Job) (executor.Result, error) {
		return executor.Result{}, nil
	}), worker.Config{
		MaxAttempts: 1, Backoff: time.Millisecond,
		Timeout: time.Second, Heartbeat: time.Second,
	}, pool, log, met)
	return st, fs, &canceller{w: w, st: st, fs: fs}
}

// TestCancellerStampsPendingWithFleet pins the race the composite canceller
// exists for: with a fleet listening, a pending record's DELETE must also
// leave the store's pending state — the local tombstone alone cannot stop a
// remote claim that already saw the queue entry.
func TestCancellerStampsPendingWithFleet(t *testing.T) {
	st, _, c := newFleetCanceller(t)
	if _, _, err := st.Create(store.Record{
		ID: "a", Command: []string{"true"}, Status: job.StatusPending,
	}); err != nil {
		t.Fatal(err)
	}

	c.Cancel("a")

	got, err := st.Get("a")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != job.StatusCancelled {
		t.Errorf("status = %q, want cancelled", got.Status)
	}
}

// TestCancellerCancelsRunningLease pins the other arm: a record leased to a
// remote worker becomes cancelled in the store (a legal running transition),
// its lease identity is cleared, and the token is bumped so the zombie
// attempt's late Finish/Heartbeat is fenced out.
func TestCancellerCancelsRunningLease(t *testing.T) {
	st, _, c := newFleetCanceller(t)
	if _, _, err := st.Create(store.Record{
		ID: "b", Command: []string{"true"}, Status: job.StatusPending,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Claim("b", "worker-1", time.Now()); err != nil {
		t.Fatal(err)
	}

	c.Cancel("b")

	got, err := st.Get("b")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != job.StatusCancelled {
		t.Errorf("status = %q, want cancelled", got.Status)
	}
	if got.LeaseOwner != "" {
		t.Errorf("lease owner = %q, want cleared", got.LeaseOwner)
	}
	if got.LeaseToken != 2 {
		t.Errorf("lease token = %d, want 2 (bumped past the dead lease)", got.LeaseToken)
	}
}

// TestCancellerReleasesCapacityWhenClaimRacesPendingCancel reproduces the
// cancel/claim interleaving without relying on scheduler timing. A real fleet
// claim takes the only gpu and records its release; finishing it directly for a
// retry leaves the store pending while the fleet still holds capacity, exactly
// the state a cancel that read "pending" before the claim can observe. Cancel
// must release that held unit even though its fresh store read says pending.
func TestCancellerReleasesCapacityWhenClaimRacesPendingCancel(t *testing.T) {
	st := store.New(t.TempDir())
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	met := metrics.New()
	q := queue.New()
	pool := resource.New(map[string]int{"gpu": 1})
	fs := fleet.New(q, st, pool, fleet.Config{
		MaxAttempts: 2, Backoff: time.Millisecond, LeaseTTL: time.Minute,
	}, log, met)
	w := worker.New(st, fakeRunner(func(context.Context, job.Job) (executor.Result, error) {
		return executor.Result{}, nil
	}), worker.Config{
		MaxAttempts: 1, Backoff: time.Millisecond,
		Timeout: time.Second, Heartbeat: time.Second,
	}, pool, log, met)
	c := &canceller{w: w, st: st, fs: fs}

	created, _, err := st.Create(store.Record{
		ID: "raced", Command: []string{"true"}, Status: job.StatusPending,
		Resources: []string{"gpu"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(context.Background(), created); err != nil {
		t.Fatal(err)
	}

	claimReq := httptest.NewRequest(http.MethodPost, "/claim?wait=1s", nil)
	claimReq.Header.Set("X-Worker-Id", "worker-1")
	claimRes := httptest.NewRecorder()
	fs.Handler().ServeHTTP(claimRes, claimReq)
	if claimRes.Code != http.StatusOK {
		t.Fatalf("claim status = %d, want 200: %s", claimRes.Code, claimRes.Body.String())
	}
	var claimed store.Record
	if err := json.NewDecoder(claimRes.Body).Decode(&claimed); err != nil {
		t.Fatal(err)
	}

	// Bypass the fleet handler so its held release survives while the store
	// returns to pending. This is the resource-ownership state after the claim
	// wins the race but before CancelLease runs.
	now := time.Now()
	if _, err := st.Finish(claimed.ID, claimed.LeaseToken, now, store.Outcome{
		RetryAt: &now,
	}); err != nil {
		t.Fatal(err)
	}

	c.Cancel(created.ID)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	release, err := pool.Acquire(ctx, []string{"gpu"})
	if err != nil {
		t.Fatalf("gpu capacity was not released after racing cancel: %v", err)
	}
	release()
}

// TestRunServeFleetListenerSpeaksTheFleetProtocol pins that -fleet-addr binds
// a third listener carrying the fleet mux, not the job API: an empty queue
// answers 204 (a worker's long-poll found nothing), a claim without the
// worker id header is a 400, and the submission route is absent. The worker
// pool runs here too — it has nothing to claim, so the 204 cannot race it.
func TestRunServeFleetListenerSpeaksTheFleetProtocol(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	out := newLineWriter()
	code := make(chan int, 1)
	go func() {
		code <- runServe(ctx, []string{
			"-addr", "127.0.0.1:0", "-fleet-addr", "127.0.0.1:0", "-data", t.TempDir(),
		}, out, io.Discard)
	}()

	_ = readAddr(t, out, "listening on ")
	fleetAddr := readAddr(t, out, "fleet listening on ")

	req, _ := http.NewRequest(http.MethodPost, "http://"+fleetAddr+"/claim?wait=5ms", nil)
	req.Header.Set("X-Worker-Id", "w-test")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /claim: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Errorf("empty /claim = %d, want 204", resp.StatusCode)
	}

	req, _ = http.NewRequest(http.MethodPost, "http://"+fleetAddr+"/claim?wait=5ms", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /claim without header: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("/claim without worker id = %d, want 400", resp.StatusCode)
	}

	resp, err = http.Get("http://" + fleetAddr + "/jobs/ghost")
	if err != nil {
		t.Fatalf("GET fleet /jobs: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("fleet /jobs = %d, want 404 (the submission API is a different listener)", resp.StatusCode)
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

// TestWorkerRequiresServer pins the worker subcommand's one mandatory flag:
// a worker has nowhere to claim from without -server, and the flag package's
// own "required" pattern in this repo is an explicit validation returning the
// usage exit code 2.
func TestWorkerRequiresServer(t *testing.T) {
	var stdout, stderr bytes.Buffer

	code := run([]string{"worker"}, &stdout, &stderr)

	if code != 2 {
		t.Errorf("run(worker) = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "-server") {
		t.Errorf("stderr = %q, want it to mention -server", stderr.String())
	}
}

// TestWorkerRejectsNonPositiveTake pins the validation boundary: a claim
// width of zero would make Run spawn no loops at all — a worker that silently
// does nothing is worse than one that refuses to start.
func TestWorkerRejectsNonPositiveTake(t *testing.T) {
	var stdout, stderr bytes.Buffer

	code := run([]string{"worker", "-server", "http://127.0.0.1:1", "-take", "0"}, &stdout, &stderr)

	if code != 2 {
		t.Errorf("run(worker -take 0) = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "-take") {
		t.Errorf("stderr = %q, want it to mention -take", stderr.String())
	}
}
