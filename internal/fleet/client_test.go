package fleet_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Dushmilan/Forge/internal/executor"
	"github.com/Dushmilan/Forge/internal/fleet"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/store"
)

// newClientFor builds a client pointed at a test server; the short heartbeat
// keeps lease-loss tests fast without a single sleep.
func newClientFor(t *testing.T, url string, exec executor.Runner) *fleet.Client {
	t.Helper()
	return fleet.NewClient(url, "w1", fleet.ClientConfig{
		Take:      1,
		Timeout:   time.Second,
		Heartbeat: 10 * time.Millisecond,
		Exec:      exec,
		Log:       discardLogger(),
	})
}

// TestClientClaimDecodesRecord pins the wire contract: 200 hands back the
// server's record with its lease token; 204 means "nothing now" and is not an
// error.
func TestClientClaimDecodesRecord(t *testing.T) {
	var claims atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/claim" {
			t.Errorf("unexpected path %s", r.URL.Path)
			return
		}
		if claims.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"j1","command":["true"],"status":"running","attempts":1,"lease_token":3,"lease_owner":"w1"}`))
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	c := newClientFor(t, srv.URL, nil)
	ctx := context.Background()

	rec, ok, err := c.Claim(ctx, time.Second)
	if err != nil || !ok {
		t.Fatalf("first Claim = (%v, %v), want ok, nil", ok, err)
	}
	if rec.ID != "j1" || rec.LeaseToken != 3 || len(rec.Command) != 1 {
		t.Fatalf("decoded record = %+v, want the leased j1", rec)
	}

	rec, ok, err = c.Claim(ctx, time.Second)
	if err != nil || ok {
		t.Fatalf("second Claim = (%v, %v), want not ok, nil", ok, err)
	}
	if rec.ID != "" {
		t.Fatalf("204 claim returned record %+v, want zero", rec)
	}
}

// TestClientMapsLeaseErrors pins the sentinel mapping: callers get
// store.ErrLeaseLost / store.ErrNotFound so errors.Is drives the kill decision.
func TestClientMapsLeaseErrors(t *testing.T) {
	cases := []struct {
		name    string
		path    string
		status  int
		wantIs  error
		wantNil bool
	}{
		{"heartbeat lease lost", "/heartbeat", http.StatusConflict, store.ErrLeaseLost, false},
		{"heartbeat not found", "/heartbeat", http.StatusNotFound, store.ErrNotFound, false},
		{"complete lease lost", "/complete", http.StatusConflict, store.ErrLeaseLost, false},
		{"complete not found", "/complete", http.StatusNotFound, store.ErrNotFound, false},
		{"complete server error", "/complete", http.StatusInternalServerError, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != tc.path {
					t.Errorf("unexpected path %s", r.URL.Path)
					return
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(`{"error":"nope"}`))
			}))
			t.Cleanup(srv.Close)

			c := newClientFor(t, srv.URL, nil)
			ctx := context.Background()

			var err error
			if tc.path == "/heartbeat" {
				err = c.Heartbeat(ctx, "j1", 1)
			} else {
				err = c.Complete(ctx, "j1", 1, executor.Result{}, "")
			}

			if err == nil {
				t.Fatalf("error is nil, want status %d mapped", tc.status)
			}
			if tc.wantIs != nil && !errors.Is(err, tc.wantIs) {
				t.Fatalf("error %v does not wrap %v", err, tc.wantIs)
			}
			if tc.wantIs == nil && errors.Is(err, store.ErrLeaseLost) {
				t.Fatalf("server error %v wrongly mapped to ErrLeaseLost", err)
			}
			if tc.wantIs == nil && errors.Is(err, store.ErrNotFound) {
				t.Fatalf("server error %v wrongly mapped to ErrNotFound", err)
			}
		})
	}
}

// recordingRunner is a fake sandbox that remembers what it was asked to run.
type recordingRunner struct {
	mu   sync.Mutex
	jobs []string
}

func (r *recordingRunner) Run(_ context.Context, j job.Job) (executor.Result, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.jobs = append(r.jobs, j.ID)
	return executor.Result{ExitCode: 0, Stdout: "ok"}, nil
}

// TestClientRunExecutesAndCompletes drives the whole loop: claim one record,
// run it, and report the outcome with the token it was leased under.
func TestClientRunExecutesAndCompletes(t *testing.T) {
	var claims atomic.Int32
	completed := make(chan struct{})
	var payload struct {
		ID       string `json:"id"`
		Token    int64  `json:"token"`
		ExitCode int    `json:"exit_code"`
		Stdout   string `json:"stdout"`
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/claim":
			if claims.Add(1) == 1 {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"id":"j1","command":["true"],"status":"running","lease_token":7}`))
				return
			}
			// Park the loop like a real long-poll until the client gives up.
			<-r.Context().Done()
			w.WriteHeader(http.StatusNoContent)
		case "/heartbeat":
			w.WriteHeader(http.StatusNoContent)
		case "/complete":
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				t.Errorf("decode complete body: %v", err)
			}
			w.WriteHeader(http.StatusOK)
			close(completed)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	t.Cleanup(srv.Close)

	runner := &recordingRunner{}
	c := newClientFor(t, srv.URL, runner)

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- c.Run(ctx) }()

	select {
	case <-completed:
	case <-time.After(2 * time.Second):
		t.Fatal("run never reported completion")
	}
	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}

	if len(runner.jobs) != 1 || runner.jobs[0] != "j1" {
		t.Fatalf("runner saw %v, want exactly j1", runner.jobs)
	}
	if payload.ID != "j1" || payload.Token != 7 || payload.ExitCode != 0 || payload.Stdout != "ok" {
		t.Fatalf("complete payload = %+v, want j1/token 7/exit 0/ok", payload)
	}
}

// blockingRunner proves the attempt context is the client's only kill switch:
// it returns as soon as the context is cancelled.
type blockingRunner struct {
	ctxErr chan error
}

func (r *blockingRunner) Run(ctx context.Context, _ job.Job) (executor.Result, error) {
	<-ctx.Done()
	r.ctxErr <- ctx.Err()
	return executor.Result{}, ctx.Err()
}

// TestClientRunKillsAttemptOnLeaseLost pins the cancellation-wins doctrine:
// a 409 heartbeat cancels the attempt and the result is never reported.
func TestClientRunKillsAttemptOnLeaseLost(t *testing.T) {
	var claims atomic.Int32
	var completeCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/claim":
			if claims.Add(1) == 1 {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"id":"j1","command":["sleep"],"status":"running","lease_token":1}`))
				return
			}
			<-r.Context().Done()
			w.WriteHeader(http.StatusNoContent)
		case "/heartbeat":
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"error":"lease token rejected"}`))
		case "/complete":
			completeCalls.Add(1)
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	t.Cleanup(srv.Close)

	runner := &blockingRunner{ctxErr: make(chan error, 1)}
	c := newClientFor(t, srv.URL, runner)

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- c.Run(ctx) }()

	select {
	case err := <-runner.ctxErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("attempt ended with %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("lease-loss heartbeat never cancelled the attempt")
	}

	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
	if got := completeCalls.Load(); got != 0 {
		t.Fatalf("complete called %d times after lease loss, want 0", got)
	}
}
