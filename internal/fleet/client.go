package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/Dushmilan/Forge/internal/executor"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/store"
)

// ClientConfig tunes one worker process's conversation with the fleet server.
// Take is the concurrent attempt width (each slot is an independent
// claim→run→report loop), Timeout bounds one attempt, and Heartbeat is the
// lease refresh interval — it must stay well below the server's -lease-ttl.
type ClientConfig struct {
	Take      int
	Timeout   time.Duration
	Heartbeat time.Duration
	Exec      executor.Runner
	Log       *slog.Logger
}

// Client is the worker half of the fleet protocol. It owns no state beyond
// HTTP: the server hands out leases, the client executes and reports, and the
// token is carried on every write so a zombie cannot outlive its fence.
type Client struct {
	base string
	id   string
	cfg  ClientConfig
	hc   *http.Client
}

// NewClient creates a worker client. Zero values in cfg get safe defaults so a
// caller can pass only Exec.
func NewClient(base, id string, cfg ClientConfig) *Client {
	if cfg.Take < 1 {
		cfg.Take = 1
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	if cfg.Heartbeat <= 0 {
		cfg.Heartbeat = time.Second
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &Client{base: strings.TrimRight(base, "/"), id: id, cfg: cfg, hc: &http.Client{}}
}

// Claim long-polls the server for one leased record. A 204 is (zero, false,
// nil): nothing is ready, which is not an error to a worker.
func (c *Client) Claim(ctx context.Context, wait time.Duration) (store.Record, bool, error) {
	return c.claimOnce(ctx, wait)
}

func (c *Client) claimOnce(ctx context.Context, wait time.Duration) (store.Record, bool, error) {
	endpoint := c.base + "/claim?wait=" + url.QueryEscape(wait.String())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return store.Record{}, false, err
	}
	req.Header.Set("X-Worker-Id", c.id)

	resp, err := c.hc.Do(req)
	if err != nil {
		return store.Record{}, false, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return store.Record{}, false, err
	}

	switch resp.StatusCode {
	case http.StatusNoContent:
		return store.Record{}, false, nil
	case http.StatusOK:
		var rec store.Record
		if err := json.Unmarshal(body, &rec); err != nil {
			return store.Record{}, false, fmt.Errorf("fleet: decode claim: %w", err)
		}
		return rec, true, nil
	default:
		return store.Record{}, false, mapStatus(resp.StatusCode, body)
	}
}

// Heartbeat refreshes the lease and is the mid-attempt liveness proof. A 409
// means the fence moved — the caller must kill the attempt on sight.
func (c *Client) Heartbeat(ctx context.Context, id string, token int64) error {
	return c.post(ctx, "/heartbeat", map[string]any{"id": id, "token": token})
}

// Complete reports one attempt's outcome. The server adjudicates the retry
// budget; a 409 here means this lease already expired and the result is dead.
func (c *Client) Complete(ctx context.Context, id string, token int64, res executor.Result, errMsg string) error {
	return c.post(ctx, "/complete", map[string]any{
		"id":        id,
		"token":     token,
		"exit_code": res.ExitCode,
		"stdout":    res.Stdout,
		"stderr":    res.Stderr,
		"error":     errMsg,
	})
}

func (c *Client) post(ctx context.Context, path string, in any) error {
	buf, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(buf))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	return mapStatus(resp.StatusCode, body)
}

// mapStatus translates the server's refusal into the sentinel the caller
// switches on: 409 is always "your lease died" (expired, cancelled, or
// superseded), which the client treats identically — abandon.
func mapStatus(status int, body []byte) error {
	msg := strings.TrimSpace(string(body))
	switch status {
	case http.StatusConflict:
		return fmt.Errorf("fleet: %s: %w", msg, store.ErrLeaseLost)
	case http.StatusNotFound:
		return fmt.Errorf("fleet: %s: %w", msg, store.ErrNotFound)
	}
	return fmt.Errorf("fleet: status %d: %s", status, msg)
}

// Run blocks until ctx is cancelled, keeping Take claim→run→report loops
// alive. It returns nil on cancellation: shutdown is not an error.
func (c *Client) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for i := 0; i < c.cfg.Take; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.loop(ctx)
		}()
	}
	wg.Wait()
	return nil
}

// loop is one attempt slot: claim, execute once, report, repeat.
func (c *Client) loop(ctx context.Context) {
	for {
		rec, ok, err := c.claimOnce(ctx, time.Second)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			c.cfg.Log.Warn("fleet: claim failed", "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		if !ok {
			if ctx.Err() != nil {
				return
			}
			continue
		}
		c.runOne(ctx, rec)
	}
}

// runOne executes exactly one attempt under its own deadline, heartbeats while
// it runs, and reports unless the lease was lost mid-attempt.
func (c *Client) runOne(ctx context.Context, rec store.Record) {
	attemptCtx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()

	// lost is buffered: the heartbeat goroutine signals at most once and never
	// blocks on a reader that already moved on.
	lost := make(chan struct{}, 1)
	stop := make(chan struct{})
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		ticker := time.NewTicker(c.cfg.Heartbeat)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-attemptCtx.Done():
				return
			case <-ticker.C:
				if err := c.Heartbeat(attemptCtx, rec.ID, rec.LeaseToken); err != nil {
					if errors.Is(err, store.ErrLeaseLost) || errors.Is(err, store.ErrNotFound) {
						select {
						case lost <- struct{}{}:
						default:
						}
						cancel()
						return
					}
					c.cfg.Log.Warn("fleet: heartbeat failed", "id", rec.ID, "err", err)
				}
			}
		}
	}()

	res, runErr := c.cfg.Exec.Run(attemptCtx, job.Job{ID: rec.ID, Command: rec.Command})

	// Join the heartbeat before reporting: no concurrent writes to the same
	// lease, and the lost flag is settled by the time we read it.
	close(stop)
	<-hbDone
	select {
	case <-lost:
		return
	default:
	}

	errMsg := ""
	if runErr != nil {
		errMsg = runErr.Error()
	}
	if err := c.Complete(ctx, rec.ID, rec.LeaseToken, res, errMsg); err != nil {
		if errors.Is(err, store.ErrLeaseLost) || errors.Is(err, store.ErrNotFound) {
			return // our result lost the fence; the record belongs to someone else now
		}
		c.cfg.Log.Warn("fleet: complete failed", "id", rec.ID, "err", err)
	}
}
