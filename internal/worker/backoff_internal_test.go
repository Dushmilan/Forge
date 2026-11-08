package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Dushmilan/Forge/internal/metrics"
)

/*
TestBackoffForSaturates pins the arithmetic: doubling an int64 Duration
overflows after ~63 attempts. A negative or zero delay makes time.NewTimer
fire immediately, turning the tail of a long retry policy into a hot loop.
The helper must saturate at the largest Duration instead.
*/
func TestBackoffForSaturates(t *testing.T) {
	const max = time.Duration(math.MaxInt64)
	tests := []struct {
		name    string
		base    time.Duration
		attempt int
		want    time.Duration
	}{
		{"first attempt", 100 * time.Millisecond, 1, 100 * time.Millisecond},
		{"second attempt", 100 * time.Millisecond, 2, 200 * time.Millisecond},
		{"third attempt", 100 * time.Millisecond, 3, 400 * time.Millisecond},
		{"zero attempt", 100 * time.Millisecond, 0, 100 * time.Millisecond},
		{"saturates at 64", 100 * time.Millisecond, 64, max},
		{"stays saturated", 100 * time.Millisecond, 1000, max},
		{"tiny base saturates", time.Nanosecond, 64, max},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := backoffFor(tt.base, tt.attempt); got != tt.want {
				t.Errorf("backoffFor(%s, %d) = %v, want %v", tt.base, tt.attempt, got, tt.want)
			}
		})
	}
}

/*
TestWaitPrefersShutdownOverReadyTimer pins the select priority rule: when a
context is done AND the timer has expired, select chooses pseudo-randomly.
wait must re-check the contexts after the timer wins, or a shutdown can let
one more attempt start (V2 hit the same trap in queue.work). d = 0 makes the
timer immediately ready, so the old code fails about half the iterations.
*/
func TestWaitPrefersShutdownOverReadyTimer(t *testing.T) {
	w := &Worker{}
	for i := 0; i < 100; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if w.wait(ctx, context.Background(), 0) {
			t.Fatalf("iteration %d: wait returned true with the lifecycle context already cancelled", i)
		}
	}
}

/*
TestWaitPrefersJobCancelOverReadyTimer is the execCtx half: DELETE/timeout
must win over an expired backoff timer for the same reason.
*/
func TestWaitPrefersJobCancelOverReadyTimer(t *testing.T) {
	w := &Worker{}
	for i := 0; i < 100; i++ {
		execCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if w.wait(context.Background(), execCtx, 0) {
			t.Fatalf("iteration %d: wait returned true with the job context already cancelled", i)
		}
	}
}

/*
TestBackoffCountsRetryOnlyAfterWait pins retry semantics: a retry is an attempt
that actually happens. If either context ends during the wait, Handle returns
without a next attempt, so the counter and the "job retrying" event must not
have claimed one. A pre-cancelled context makes the outcome deterministic
without sleeping.
*/
func TestBackoffCountsRetryOnlyAfterWait(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	cancelled := metrics.New()
	w := &Worker{m: cancelled}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if w.backoff(log, ctx, context.Background(), 1, time.Hour, errors.New("boom")) {
		t.Fatal("backoff returned true with the lifecycle context cancelled")
	}
	if got := counterValue(t, cancelled, "retries"); got != 0 {
		t.Errorf("retries = %d after a cancelled backoff, want 0", got)
	}

	completed := metrics.New()
	w = &Worker{m: completed}
	if !w.backoff(log, context.Background(), context.Background(), 1, time.Millisecond, errors.New("boom")) {
		t.Fatal("backoff returned false with both contexts live")
	}
	if got := counterValue(t, completed, "retries"); got != 1 {
		t.Errorf("retries = %d after a completed backoff, want 1", got)
	}
}

func counterValue(t *testing.T, m *metrics.Metrics, key string) int64 {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/vars", nil))
	var body map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("metrics body: %v", err)
	}
	var v int64
	if err := json.Unmarshal(body[key], &v); err != nil {
		t.Fatalf("metric %q: %v", key, err)
	}
	return v
}
