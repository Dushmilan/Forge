package metrics_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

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
	m.FleetClaim()
	m.LeaseExpired()
	m.FencedReject()

	got := render(t, m)
	want := map[string]float64{
		"jobs_submitted": 1, "attempts_started": 1, "jobs_succeeded": 1,
		"jobs_failed": 1, "jobs_cancelled": 1, "retries": 1,
		"fleet_claims": 1, "leases_expired": 1, "fenced_rejections": 1,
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

// render is the metrics package's public seam: tests read exactly what an
// operator would scrape from /debug/vars.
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
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("body is not JSON: %v (%s)", err, rec.Body.String())
	}
	// render serves the scalar keys (counters and gauges); composite keys such
	// as attempt_duration_ms are decoded by their own tests.
	got := make(map[string]float64, len(raw))
	for k, v := range raw {
		var f float64
		if err := json.Unmarshal(v, &f); err == nil {
			got[k] = f
		}
	}
	return got
}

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
