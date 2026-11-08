package metrics_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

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

	got := render(t, m)
	want := map[string]float64{
		"jobs_submitted": 1, "attempts_started": 1, "jobs_succeeded": 1,
		"jobs_failed": 1, "jobs_cancelled": 1, "retries": 1,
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
	var got map[string]float64
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("body is not JSON: %v (%s)", err, rec.Body.String())
	}
	return got
}
