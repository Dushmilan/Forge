/*
Package metrics exposes Forge's operational numbers as expvar values.

expvar is the standard library's answer to "what numbers is this process
keeping?": a JSON tree an operator can scrape without adding a dependency.

Each Metrics owns an expvar.Map created with NewMap rather than the package
level expvar.Publish/expvar.NewInt. Those write into one global registry, and
registering the same name twice panics — tests start runServe repeatedly in a
single process, so per-instance state is the only shape that works here.
*/
package metrics

import (
	"expvar"
	"io"
	"net/http"
	"sync"
	"time"
)

// Metrics is one process's counter set. The zero value is not usable; use New.
type Metrics struct {
	vars *expvar.Map

	// The duration summary is three numbers that must move together, so it
	// cannot ride on separate expvar.Ints. One mutex guards the triple.
	durMu    sync.Mutex
	durCount int64
	durTotal time.Duration
	durMax   time.Duration
}

// New returns an independent metrics registry. expvar.NewMap always publishes
// into the package-global registry (even under an empty name), and a duplicate
// publish panics. The zero value plus Init gives the same map without
// registering it.
func New() *Metrics {
	m := &Metrics{vars: new(expvar.Map).Init()}

	/*
		Counters are created at zero, not lazily on first Add. expvar only
		renders keys that exist, and a metric missing from the first scrape
		reads as "no such metric" rather than "no traffic yet".
	*/
	for _, key := range []string{
		"jobs_submitted", "attempts_started", "jobs_succeeded",
		"jobs_failed", "jobs_cancelled", "retries",
		"fleet_claims", "leases_expired", "fenced_rejections",
	} {
		m.vars.Add(key, 0)
	}

	// expvar.Func is evaluated on every render, so the summary is snapshotted
	// under durMu at scrape time. This is the composite-value counterpart to a
	// counter's atomic Add: three fields cannot be read atomically one by one.
	m.vars.Set("attempt_duration_ms", expvar.Func(m.durationSnapshot))
	return m
}

// ObserveAttempt records one attempt's wall-clock duration. method guards the
// triple that durationSnapshot reads, which also lets -race check the writers.
func (m *Metrics) ObserveAttempt(d time.Duration) {
	m.durMu.Lock()
	defer m.durMu.Unlock()
	m.durCount++
	m.durTotal += d
	if d > m.durMax {
		m.durMax = d
	}
}

func (m *Metrics) durationSnapshot() any {
	m.durMu.Lock()
	defer m.durMu.Unlock()
	return struct {
		Count int64 `json:"count"`
		Total int64 `json:"total_ms"`
		Max   int64 `json:"max_ms"`
	}{m.durCount, m.durTotal.Milliseconds(), m.durMax.Milliseconds()}
}

// The counters are expvar.Int values updated with Map.Add, which is
// concurrency-safe: several worker goroutines increment them without a lock
// of our own.

func (m *Metrics) JobSubmitted() { m.vars.Add("jobs_submitted", 1) }

func (m *Metrics) AttemptStarted() { m.vars.Add("attempts_started", 1) }

func (m *Metrics) JobSucceeded() { m.vars.Add("jobs_succeeded", 1) }

func (m *Metrics) JobFailed() { m.vars.Add("jobs_failed", 1) }

func (m *Metrics) JobCancelled() { m.vars.Add("jobs_cancelled", 1) }

func (m *Metrics) Retry() { m.vars.Add("retries", 1) }

/*
The V11 counters describe the fleet's edge: a claim handed to a remote
worker, a lease the sweeper had to expire, and a write the fence refused.
They are counters (Add), not gauges: an operator wants "how many zombies
were fenced out over time?", and a scrape-time function cannot answer that.
*/

func (m *Metrics) FleetClaim() { m.vars.Add("fleet_claims", 1) }

func (m *Metrics) LeaseExpired() { m.vars.Add("leases_expired", 1) }

func (m *Metrics) FencedReject() { m.vars.Add("fenced_rejections", 1) }

// SetGauges registers values that describe the present, not a total. A counter
// is stored state (Add); a gauge is a function evaluated at scrape time, which
// is why the caller can hand over queue.Depth and worker.Running directly
// without this package importing either one.
func (m *Metrics) SetGauges(queueDepth, running func() int64) {
	m.vars.Set("queue_depth", expvar.Func(func() any { return queueDepth() }))
	m.vars.Set("jobs_running", expvar.Func(func() any { return running() }))
}

// Handler serves the map in the same JSON shape expvar's default /debug/vars
// uses, so a client cannot tell which mux produced it. expvar.Map.String locks
// internally, which is what makes a scrape safe while workers are updating.
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = io.WriteString(w, m.vars.String())
	})
}
