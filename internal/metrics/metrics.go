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
)

// Metrics is one process's counter set. The zero value is not usable; use New.
type Metrics struct {
	vars *expvar.Map
}

// New returns an independent metrics registry. expvar.NewMap always publishes
// into the package-global registry (even under an empty name), and a duplicate
// publish panics. The zero value plus Init gives the same map without
// registering it.
func New() *Metrics {
	return &Metrics{vars: new(expvar.Map).Init()}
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

// Handler serves the map in the same JSON shape expvar's default /debug/vars
// uses, so a client cannot tell which mux produced it. expvar.Map.String locks
// internally, which is what makes a scrape safe while workers are updating.
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = io.WriteString(w, m.vars.String())
	})
}
