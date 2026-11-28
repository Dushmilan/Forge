package queue

import (
	"context"
	"strconv"
	"testing"

	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/store"
)

// benchRecord cycles priorities so Less exercises both the priority branch and
// the arrival-order tie-break, the way a real mixed workload does.
func benchRecord(i int) store.Record {
	p := [...]job.Priority{job.PriorityLow, job.PriorityNormal, job.PriorityHigh, job.PriorityCritical}[i%4]
	return store.Record{ID: strconv.Itoa(i), Command: []string{"true"}, Status: job.StatusPending, Priority: p}
}

/*
BenchmarkEnqueueDequeue measures the steady-state churn the pool causes:
one record leaves, one arrives, depth held at Capacity. A depth-1 heap would
measure a different (easier) algorithm than the one the queue actually runs.
*/
func BenchmarkEnqueueDequeue(b *testing.B) {
	q := New()
	ctx := context.Background()
	for i := 0; i < Capacity; i++ {
		if err := q.Enqueue(ctx, benchRecord(i)); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := q.pop(); !ok {
			b.Fatal("queue emptied while holding Capacity+1 records")
		}
		if err := q.Enqueue(ctx, benchRecord(i)); err != nil {
			b.Fatal(err)
		}
	}
}

/*
BenchmarkEnqueueDequeueParallel makes mutex contention the measured thing:
several goroutines claim like the worker pool does. A goroutine that pops and
finds the heap empty skips a turn rather than failing — another goroutine
already took the last record, and the next iteration retries.
Because pop and enqueue take the mutex separately, depth can dip by at most
one record per contending goroutine; the serial benchmark holds it exactly at
Capacity. That is the pool's real pattern: workers pop, submissions enqueue,
in separate critical sections.
*/
func BenchmarkEnqueueDequeueParallel(b *testing.B) {
	q := New()
	ctx := context.Background()
	for i := 0; i < Capacity; i++ {
		if err := q.Enqueue(ctx, benchRecord(i)); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if _, ok := q.pop(); !ok {
				continue // a peer won the last record; total pushes never exceed pops
			}
			if err := q.Enqueue(ctx, benchRecord(i)); err != nil {
				b.Error(err)
				return
			}
			i++
		}
	})
}
