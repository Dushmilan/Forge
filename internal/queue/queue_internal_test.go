package queue

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Dushmilan/Forge/internal/store"
)

/*
TestPopResignalsWhenWorkRemains pins the wakeup handshake that no black-box
test can see: a worker can only sleep after it popped an empty queue, so a
pop that leaves records behind must put a token back on notify or its peers
stay asleep with work waiting. Enqueue coalesces its signals (capacity 1),
which is why the token is drained before the pop.
*/
func TestPopResignalsWhenWorkRemains(t *testing.T) {
	q := New()
	ctx := context.Background()
	if err := q.Enqueue(ctx, store.Record{ID: "a"}); err != nil {
		t.Fatalf("Enqueue a: %v", err)
	}
	if err := q.Enqueue(ctx, store.Record{ID: "b"}); err != nil {
		t.Fatalf("Enqueue b: %v", err)
	}

	select {
	case <-q.notify:
	default:
		t.Fatal("Enqueue did not signal")
	}

	if _, ok := q.pop(); !ok {
		t.Fatal("pop reported empty with two records pending")
	}

	select {
	case <-q.notify:
	default:
		t.Fatal("pop left work behind without re-signalling")
	}
}

/*
TestNextReturnsReadyRecord pins the simplest Next contract: a record with no
ReadyAt is takeable immediately, and an already-ended context reports false
rather than handing out work after shutdown.
*/
func TestNextReturnsReadyRecord(t *testing.T) {
	q := New()
	if err := q.Enqueue(context.Background(), store.Record{ID: "ready"}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	rec, ok := q.Next(context.Background())
	if !ok || rec.ID != "ready" {
		t.Fatalf("Next = (%q, %v), want (\"ready\", true)", rec.ID, ok)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, ok := q.Next(ctx); ok {
		t.Fatal("Next handed out a record on a cancelled context")
	}
}

/*
TestNextPicksReadyBehindFuture proves the take rule is "first takeable", not
"heap root": a future record at the root must be stepped over, and it must
stay pending for its backoff to finish.
*/
func TestNextPicksReadyBehindFuture(t *testing.T) {
	q := New()
	future := time.Now().Add(time.Hour)
	if err := q.Enqueue(context.Background(), store.Record{ID: "future", ReadyAt: &future}); err != nil {
		t.Fatalf("Enqueue future: %v", err)
	}
	if err := q.Enqueue(context.Background(), store.Record{ID: "ready"}); err != nil {
		t.Fatalf("Enqueue ready: %v", err)
	}

	rec, ok := q.Next(context.Background())
	if !ok || rec.ID != "ready" {
		t.Fatalf("Next = (%q, %v), want (\"ready\", true)", rec.ID, ok)
	}
	if got := q.Depth(); got != 1 {
		t.Fatalf("Depth = %d, want 1 (the future record must stay pending)", got)
	}
}

/*
TestNextParksUntilCtxDone pins parking: with only a future record, Next must
wait on the context instead of spinning or dispatching early, and an ended
context must leave the record untouched.
*/
func TestNextParksUntilCtxDone(t *testing.T) {
	q := New()
	future := time.Now().Add(time.Hour)
	if err := q.Enqueue(context.Background(), store.Record{ID: "future", ReadyAt: &future}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, ok := q.Next(ctx); ok {
		t.Fatal("Next took a record whose ReadyAt is in the future")
	}
	if got := q.Depth(); got != 1 {
		t.Fatalf("Depth = %d, want 1", got)
	}
}

/*
TestRunParksOnFutureReadyAt proves the local pool inherits backoff through the
same seam: a worker woken for a future record must park on the timer, not
pop-push-spin, and shutdown must reach it while it waits.
*/
func TestRunParksOnFutureReadyAt(t *testing.T) {
	q := New()
	future := time.Now().Add(time.Hour)
	if err := q.Enqueue(context.Background(), store.Record{ID: "future", ReadyAt: &future}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	called := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		q.Run(ctx, 1, func(context.Context, store.Record) { called <- struct{}{} })
	}()

	cancel()
	<-done
	select {
	case <-called:
		t.Fatal("handler ran a record whose ReadyAt is in the future")
	default:
	}
}

/*
TestNextAndRunShareAllRecords pins the contention contract: Next is a second
consumer of the same heap, so one Run worker and one Next caller draining
together must see every record exactly once, with no loss and no duplicate
delivery.
*/
func TestNextAndRunShareAllRecords(t *testing.T) {
	q := New()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const total = 20
	for i := 0; i < total; i++ {
		if err := q.Enqueue(ctx, store.Record{ID: fmt.Sprintf("id-%02d", i)}); err != nil {
			t.Fatalf("Enqueue %d: %v", i, err)
		}
	}

	var mu sync.Mutex
	seen := make(map[string]int)
	record := func(id string) {
		mu.Lock()
		seen[id]++
		done := len(seen) == total
		mu.Unlock()
		if done {
			cancel()
		}
	}

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		q.Run(ctx, 1, func(_ context.Context, rec store.Record) { record(rec.ID) })
	}()

	for {
		rec, ok := q.Next(ctx)
		if !ok {
			break
		}
		record(rec.ID)
	}
	<-runDone

	mu.Lock()
	defer mu.Unlock()
	for i := 0; i < total; i++ {
		id := fmt.Sprintf("id-%02d", i)
		if got := seen[id]; got != 1 {
			t.Fatalf("record %s seen %d times, want exactly once", id, got)
		}
	}
}
