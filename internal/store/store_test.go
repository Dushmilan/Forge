package store_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Dushmilan/Forge/internal/executor"
	"github.com/Dushmilan/Forge/internal/job"
	"github.com/Dushmilan/Forge/internal/store"
)

// TestSaveGetRoundTrip pins the store's whole reason to exist: what Save
// writes, a *fresh* Store instance (newly constructed, as after a process
// restart) reads back unchanged. The nested directory that does not exist yet
// pins that Save creates it — production starts with no ./data.
func TestSaveGetRoundTrip(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested", "data")
	s := store.New(dir)

	want := store.Record{
		ID:      "abc123",
		Command: []string{"echo", "hi"},
		Status:  job.StatusSucceeded,
		Result:  executor.Result{ExitCode: 0, Stdout: "hi\n"},
	}
	if err := s.Save(want); err != nil {
		t.Fatalf("Save() error: %v", err)
	}

	got, err := store.New(dir).Get("abc123")
	if err != nil {
		t.Fatalf("Get() error: %v", err)
	}
	if got.ID != want.ID || got.Status != want.Status || got.Result.Stdout != want.Result.Stdout {
		t.Errorf("Get() = %+v, want %+v", got, want)
	}

	// The file on disk must name the status as a string — this is what
	// consumes Task 1's MarshalJSON and pins the storage format.
	b, err := os.ReadFile(filepath.Join(dir, "jobs.json"))
	if err != nil {
		t.Fatalf("read jobs.json: %v", err)
	}
	if !bytes.Contains(b, []byte(`"status": "succeeded"`)) {
		t.Errorf("jobs.json = %s, want status as string", b)
	}
}

// TestGetMissing wraps the sentinel: callers distinguish "no such job"
// (404 later) from "the disk is on fire" (500) with errors.Is, so the
// identity must survive the message formatting.
func TestGetMissing(t *testing.T) {
	s := store.New(t.TempDir())

	_, err := s.Get("ghost")
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Get(missing) = %v, want ErrNotFound", err)
	}
}

// TestCorruptFileFailsLoudly pins the failure mode for a jobs.json that a
// crash left half-written (Review Focus 5): both operations surface an
// error, neither panics, and Save does NOT clobber what it cannot read.
func TestCorruptFileFailsLoudly(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "jobs.json"), []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	s := store.New(dir)

	if _, err := s.Get("any"); err == nil || errors.Is(err, store.ErrNotFound) {
		t.Errorf("Get(corrupt) = %v, want a decode error (not ErrNotFound)", err)
	}
	if err := s.Save(store.Record{ID: "new"}); err == nil {
		t.Error("Save(corrupt) = nil, want a decode error — silent overwrite loses data")
	}
}

// TestConcurrentSaves pins the mutex's reason to exist at the store level
// (Review Focus 4): without it, racing read-modify-write cycles lose
// records — and -race flags the data race. Five goroutines, five records,
// all five must survive.
func TestConcurrentSaves(t *testing.T) {
	s := store.New(t.TempDir())

	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done() // defer inside the goroutine runs before wg.Done returns up the stack
			id := string(rune('a' + i))
			if err := s.Save(store.Record{ID: id, Status: job.StatusSucceeded}); err != nil {
				t.Errorf("Save(%s) error: %v", id, err)
			}
		}(i)
	}
	wg.Wait() // the channel-based join: Wait blocks until every Done has fired

	for i := 0; i < 5; i++ {
		id := string(rune('a' + i))
		if _, err := s.Get(id); err != nil {
			t.Errorf("Get(%s) after concurrent saves: %v", id, err)
		}
	}
}

/*
TestSaveRejectsIllegalTransition pins the state machine at the write: a
finished job may not run again, the error wraps the sentinel, and the file is
untouched — a rejected write must not partially apply.
*/
func TestSaveRejectsIllegalTransition(t *testing.T) {
	dir := t.TempDir()
	s := store.New(dir)
	if err := s.Save(store.Record{ID: "done", Status: job.StatusSucceeded}); err != nil {
		t.Fatalf("seed Save() error: %v", err)
	}
	before, err := os.ReadFile(filepath.Join(dir, "jobs.json"))
	if err != nil {
		t.Fatal(err)
	}

	err = s.Save(store.Record{ID: "done", Status: job.StatusRunning})
	if !errors.Is(err, job.ErrInvalidTransition) {
		t.Fatalf("Save(succeeded→running) = %v, want wrapped ErrInvalidTransition", err)
	}

	after, err := os.ReadFile(filepath.Join(dir, "jobs.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Errorf("jobs.json changed after a rejected transition:\nbefore %s\nafter  %s", before, after)
	}
	if got, _ := store.New(dir).Get("done"); got.Status != job.StatusSucceeded {
		t.Errorf("status = %v, want succeeded", got.Status)
	}
}

/*
TestSaveAllowsRecoveryTransition pins the one backwards edge: running →
pending is how a restart requeues an interrupted job. Without it, recovery
could not write its own repair.
*/
func TestSaveAllowsRecoveryTransition(t *testing.T) {
	s := store.New(t.TempDir())
	if err := s.Save(store.Record{ID: "orphan", Status: job.StatusRunning, Attempts: 1}); err != nil {
		t.Fatalf("seed Save() error: %v", err)
	}
	if err := s.Save(store.Record{ID: "orphan", Status: job.StatusPending, Attempts: 1}); err != nil {
		t.Fatalf("Save(running→pending) = %v, want nil", err)
	}
	if got, _ := s.Get("orphan"); got.Status != job.StatusPending {
		t.Errorf("status = %v, want pending", got.Status)
	}
}

/*
TestHeartbeatUpdatesOnlyTheTimestamp pins the field-ownership rule: the
heartbeat writer touches LastHeartbeat and nothing else. It also proves the
record must be running — a finished job is not alive, so a late tick is
rejected with a sentinel instead of resurrecting it.
*/
func TestHeartbeatUpdatesOnlyTheTimestamp(t *testing.T) {
	s := store.New(t.TempDir())
	if err := s.Save(store.Record{ID: "live", Status: job.StatusRunning, Attempts: 1, Err: "boom"}); err != nil {
		t.Fatal(err)
	}

	at := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	if err := s.Heartbeat("live", at); err != nil {
		t.Fatalf("Heartbeat() error: %v", err)
	}

	got, err := s.Get("live")
	if err != nil {
		t.Fatal(err)
	}
	if got.LastHeartbeat == nil || !got.LastHeartbeat.Equal(at) {
		t.Errorf("LastHeartbeat = %v, want %v", got.LastHeartbeat, at)
	}
	if got.Status != job.StatusRunning || got.Attempts != 1 || got.Err != "boom" {
		t.Errorf("Heartbeat changed more than the timestamp: %+v", got)
	}

	if err := s.Save(store.Record{ID: "live", Status: job.StatusSucceeded}); err != nil {
		t.Fatalf("Save() error: %v", err)
	}
	if err := s.Heartbeat("live", at.Add(time.Second)); !errors.Is(err, store.ErrNotRunning) {
		t.Errorf("Heartbeat(finished) = %v, want ErrNotRunning", err)
	}
	if got, _ := s.Get("live"); got.LastHeartbeat == nil || !got.LastHeartbeat.Equal(at) {
		t.Errorf("a rejected heartbeat changed the timestamp: %v", got.LastHeartbeat)
	}
}

/*
TestSavePreservesHeartbeat pins the other half of ownership: the worker saves
whole records and never knows the heartbeat, so Save must keep the stored
value. Otherwise every attempt boundary would rewind liveness to nil.
*/
func TestSavePreservesHeartbeat(t *testing.T) {
	s := store.New(t.TempDir())
	if err := s.Save(store.Record{ID: "live", Status: job.StatusRunning}); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	if err := s.Heartbeat("live", at); err != nil {
		t.Fatal(err)
	}

	// The worker's snapshot predates the heartbeat: nil heartbeat, same status.
	if err := s.Save(store.Record{ID: "live", Status: job.StatusRunning, Attempts: 2}); err != nil {
		t.Fatal(err)
	}
	got, _ := s.Get("live")
	if got.LastHeartbeat == nil || !got.LastHeartbeat.Equal(at) {
		t.Errorf("Save rewound LastHeartbeat to %v, want %v", got.LastHeartbeat, at)
	}
	if got.Attempts != 2 {
		t.Errorf("Attempts = %d, want the save's value", got.Attempts)
	}
}

/*
TestHeartbeatMissingID pins the difference between "not running" and "not
there": recovery and the API answer 404 for the latter, so the sentinels must
stay distinguishable.
*/
func TestHeartbeatMissingID(t *testing.T) {
	if err := store.New(t.TempDir()).Heartbeat("ghost", time.Now()); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Heartbeat(missing) = %v, want ErrNotFound", err)
	}
}

/*
TestListIsOrderedByID pins recovery's input: a deterministic snapshot. Map
iteration is randomized in Go, so without sorting, recovery would repair
records in a different order on every start — untestable and surprising.
*/
func TestListIsOrderedByID(t *testing.T) {
	s := store.New(t.TempDir())
	for _, id := range []string{"c", "a", "b"} {
		if err := s.Save(store.Record{ID: id, Status: job.StatusPending}); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.List()
	if err != nil {
		t.Fatalf("List() error: %v", err)
	}
	if len(got) != 3 || got[0].ID != "a" || got[1].ID != "b" || got[2].ID != "c" {
		t.Errorf("List() = %+v, want ids a,b,c", got)
	}
}

/*
TestSaveNeverOverwritesHeartbeat pins the ownership rule with the value that
actually occurs after recovery: the worker's snapshot can carry an OLDER,
non-nil heartbeat taken from the requeued record. Save must still keep the
stored value; otherwise every attempt boundary rewinds liveness to the crash
timestamp, and only Heartbeat may ever advance it.
*/
func TestSaveNeverOverwritesHeartbeat(t *testing.T) {
	s := store.New(t.TempDir())
	if err := s.Save(store.Record{ID: "live", Status: job.StatusRunning}); err != nil {
		t.Fatal(err)
	}
	newer := time.Date(2026, 10, 30, 12, 0, 1, 0, time.UTC)
	if err := s.Heartbeat("live", newer); err != nil {
		t.Fatal(err)
	}

	older := newer.Add(-time.Minute)
	if err := s.Save(store.Record{ID: "live", Status: job.StatusRunning, Attempts: 2, LastHeartbeat: &older}); err != nil {
		t.Fatal(err)
	}
	got, _ := s.Get("live")
	if got.LastHeartbeat == nil || !got.LastHeartbeat.Equal(newer) {
		t.Errorf("LastHeartbeat = %v, want the stored %v", got.LastHeartbeat, newer)
	}
}

/*
TestNullFileFailsLoudly pins that a `null` document is corruption, not an
empty store: encoding/json happily leaves the map nil, and the next Save would
panic assigning into it. Startup must reject it instead.
*/
func TestNullFileFailsLoudly(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "jobs.json"), []byte("null"), 0o644); err != nil {
		t.Fatal(err)
	}
	s := store.New(dir)

	if _, err := s.List(); err == nil {
		t.Error("List(null) = nil error, want a corruption error")
	}
	if _, err := s.Get("any"); err == nil {
		t.Error("Get(null) = nil error, want a corruption error")
	}
	if err := s.Save(store.Record{ID: "new", Status: job.StatusPending}); err == nil {
		t.Error("Save(null) = nil, want an error instead of a panic")
	}
}

/*
TestCreateDedupesByKey pins the headline: the second submission with a key is
not a second job. It returns the stored record, reports created=false, and
leaves the file byte-identical — a replay must not rewrite anything.
*/
func TestCreateDedupesByKey(t *testing.T) {
	dir := t.TempDir()
	s := store.New(dir)

	first, created, err := s.Create(store.Record{
		ID: "first", Command: []string{"echo", "hi"}, Status: job.StatusPending, IdempotencyKey: "k1",
	})
	if err != nil || !created {
		t.Fatalf("Create(first) = %v, created=%v, want created", err, created)
	}

	before, err := os.ReadFile(filepath.Join(dir, "jobs.json"))
	if err != nil {
		t.Fatal(err)
	}
	second, created, err := s.Create(store.Record{
		ID: "second", Command: []string{"echo", "hi"}, Status: job.StatusPending, IdempotencyKey: "k1",
	})
	if err != nil {
		t.Fatalf("Create(second) error: %v", err)
	}
	if created {
		t.Fatal("Create(second) created a record, want a replay")
	}
	if second.ID != first.ID {
		t.Errorf("replay id = %q, want %q", second.ID, first.ID)
	}

	after, err := os.ReadFile(filepath.Join(dir, "jobs.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Errorf("a replay rewrote jobs.json:\nbefore %s\nafter  %s", before, after)
	}
}

/*
TestCreateKeyRules pins the key's scope: distinct keys are distinct jobs, and
an empty key means "no dedupe" — the V1–V5 behaviour every old client gets.
*/
func TestCreateKeyRules(t *testing.T) {
	s := store.New(t.TempDir())

	for _, tt := range []struct {
		id, key string
	}{
		{"a", "k1"},
		{"b", "k2"},
		{"c", ""},
		{"d", ""},
	} {
		_, created, err := s.Create(store.Record{
			ID: tt.id, Command: []string{"true"}, Status: job.StatusPending, IdempotencyKey: tt.key,
		})
		if err != nil || !created {
			t.Fatalf("Create(%s, key=%q) = %v, created=%v, want created", tt.id, tt.key, err, created)
		}
	}

	got, err := s.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 4 {
		t.Errorf("stored %d records, want 4 (empty keys never dedupe)", len(got))
	}
}

/*
TestCreateKeySurvivesRestart pins durability: the index is derived from disk,
so a new process must find the same key. Without this, a crash would reset
idempotency to "everything is new again".
*/
func TestCreateKeySurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	first, _, err := store.New(dir).Create(store.Record{
		ID: "first", Command: []string{"true"}, Status: job.StatusPending, IdempotencyKey: "k1",
	})
	if err != nil {
		t.Fatal(err)
	}

	got, created, err := store.New(dir).Create(store.Record{
		ID: "second", Command: []string{"true"}, Status: job.StatusPending, IdempotencyKey: "k1",
	})
	if err != nil {
		t.Fatalf("Create after restart: %v", err)
	}
	if created || got.ID != first.ID {
		t.Errorf("after restart: created=%v id=%q, want replay of %q", created, got.ID, first.ID)
	}
}

/*
TestSavePreservesIdempotencyKey pins the second half of field ownership: a
worker saves a record it built from a queue snapshot, and that snapshot must
not be able to erase the client's key.
*/
func TestSavePreservesIdempotencyKey(t *testing.T) {
	s := store.New(t.TempDir())
	if _, _, err := s.Create(store.Record{
		ID: "keyed", Command: []string{"true"}, Status: job.StatusPending, IdempotencyKey: "k1",
	}); err != nil {
		t.Fatal(err)
	}

	// The worker's view: same record, no key, after an attempt.
	if err := s.Save(store.Record{
		ID: "keyed", Command: []string{"true"}, Status: job.StatusRunning, Attempts: 1,
	}); err != nil {
		t.Fatal(err)
	}
	got, _ := s.Get("keyed")
	if got.IdempotencyKey != "k1" {
		t.Errorf("IdempotencyKey = %q, want k1 after a worker save", got.IdempotencyKey)
	}
}

/*
TestCreateRejectsDuplicateKeysInFile pins honesty over convenience: a store
that already contains two records for one key is corrupt, and guessing which
one "wins" would silently lose a job.
*/
func TestCreateRejectsDuplicateKeysInFile(t *testing.T) {
	dir := t.TempDir()
	body := `{
  "a": {"id": "a", "command": ["true"], "status": "pending", "idempotency_key": "k1"},
  "b": {"id": "b", "command": ["true"], "status": "pending", "idempotency_key": "k1"}
}`
	if err := os.WriteFile(filepath.Join(dir, "jobs.json"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}

	_, _, err := store.New(dir).Create(store.Record{
		ID: "c", Command: []string{"true"}, Status: job.StatusPending, IdempotencyKey: "k2",
	})
	if err == nil {
		t.Fatal("Create(corrupt keys) = nil, want an error")
	}
	if !strings.Contains(err.Error(), `"a"`) || !strings.Contains(err.Error(), `"b"`) {
		t.Errorf("error = %v, want it to name both ids", err)
	}
}

/*
TestConcurrentCreatesOneWinner pins Review Focus 1: N clients retrying the
same key at once must produce one record. The mutex is the guarantee; -race is
the proof that the derived index is not read outside it.
*/
func TestConcurrentCreatesOneWinner(t *testing.T) {
	s := store.New(t.TempDir())

	const n = 10
	type result struct {
		rec     store.Record
		created bool
		err     error
	}
	out := make(chan result, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rec, created, err := s.Create(store.Record{
				ID:             fmt.Sprintf("j%d", i),
				Command:        []string{"true"},
				Status:         job.StatusPending,
				IdempotencyKey: "same",
			})
			out <- result{rec, created, err}
		}(i)
	}
	wg.Wait()
	close(out)

	var winners int
	var id string
	results := make([]result, 0, n)
	for r := range out {
		results = append(results, r)
	}
	for _, r := range results {
		if r.err != nil {
			t.Fatalf("Create error: %v", r.err)
		}
		if r.created {
			winners++
			id = r.rec.ID
		}
	}
	if winners != 1 {
		t.Fatalf("%d creates won, want exactly 1", winners)
	}
	// Every loser must have been told which record won: that is what the API
	// returns to the retrying client.
	for _, r := range results {
		if !r.created && r.rec.ID != id {
			t.Errorf("loser returned id %q, want the winner %q", r.rec.ID, id)
		}
	}

	all, err := s.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 1 || all[0].ID != id {
		t.Errorf("store holds %+v, want only the winner %s", all, id)
	}
}

/*
TestCreateRejectsExistingID pins Create as admission only: it never updates.
Without this, an id collision could overwrite a record, keep the old key in
storage, and report the incoming key as created — response, queue and file
disagreeing at once.
*/
func TestCreateRejectsExistingID(t *testing.T) {
	for _, tc := range []struct {
		name string
		key  string
	}{
		{"keyed", "old"},
		{"unkeyed", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			s := store.New(dir)
			if _, _, err := s.Create(store.Record{
				ID: "x", Command: []string{"one"}, Status: job.StatusPending, IdempotencyKey: tc.key,
			}); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(filepath.Join(dir, "jobs.json"))
			if err != nil {
				t.Fatal(err)
			}

			_, created, err := s.Create(store.Record{
				ID: "x", Command: []string{"two"}, Status: job.StatusPending, IdempotencyKey: "new",
			})
			if err == nil || created {
				t.Fatalf("Create(existing id) = created=%v err=%v, want a refusal", created, err)
			}

			after, err := os.ReadFile(filepath.Join(dir, "jobs.json"))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, after) {
				t.Errorf("a refused Create rewrote jobs.json")
			}
			got, _ := s.Get("x")
			if got.Command[0] != "one" || got.IdempotencyKey != tc.key {
				t.Errorf("stored record = %+v, want the original untouched", got)
			}
		})
	}
}

/*
TestSaveCannotCreateKeyedRecord pins the other half of admission: Save is the
update path. Letting it introduce a new keyed record would bypass Create's
uniqueness check and duplicate a key without anyone editing the file.
*/
func TestSaveCannotCreateKeyedRecord(t *testing.T) {
	s := store.New(t.TempDir())
	if _, _, err := s.Create(store.Record{
		ID: "a", Command: []string{"true"}, Status: job.StatusPending, IdempotencyKey: "k1",
	}); err != nil {
		t.Fatal(err)
	}

	err := s.Save(store.Record{
		ID: "b", Command: []string{"true"}, Status: job.StatusPending, IdempotencyKey: "k1",
	})
	if err == nil {
		t.Fatal("Save created a second record with an existing key")
	}
	if _, gerr := s.Get("b"); !errors.Is(gerr, store.ErrNotFound) {
		t.Errorf("Get(b) = %v, want ErrNotFound — the refused save wrote nothing", gerr)
	}
}

/*
TestRecordSchedulingFieldsRoundTrip pins durability: a claim survives the file,
because recovery has to requeue an interrupted gpu job with its claim intact.
*/
func TestRecordSchedulingFieldsRoundTrip(t *testing.T) {
	s := store.New(t.TempDir())
	if _, _, err := s.Create(store.Record{
		ID: "train", Command: []string{"true"}, Status: job.StatusPending,
		Priority: job.PriorityHigh, Resources: []string{"gpu"},
	}); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get("train")
	if err != nil {
		t.Fatal(err)
	}
	if got.Priority != job.PriorityHigh || !slices.Equal(got.Resources, []string{"gpu"}) {
		t.Errorf("record = priority %v resources %v, want high [gpu]", got.Priority, got.Resources)
	}
}

/*
TestNormalRecordOmitsSchedulingFields pins that a plain job still looks exactly
like a V6 job on disk, so every existing store stays byte-identical after the
next save instead of gaining churn.
*/
func TestNormalRecordOmitsSchedulingFields(t *testing.T) {
	dir := t.TempDir()
	s := store.New(dir)
	if _, _, err := s.Create(store.Record{
		ID: "plain", Command: []string{"true"}, Status: job.StatusPending,
	}); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, "jobs.json"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(b, []byte("priority")) || bytes.Contains(b, []byte("resources")) {
		t.Errorf("jobs.json = %s, want no priority/resources keys for a normal job", b)
	}
}

/*
TestOldFileLoadsAsNormal pins compatibility in the other direction: a file
written before V7 has no scheduling fields and must load unchanged.
*/
func TestOldFileLoadsAsNormal(t *testing.T) {
	dir := t.TempDir()
	body := `{"old": {"id": "old", "command": ["true"], "status": "pending"}}`
	if err := os.WriteFile(filepath.Join(dir, "jobs.json"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := store.New(dir).Get("old")
	if err != nil {
		t.Fatal(err)
	}
	if got.Priority != job.PriorityNormal || len(got.Resources) != 0 {
		t.Errorf("old record = %v %v, want normal and no resources", got.Priority, got.Resources)
	}
}

/*
TestSavePreservesSchedulingFields pins field ownership: the worker saves whole
records from a snapshot, and a stale one must not downgrade a high-priority gpu
job to a plain normal one.
*/
func TestSavePreservesSchedulingFields(t *testing.T) {
	s := store.New(t.TempDir())
	if _, _, err := s.Create(store.Record{
		ID: "train", Command: []string{"true"}, Status: job.StatusPending,
		Priority: job.PriorityCritical, Resources: []string{"gpu"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(store.Record{
		ID: "train", Command: []string{"true"}, Status: job.StatusRunning, Attempts: 1,
	}); err != nil {
		t.Fatal(err)
	}
	got, _ := s.Get("train")
	if got.Priority != job.PriorityCritical || !slices.Equal(got.Resources, []string{"gpu"}) {
		t.Errorf("after save = %v %v, want critical [gpu]", got.Priority, got.Resources)
	}
}

/*
TestUnknownPriorityInFileFails pins the loud-corruption rule: a hand-edited
"urgent" must not silently run at normal priority.
*/
func TestUnknownPriorityInFileFails(t *testing.T) {
	dir := t.TempDir()
	body := `{"a": {"id": "a", "command": ["true"], "status": "pending", "priority": "urgent"}}`
	if err := os.WriteFile(filepath.Join(dir, "jobs.json"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := store.New(dir).Get("a"); err == nil {
		t.Fatal("Get(corrupt priority) = nil error, want a decode error")
	}
}

/*
TestStoreIsSnapshotOwnerAfterConstruction pins V10's redefined contract: an
instance reads jobs.json once, at New, and is authoritative from then on. An
external writer that edits the file afterwards is invisible — Forge is a
single-owner process until V11.
*/
func TestStoreIsSnapshotOwnerAfterConstruction(t *testing.T) {
	dir := t.TempDir()
	s := store.New(dir) // no file yet: the snapshot is an empty store

	ext := `{"ext": {"id": "ext", "command": ["true"], "status": "pending"}}`
	if err := os.WriteFile(filepath.Join(dir, "jobs.json"), []byte(ext), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := s.Get("ext"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Get after external edit = %v, want ErrNotFound (snapshot owner)", err)
	}
	if got, err := s.List(); err != nil || len(got) != 0 {
		t.Errorf("List after external edit = %v, %v; want an empty snapshot", got, err)
	}
}

/*
TestSnapshotOwnerWritesOverExternalEdits pins the write half: a mutation
persists the owner's whole view, so an external record does not survive it.
*/
func TestSnapshotOwnerWritesOverExternalEdits(t *testing.T) {
	dir := t.TempDir()
	s := store.New(dir)

	ext := `{"ext": {"id": "ext", "command": ["true"], "status": "pending"}}`
	if err := os.WriteFile(filepath.Join(dir, "jobs.json"), []byte(ext), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(store.Record{ID: "mine", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatal(err)
	}

	body, err := os.ReadFile(filepath.Join(dir, "jobs.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), `"ext"`) {
		t.Error(`external record "ext" survived an owner write; memory is supposed to be authoritative`)
	}
	if !strings.Contains(string(body), `"mine"`) {
		t.Error(`owner record "mine" missing from the file`)
	}
}

/*
TestStoreIsolatesCallersFromSnapshot pins the V10 edge rule: the in-memory
records are the owner's truth, so every value crossing the boundary — into
Save/Create or out of Get/List/Create — must carry its own slices and
pointers. Before V10, each operation decoded fresh JSON, which handed out
copies for free; a snapshot owner has to isolate at its edges explicitly.
*/
func TestStoreIsolatesCallersFromSnapshot(t *testing.T) {
	t.Run("Get returns a copy", func(t *testing.T) {
		s := store.New(t.TempDir())
		if err := s.Save(store.Record{
			ID: "j1", Command: []string{"echo", "hi"}, Status: job.StatusPending,
		}); err != nil {
			t.Fatalf("Save: %v", err)
		}

		got, err := s.Get("j1")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		got.Command[0] = "mutated"

		again, err := s.Get("j1")
		if err != nil {
			t.Fatalf("Get again: %v", err)
		}
		if !slices.Equal(again.Command, []string{"echo", "hi"}) {
			t.Fatalf("mutating Get's result changed the store: command = %q", again.Command)
		}
	})

	t.Run("Save copies caller slices", func(t *testing.T) {
		s := store.New(t.TempDir())
		rec := store.Record{
			ID: "j2", Command: []string{"echo"}, Resources: []string{"cpu"},
			Status: job.StatusPending,
		}
		if err := s.Save(rec); err != nil {
			t.Fatalf("Save: %v", err)
		}

		rec.Command[0] = "mutated"
		rec.Resources[0] = "gpu"

		got, err := s.Get("j2")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if !slices.Equal(got.Command, []string{"echo"}) {
			t.Errorf("mutating the caller's command changed the store: %q", got.Command)
		}
		if !slices.Equal(got.Resources, []string{"cpu"}) {
			t.Errorf("mutating the caller's resources changed the store: %q", got.Resources)
		}
	})

	t.Run("List returns copies", func(t *testing.T) {
		s := store.New(t.TempDir())
		for _, id := range []string{"j1", "j2"} {
			if err := s.Save(store.Record{
				ID: id, Command: []string{"echo"}, Resources: []string{"cpu"},
				Status: job.StatusPending,
			}); err != nil {
				t.Fatalf("Save %s: %v", id, err)
			}
		}

		list, err := s.List()
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		list[0].Command[0] = "mutated"
		list[1].Resources[0] = "gpu"

		again, err := s.List()
		if err != nil {
			t.Fatalf("List again: %v", err)
		}
		if !slices.Equal(again[0].Command, []string{"echo"}) {
			t.Errorf("mutating List's command changed the store: %q", again[0].Command)
		}
		if !slices.Equal(again[1].Resources, []string{"cpu"}) {
			t.Errorf("mutating List's resources changed the store: %q", again[1].Resources)
		}
	})

	t.Run("Create and replay return copies", func(t *testing.T) {
		s := store.New(t.TempDir())
		in := store.Record{
			ID: "j3", Command: []string{"echo"}, Resources: []string{"cpu"},
			Status: job.StatusPending, IdempotencyKey: "k",
		}
		created, _, err := s.Create(in)
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		created.Command[0] = "mutated"
		created.Resources[0] = "gpu"

		got, err := s.Get("j3")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if !slices.Equal(got.Command, []string{"echo"}) || !slices.Equal(got.Resources, []string{"cpu"}) {
			t.Fatalf("mutating Create's result changed the store: %q %q", got.Command, got.Resources)
		}

		replayIn := in
		replayIn.ID = "j3-replay" // a replay arrives with a fresh id, same key
		replay, _, err := s.Create(replayIn)
		if err != nil {
			t.Fatalf("replay Create: %v", err)
		}
		replay.Command[0] = "mutated again"

		got, err = s.Get("j3")
		if err != nil {
			t.Fatalf("Get after replay: %v", err)
		}
		if !slices.Equal(got.Command, []string{"echo"}) {
			t.Fatalf("mutating the replay's result changed the store: %q", got.Command)
		}
	})

	t.Run("Heartbeat copies the timestamp", func(t *testing.T) {
		s := store.New(t.TempDir())
		start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		if err := s.Save(store.Record{
			ID: "j4", Command: []string{"echo"}, Status: job.StatusRunning,
			LastHeartbeat: &start,
		}); err != nil {
			t.Fatalf("Save: %v", err)
		}
		beat := start.Add(time.Minute)
		if err := s.Heartbeat("j4", beat); err != nil {
			t.Fatalf("Heartbeat: %v", err)
		}

		got, err := s.Get("j4")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		*got.LastHeartbeat = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

		again, err := s.Get("j4")
		if err != nil {
			t.Fatalf("Get again: %v", err)
		}
		if !again.LastHeartbeat.Equal(beat) {
			t.Fatalf("mutating Get's heartbeat pointer changed the store: %v", again.LastHeartbeat)
		}
	})
}

// TestClaimTakesPendingRecord pins the lease identity a claim stamps: the
// attempt is counted where the budget lives, the token starts at 1, and the
// owner is recorded. The mutation probe pins isolation: a slice is a header,
// so the returned record must be a deep copy, not a view of the owner's map.
func TestClaimTakesPendingRecord(t *testing.T) {
	s := store.New(t.TempDir())
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := s.Claim("j1", "w-1", now)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if got.Status != job.StatusRunning || got.Attempts != 1 {
		t.Fatalf("claim status/attempts = %s/%d, want running/1", got.Status, got.Attempts)
	}
	if got.LeaseToken != 1 || got.LeaseOwner != "w-1" {
		t.Fatalf("lease = %d/%q, want 1/\"w-1\"", got.LeaseToken, got.LeaseOwner)
	}
	if got.LastHeartbeat == nil || !got.LastHeartbeat.Equal(now) {
		t.Fatalf("LastHeartbeat = %v, want %v", got.LastHeartbeat, now)
	}

	got.Command[0] = "evil"
	again, err := s.Get("j1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if again.Command[0] != "true" {
		t.Fatal("Claim returned a record aliasing the store's command slice")
	}
}

// TestClaimRejectsNonPendingRecord pins pending-only admission: a running or
// terminal record cannot be claimed, and a refused claim changes nothing.
func TestClaimRejectsNonPendingRecord(t *testing.T) {
	s := store.New(t.TempDir())
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := s.Claim("j1", "w-1", now); err != nil {
		t.Fatalf("first Claim: %v", err)
	}

	if _, err := s.Claim("j1", "w-2", now); err == nil {
		t.Fatal("second Claim succeeded on a running record")
	}
	got, err := s.Get("j1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.LeaseToken != 1 || got.LeaseOwner != "w-1" || got.Attempts != 1 {
		t.Fatalf("refused claim mutated the record: %+v", got)
	}
}

// TestClaimSurvivesRestart pins the reason the token is persisted: a fresh
// Store constructed after a restart still sees the lease it never issued, so a
// remote worker's heartbeat can still be fenced against it.
func TestClaimSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	if _, _, err := store.New(dir).Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := store.New(dir).Claim("j1", "w-1", now); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	got, err := store.New(dir).Get("j1")
	if err != nil {
		t.Fatalf("Get after restart: %v", err)
	}
	if got.Status != job.StatusRunning || got.LeaseToken != 1 || got.LeaseOwner != "w-1" {
		t.Fatalf("after restart = %s/%d/%q, want running/1/\"w-1\"", got.Status, got.LeaseToken, got.LeaseOwner)
	}
}

// TestSavePreservesLeaseFields pins field ownership: Save carries whole
// records from workers and recovery, so a stale copy must never rewrite the
// lease the store itself issued — the whole fence depends on it.
func TestSavePreservesLeaseFields(t *testing.T) {
	s := store.New(t.TempDir())
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	claimed, err := s.Claim("j1", "w-1", now)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	evil := claimed
	evil.LeaseToken = 99
	evil.LeaseOwner = "evil"
	evil.LastHeartbeat = nil
	if err := s.Save(evil); err != nil {
		t.Fatalf("Save: %v", err)
	}

	got, err := s.Get("j1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.LeaseToken != 1 || got.LeaseOwner != "w-1" {
		t.Fatalf("Save rewrote the lease: token %d owner %q", got.LeaseToken, got.LeaseOwner)
	}
	if got.LastHeartbeat == nil || !got.LastHeartbeat.Equal(now) {
		t.Fatalf("Save rewrote the heartbeat: %v", got.LastHeartbeat)
	}
}

// TestTouchRejectsStaleToken pins the fence on the heartbeat path: only the
// holder of the current token may extend a lease. A stale worker's heartbeat
// must be refused, or a zombie could keep a requeued record looking alive.
func TestTouchRejectsStaleToken(t *testing.T) {
	s := store.New(t.TempDir())
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := s.Claim("j1", "w-1", now); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	if err := s.Touch("j1", 2, now.Add(time.Second)); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("Touch(stale token) = %v, want ErrLeaseLost", err)
	}
	got, err := s.Get("j1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !got.LastHeartbeat.Equal(now) {
		t.Fatalf("stale Touch moved the heartbeat to %v, want %v", got.LastHeartbeat, now)
	}
}

// TestTouchRejectsNonRunningRecord pins the liveness half of the contract:
// Touch only maintains a lease that exists. A pending record has no attempt to
// keep alive, so it must answer ErrNotRunning; a running one gets its
// LastHeartbeat refreshed — the signal every TTL check reads.
func TestTouchRejectsNonRunningRecord(t *testing.T) {
	s := store.New(t.TempDir())
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := s.Touch("j1", 0, now); !errors.Is(err, store.ErrNotRunning) {
		t.Fatalf("Touch(pending) = %v, want ErrNotRunning", err)
	}
	if _, err := s.Claim("j1", "w-1", now); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	later := now.Add(time.Second)
	if err := s.Touch("j1", 1, later); err != nil {
		t.Fatalf("Touch(running) error: %v", err)
	}
	got, err := s.Get("j1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.LastHeartbeat == nil || !got.LastHeartbeat.Equal(later) {
		t.Fatalf("LastHeartbeat = %v, want %v", got.LastHeartbeat, later)
	}
}

// TestFinishSuccessCompletesLease pins the success exit: the attempt settles
// as succeeded with its result persisted, the owner is cleared (the lease is
// spent), and the token is NOT bumped — Finish has no successor to fence, so
// leaving the number alone keeps the history monotonic.
func TestFinishSuccessCompletesLease(t *testing.T) {
	s := store.New(t.TempDir())
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := s.Claim("j1", "w-1", now); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	got, err := s.Finish("j1", 1, now.Add(time.Second), store.Outcome{
		Succeeded: true,
		Result:    executor.Result{ExitCode: 0, Stdout: "ok"},
	})
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if got.Status != job.StatusSucceeded || got.Result.Stdout != "ok" {
		t.Fatalf("finish = %s/%q, want succeeded/\"ok\"", got.Status, got.Result.Stdout)
	}
	if got.LeaseOwner != "" || got.LeaseToken != 1 {
		t.Fatalf("lease after finish = %d/%q, want 1/\"\"", got.LeaseToken, got.LeaseOwner)
	}
}

// TestFinishFailureSchedulesRetry pins the server-side backoff contract: a
// failed attempt with a RetryAt goes back to pending with ReadyAt set — the
// budget (Attempts) is untouched because the next Claim counts the attempt —
// and the owner is cleared so the record carries no dead lease into the queue.
func TestFinishFailureSchedulesRetry(t *testing.T) {
	s := store.New(t.TempDir())
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := s.Claim("j1", "w-1", now); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	retryAt := now.Add(100 * time.Millisecond)
	got, err := s.Finish("j1", 1, now.Add(time.Second), store.Outcome{Err: "exit 1", RetryAt: &retryAt})
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if got.Status != job.StatusPending {
		t.Fatalf("status = %s, want pending", got.Status)
	}
	if got.ReadyAt == nil || !got.ReadyAt.Equal(retryAt) {
		t.Fatalf("ReadyAt = %v, want %v", got.ReadyAt, retryAt)
	}
	if got.LeaseOwner != "" {
		t.Fatalf("LeaseOwner = %q, want cleared", got.LeaseOwner)
	}
	if got.Attempts != 1 {
		t.Fatalf("Attempts = %d, want 1 (unchanged by Finish)", got.Attempts)
	}
	if got.Err != "exit 1" {
		t.Fatalf("Err = %q, want \"exit 1\"", got.Err)
	}
}

// TestFinishFailureWithoutRetryFails pins the exhausted exit: no RetryAt
// means the server already adjudicated the budget, so the record is failed
// and carries the attempt's error for whoever reads the API next.
func TestFinishFailureWithoutRetryFails(t *testing.T) {
	s := store.New(t.TempDir())
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := s.Claim("j1", "w-1", now); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	got, err := s.Finish("j1", 1, now.Add(time.Second), store.Outcome{Err: "exit 1"})
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if got.Status != job.StatusFailed || got.Err != "exit 1" {
		t.Fatalf("finish = %s/%q, want failed/\"exit 1\"", got.Status, got.Err)
	}
}

// TestFinishRejectsStaleOrNonRunning pins both refusal paths in one place:
// the fence (stale token → ErrLeaseLost) and the liveness check (a record
// with no lease to spend → ErrNotRunning). Neither may mutate the record.
func TestFinishRejectsStaleOrNonRunning(t *testing.T) {
	s := store.New(t.TempDir())
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := s.Finish("j1", 0, now, store.Outcome{Succeeded: true}); !errors.Is(err, store.ErrNotRunning) {
		t.Fatalf("Finish(pending) = %v, want ErrNotRunning", err)
	}
	if _, err := s.Claim("j1", "w-1", now); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if _, err := s.Finish("j1", 2, now, store.Outcome{Succeeded: true}); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("Finish(stale) = %v, want ErrLeaseLost", err)
	}
}

// TestClaimAfterRetryBumpsToken pins the re-claim fence: each Claim issues a
// fresh token, so a zombie from the first attempt is fenced out of the
// second. The token is the whole safety story of at-least-once delivery.
func TestClaimAfterRetryBumpsToken(t *testing.T) {
	s := store.New(t.TempDir())
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := s.Claim("j1", "w-1", now); err != nil {
		t.Fatalf("first Claim: %v", err)
	}
	retryAt := now.Add(time.Second)
	if _, err := s.Finish("j1", 1, now, store.Outcome{Err: "exit 1", RetryAt: &retryAt}); err != nil {
		t.Fatalf("Finish: %v", err)
	}

	got, err := s.Claim("j1", "w-2", retryAt)
	if err != nil {
		t.Fatalf("second Claim: %v", err)
	}
	if got.LeaseToken != 2 || got.LeaseOwner != "w-2" || got.Attempts != 2 {
		t.Fatalf("reclaim = token %d owner %q attempts %d, want 2/\"w-2\"/2", got.LeaseToken, got.LeaseOwner, got.Attempts)
	}
}

// TestExpireRequeuesWithFreshToken pins live recovery as one atomic step: the
// token is bumped in the same critical section that requeues the record, so
// the expired worker's identity is dead the instant the record goes back to
// pending. A requeued record carrying its old owner would let that worker's
// heartbeat keep it looking alive — the exact zombie the fence exists to stop.
func TestExpireRequeuesWithFreshToken(t *testing.T) {
	s := store.New(t.TempDir())
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := s.Claim("j1", "w-1", now); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	retryAt := now.Add(time.Second)
	got, err := s.Expire("j1", &retryAt)
	if err != nil {
		t.Fatalf("Expire: %v", err)
	}
	if got.Status != job.StatusPending {
		t.Fatalf("status = %s, want pending", got.Status)
	}
	if got.ReadyAt == nil || !got.ReadyAt.Equal(retryAt) {
		t.Fatalf("ReadyAt = %v, want %v", got.ReadyAt, retryAt)
	}
	if got.LeaseOwner != "" || got.LeaseToken != 2 {
		t.Fatalf("lease = %d/%q, want 2/\"\"", got.LeaseToken, got.LeaseOwner)
	}
	if got.Attempts != 1 {
		t.Fatalf("Attempts = %d, want 1 (expiry does not refund or spend a retry)", got.Attempts)
	}
}

// TestExpireExhaustedFails pins the other expiry exit: with no retry left the
// record fails instead of requeueing — the same adjudication Recover makes at
// boot, now applied to a lease that went silent mid-flight.
func TestExpireExhaustedFails(t *testing.T) {
	s := store.New(t.TempDir())
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := s.Claim("j1", "w-1", now); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	got, err := s.Expire("j1", nil)
	if err != nil {
		t.Fatalf("Expire: %v", err)
	}
	if got.Status != job.StatusFailed || got.LeaseOwner != "" {
		t.Fatalf("expire = %s/%q, want failed/\"\"", got.Status, got.LeaseOwner)
	}
}

// TestExpireRejectsNonRunning pins the liveness guard: expiry only reaps a
// lease that exists. Anything not running answers ErrNotRunning and is left
// untouched — the sweeper treats that as "someone else already settled it".
func TestExpireRejectsNonRunning(t *testing.T) {
	s := store.New(t.TempDir())
	if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	if _, err := s.Expire("j1", nil); !errors.Is(err, store.ErrNotRunning) {
		t.Fatalf("Expire(pending) = %v, want ErrNotRunning", err)
	}
	if _, err := s.Get("j1"); err != nil {
		t.Fatalf("Get: %v", err)
	}
}

// TestCancelLeaseFromPendingAndRunning pins server-side cancellation: the only
// path that moves pending→cancelled, so a cancel can beat a remote claim, and
// the running exit that clears the owner before the record turns terminal.
// Both bump the token, fencing any in-flight attempt out of the next write.
func TestCancelLeaseFromPendingAndRunning(t *testing.T) {
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)

	t.Run("pending", func(t *testing.T) {
		s := store.New(t.TempDir())
		if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
			t.Fatalf("Create: %v", err)
		}
		got, err := s.CancelLease("j1")
		if err != nil {
			t.Fatalf("CancelLease: %v", err)
		}
		if got.Status != job.StatusCancelled || got.LeaseOwner != "" || got.LeaseToken != 1 {
			t.Fatalf("cancel = %s/%q/%d, want cancelled/\"\"/1", got.Status, got.LeaseOwner, got.LeaseToken)
		}
	})

	t.Run("running", func(t *testing.T) {
		s := store.New(t.TempDir())
		if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
			t.Fatalf("Create: %v", err)
		}
		if _, err := s.Claim("j1", "w-1", now); err != nil {
			t.Fatalf("Claim: %v", err)
		}
		got, err := s.CancelLease("j1")
		if err != nil {
			t.Fatalf("CancelLease: %v", err)
		}
		if got.Status != job.StatusCancelled || got.LeaseOwner != "" || got.LeaseToken != 2 {
			t.Fatalf("cancel = %s/%q/%d, want cancelled/\"\"/2", got.Status, got.LeaseOwner, got.LeaseToken)
		}
	})
}

// TestFenceInvariantNoLeaseOnPending pins the invariant every recovery path
// must preserve: a record that is not running carries no lease owner. This is
// the property a Save-based sweep would silently break — sweeping with a
// whole-record Save leaves the dead identity behind on the requeued record —
// so it is asserted across every path that returns a lease to the queue.
func TestFenceInvariantNoLeaseOnPending(t *testing.T) {
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	paths := map[string]func(t *testing.T, s *store.Store){
		"expire": func(t *testing.T, s *store.Store) {
			if _, err := s.Claim("j1", "w-1", now); err != nil {
				t.Fatalf("Claim: %v", err)
			}
			retryAt := now.Add(time.Second)
			if _, err := s.Expire("j1", &retryAt); err != nil {
				t.Fatalf("Expire: %v", err)
			}
		},
		"finish-retry": func(t *testing.T, s *store.Store) {
			if _, err := s.Claim("j1", "w-1", now); err != nil {
				t.Fatalf("Claim: %v", err)
			}
			retryAt := now.Add(time.Second)
			if _, err := s.Finish("j1", 1, now, store.Outcome{Err: "exit 1", RetryAt: &retryAt}); err != nil {
				t.Fatalf("Finish: %v", err)
			}
		},
		"cancel-pending": func(t *testing.T, s *store.Store) {
			if _, err := s.CancelLease("j1"); err != nil {
				t.Fatalf("CancelLease: %v", err)
			}
		},
	}
	for name, path := range paths {
		t.Run(name, func(t *testing.T) {
			s := store.New(t.TempDir())
			if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
				t.Fatalf("Create: %v", err)
			}
			path(t, s)

			all, err := s.List()
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			for _, rec := range all {
				if rec.Status != job.StatusRunning && rec.LeaseOwner != "" {
					t.Errorf("%s record %s carries LeaseOwner %q; only a running record may own a lease",
						rec.Status, rec.ID, rec.LeaseOwner)
				}
			}
		})
	}
}

// TestExpireClonesReadyAt pins edge isolation for the new field: ReadyAt is a
// pointer, so the returned record must carry its own clone. Otherwise a caller
// could move the store's requeue clock through the value it was handed.
func TestExpireClonesReadyAt(t *testing.T) {
	s := store.New(t.TempDir())
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	if _, _, err := s.Create(store.Record{ID: "j1", Command: []string{"true"}, Status: job.StatusPending}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := s.Claim("j1", "w-1", now); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	retryAt := now.Add(time.Second)
	got, err := s.Expire("j1", &retryAt)
	if err != nil {
		t.Fatalf("Expire: %v", err)
	}

	later := retryAt.Add(time.Hour)
	*got.ReadyAt = later

	again, err := s.Get("j1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !again.ReadyAt.Equal(retryAt) {
		t.Fatalf("mutating Expire's ReadyAt moved the store's clock to %v, want %v", again.ReadyAt, retryAt)
	}
}
