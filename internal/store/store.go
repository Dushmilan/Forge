// Package store persists job records in a single JSON file.
//
// V1 storage is deliberately dumb: one file, one mutex, atomic renames.
// Databases and concurrent-writer stories belong to later versions — the
// ladder pulls them in when a real need does.
//
// V10 makes the Store a snapshot owner: New reads jobs.json once and the
// in-memory map is authoritative from then on; the file is durability, not
// the source of truth. An external writer that edits the file behind a
// running instance is invisible — Forge is a single-owner process.
//
// V11 keeps that one-owner pin and enforces it at the edges: execution may
// span many worker processes, but only this process writes jobs.json. Leases
// (token, owner, heartbeat age) let it hand execution out without ever
// sharing the file. Multiple writers of jobs.json remain a future version,
// not this one.
package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/Dushmilan/Forge/internal/executor"
	"github.com/Dushmilan/Forge/internal/job"
)

// ErrNotFound is the sentinel callers test with errors.Is. Wrapping it with
// the id keeps the message human-readable while preserving identity — the
// same %w idiom V0's job.ErrInvalidJob uses.
var ErrNotFound = errors.New("store: not found")

// ErrNotRunning is returned by Heartbeat when the record exists but is no
// longer running: the caller's tick arrived after the job ended. It is a
// sentinel because "stop heartbeating" is a normal outcome, not a failure.
var ErrNotRunning = errors.New("store: job not running")

// ErrLeaseLost reports that a lease-scoped write lost its fence: the token the
// caller presented is not the record's current token, so someone else owns the
// attempt now. Sentinels let the remote worker distinguish "you were fenced
// out, abandon the attempt" (409) from a real failure.
var ErrLeaseLost = errors.New("store: lease token rejected")

// Record is a Job's persisted life story: what was asked for, where it ended
// up, and what came back. Err is a string (not error) because it must
// survive JSON: errors don't round-trip, their messages do.
type Record struct {
	ID      string          `json:"id"`
	Command []string        `json:"command"`
	Status  job.Status      `json:"status"`
	Result  executor.Result `json:"result,omitempty"`
	Err     string          `json:"error,omitempty"`
	// Attempts counts executions started. A retried job ends with more than
	// one; a job cancelled before it ever started stays at zero.
	Attempts int `json:"attempts,omitempty"`
	/*
		A pointer, not time.Time: nil means "this job has never run" and is
		omitted from JSON, while a zero time.Time would serialize as
		0001-01-01T00:00:00Z on every pending job. encoding/json follows the
		pointer, so the field is both honest and absent when unknown.
	*/
	LastHeartbeat *time.Time `json:"last_heartbeat,omitempty"`
	/*
		IdempotencyKey is the client's identity for this submission. Opaque
		bytes: no trimming, no normalization. omitempty keeps every file
		written before V6 byte-identical, so old stores load unchanged.
	*/
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	/*
		Priority and Resources are admission-time intent, like the key: the
		client decides them once and the worker only carries them around.
		Both are omitempty so a normal, resource-free record serializes
		exactly as it did in V6 — old files stay byte-identical.
	*/
	Priority  job.Priority `json:"priority,omitempty"`
	Resources []string     `json:"resources,omitempty"`
	/*
		Lease identity, V11: present only while a fleet executes the job. A
		monotonic token is the fence — every later lease state bumps it, so
		any write presenting an older token is rejected even if it arrives
		late or doubly. All three are omitempty so V10 files stay
		byte-identical, and insertLocked keeps them store-owned: a stale
		whole-record Save must never rewrite the lease the store issued.
	*/
	LeaseToken int64      `json:"lease_token,omitempty"`
	LeaseOwner string     `json:"lease_owner,omitempty"`
	ReadyAt    *time.Time `json:"ready_at,omitempty"`
}

/*
cloneRecord copies the reference-bearing fields — Command, Resources, and the
heartbeat pointer — so no caller can reach the owner's authoritative values
through a shared slice or pointer. JSON decoding used to hand out copies for
free on every operation; a snapshot owner must make isolation explicit at its
edges instead: every Record entering the store and every Record leaving it
passes through here.
*/
func cloneRecord(r Record) Record {
	r.Command = slices.Clone(r.Command)
	r.Resources = slices.Clone(r.Resources)
	if r.LastHeartbeat != nil {
		at := *r.LastHeartbeat
		r.LastHeartbeat = &at
	}
	if r.ReadyAt != nil {
		at := *r.ReadyAt
		r.ReadyAt = &at
	}
	return r
}

// Store reads and writes <dir>/jobs.json. The zero construction is New;
// the mutex makes the read-modify-write cycle atomic across net/http's
// per-request goroutines (see Save).
type Store struct {
	mu  sync.Mutex
	dir string
	// records is the owner's authoritative view, loaded once by New.
	records map[string]Record
	// loadErr is sticky: a file that could not be read at construction must
	// fail every operation rather than be overwritten by a later write.
	loadErr error
}

// New returns a Store rooted at dir. It loads jobs.json eagerly, once: the
// file may not exist (an empty store is the honest answer) and constructing
// can still never fail, but an unreadable or corrupt file is remembered in
// loadErr and fails every operation instead of being silently overwritten.
func New(dir string) *Store {
	s := &Store{dir: dir}
	m, err := s.load()
	if err != nil {
		s.loadErr = err
		return s
	}
	s.records = m
	return s
}

// path is the one file this Store owns.
func (s *Store) path() string {
	return filepath.Join(s.dir, "jobs.json")
}

// load reads the current map. A missing file is not an error: it means
// nothing has been saved yet, so an empty map is the honest answer. A
// *corrupt* file IS an error — overwriting data we cannot read would lose
// it silently.
func (s *Store) load() (map[string]Record, error) {
	b, err := os.ReadFile(s.path())
	if errors.Is(err, fs.ErrNotExist) {
		return map[string]Record{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("store: read %s: %w", s.path(), err)
	}
	var m map[string]Record
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("store: decode %s: %w", s.path(), err)
	}
	/*
		`null` decodes into a nil map without an error, and the next Save
		would panic assigning into it. A store must be a JSON object; a nil
		map is corruption with a misleading "empty" face, so reject it here
		where the file is read.
	*/
	if m == nil {
		return nil, fmt.Errorf("store: decode %s: expected a JSON object, got null", s.path())
	}
	return m, nil
}

// Save merges r into the store's in-memory view and persists it.
//
// The mutex serializes the whole read-modify-write: net/http runs each
// request on its own goroutine, so two concurrent Saves would each read the
// same old map and the loser's record would vanish. The read half now runs
// against memory — the file is written for durability, not re-read here.
//
// The write is atomic on POSIX: marshal to jobs.json.tmp, then rename over
// the destination. A crash mid-write leaves the old file intact instead of
// a half-written one.
func (s *Store) Save(r Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.loadErr != nil {
		return s.loadErr
	}
	r = cloneRecord(r)
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return fmt.Errorf("store: create %s: %w", s.dir, err)
	}
	m := s.records
	/*
		Save is the update path. A new keyed record must go through Create,
		or it would bypass the uniqueness check and quietly duplicate a key.
		Unkeyed seeds stay allowed: that is how V1–V5 tests and direct setup
		build a store.
	*/
	if _, exists := m[r.ID]; !exists && r.IdempotencyKey != "" {
		return fmt.Errorf("store: job %q: Save cannot create a keyed record; use Create", r.ID)
	}
	return s.insertLocked(m, r)
}

/*
Create inserts r unless a stored record already carries its key. It is the
admission path (POST /jobs asks "may this become a record?"); Save stays the
update path for records that already exist.

The check and the insert share s.mu, so two concurrent duplicates cannot both
observe "key absent" and both write: the loser sees the winner's record. The
index is derived from the in-memory map rather than stored beside it, which
keeps the owner's view a single source of truth at the cost of an O(n) scan
per keyed submit — a later candidate, not V10's target.
*/
func (s *Store) Create(r Record) (Record, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.loadErr != nil {
		return Record{}, false, s.loadErr
	}
	r = cloneRecord(r)
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return Record{}, false, fmt.Errorf("store: create %s: %w", s.dir, err)
	}
	m := s.records
	/*
		Create never updates: an id that already exists is a caller bug, and
		overwriting it here would let a keyed admission silently replace a
		record while keeping the old key — response, queue and file
		disagreeing at once. Updates belong to Save.
	*/
	if _, exists := m[r.ID]; exists {
		return Record{}, false, fmt.Errorf("store: job %q already exists", r.ID)
	}
	if r.IdempotencyKey != "" {
		ids, err := keyIndex(m)
		if err != nil {
			return Record{}, false, err
		}
		if id, ok := ids[r.IdempotencyKey]; ok {
			return cloneRecord(m[id]), false, nil
		}
	}
	if err := s.insertLocked(m, r); err != nil {
		return Record{}, false, err
	}
	return cloneRecord(r), true, nil
}

/*
keyIndex derives key → id from the records. Building a map is what makes a
duplicate visible: two records claiming one key is corruption, and reporting
both ids is the only answer that does not silently drop a job.
*/
func keyIndex(m map[string]Record) (map[string]string, error) {
	ids := make(map[string]string, len(m))
	for id, rec := range m {
		if rec.IdempotencyKey == "" {
			continue
		}
		if other, ok := ids[rec.IdempotencyKey]; ok {
			return nil, fmt.Errorf("store: duplicate idempotency key %q on jobs %q and %q",
				rec.IdempotencyKey, other, id)
		}
		ids[rec.IdempotencyKey] = id
	}
	return ids, nil
}

/*
insertLocked validates and stores r in the owner's map, then writes once.
Save and Create both funnel through here so the state machine and the
field-ownership rules exist in exactly one place.

The state machine is checked where the transition becomes durable: the stored
record is read inside the same critical section as the write, so no caller can
slip a different status in between validation and persistence. A record that
does not exist yet is a seed, not a transition — V1's tests and direct test
setup save terminal records first.

There is no rollback: a failed write leaves the change in memory, and the
next successful write persists it — memory is the owner's truth.
*/
func (s *Store) insertLocked(m map[string]Record, r Record) error {
	if cur, ok := m[r.ID]; ok {
		if !cur.Status.CanTransition(r.Status) {
			return fmt.Errorf("store: job %q: %w: %s -> %s",
				r.ID, job.ErrInvalidTransition, cur.Status, r.Status)
		}
		/*
			Field ownership: Save carries whole records from the worker and
			recovery, so it must never write the fields it does not own. A
			stale snapshot that predates the heartbeat or the key would
			otherwise erase liveness or identity, and one that predates
			admission would silently demote a high-priority job to normal.
			The lease fields are the V11 addition: claimed state is written
			only by Claim/Touch/Finish/Expire, so a legal same→same Save from
			a stale worker copy cannot revert a lease or make a requeued
			record look owned.
		*/
		r.LastHeartbeat = cur.LastHeartbeat
		r.IdempotencyKey = cur.IdempotencyKey
		r.Priority = cur.Priority
		r.Resources = cur.Resources
		r.LeaseToken = cur.LeaseToken
		r.LeaseOwner = cur.LeaseOwner
		r.ReadyAt = cur.ReadyAt
	}
	m[r.ID] = r
	return s.writeLocked(m)
}

/*
writeLocked persists the whole map. The suffix documents the locking contract:
every caller already holds s.mu, so two writers can never interleave a read,
a modify, and a write. tmp+rename is the atomicity: a crash leaves the old
file, never a half-written one.
*/
func (s *Store) writeLocked(m map[string]Record) error {
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return fmt.Errorf("store: encode: %w", err)
	}
	tmp := s.path() + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return fmt.Errorf("store: write temp: %w", err)
	}
	if err := os.Rename(tmp, s.path()); err != nil {
		return fmt.Errorf("store: rename: %w", err)
	}
	return nil
}

/*
Claim admits one pending record to one worker and stamps its lease identity.
It is the only way a record becomes running in V11: the attempt is counted
here because the retry budget is server-owned, the token is bumped per claim
(a monotonic fence — any older token is dead the moment another claim lands),
and the owner is recorded so expiry knows whose silence to judge.

The pending check, the mutation and the write share s.mu, so two racing
workers cannot both observe "pending" and both win: the loser sees running
and is refused. The mutation happens on a local copy; a refused claim leaves
the stored record untouched.
*/
func (s *Store) Claim(id, owner string, now time.Time) (Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.loadErr != nil {
		return Record{}, s.loadErr
	}
	m := s.records
	cur, ok := m[id]
	if !ok {
		return Record{}, fmt.Errorf("store: job %q: %w", id, ErrNotFound)
	}
	if cur.Status != job.StatusPending {
		return Record{}, fmt.Errorf("store: job %q is %s: %w", id, cur.Status, job.ErrInvalidTransition)
	}
	cur.Status = job.StatusRunning
	cur.Attempts++
	cur.LastHeartbeat = &now
	cur.LeaseToken++
	cur.LeaseOwner = owner
	cur.ReadyAt = nil
	m[id] = cur
	if err := s.writeLocked(m); err != nil {
		return Record{}, err
	}
	return cloneRecord(cur), nil
}

/*
Outcome describes how one leased attempt ended. The server — not the worker —
decides whether a failure retries: Succeeded settles the record, a failure
with RetryAt goes back to pending at that instant (the persisted backoff),
and a failure without one is final. Keeping the decision on this side of the
wire means a worker that dies cannot lose the retry budget.
*/
type Outcome struct {
	Result    executor.Result
	Err       string
	Succeeded bool
	RetryAt   *time.Time
}

/*
Touch renews one record's lease. It is Heartbeat with a fence: the token must
match the one the current claim issued, so a zombie from an expired attempt
cannot keep a requeued record looking alive — ErrLeaseLost is what turns a
remote heartbeat into a kill signal. A pending record has no attempt to keep
alive, so it answers ErrNotRunning.
*/
func (s *Store) Touch(id string, token int64, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.loadErr != nil {
		return s.loadErr
	}
	m := s.records
	r, ok := m[id]
	if !ok {
		return fmt.Errorf("store: job %q: %w", id, ErrNotFound)
	}
	if r.Status != job.StatusRunning {
		return fmt.Errorf("store: job %q is %s: %w", id, r.Status, ErrNotRunning)
	}
	if r.LeaseToken != token {
		return fmt.Errorf("store: job %q lease token %d: %w", id, token, ErrLeaseLost)
	}
	r.LastHeartbeat = &now
	m[id] = r
	return s.writeLocked(m)
}

/*
Finish settles one leased attempt and is the fence's payoff: a result with a
stale token is refused, so an abandoned zombie can never overwrite the work
of the attempt that replaced it. Success lands in succeeded; a failure with
RetryAt returns to pending with ReadyAt set (Attempts stays as the budget,
the next Claim counts the next attempt); every other failure is final. The
owner is cleared on every exit — a record leaving running carries no lease —
but the token is left alone, keeping its history monotonic for the next fence.
*/
func (s *Store) Finish(id string, token int64, now time.Time, o Outcome) (Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.loadErr != nil {
		return Record{}, s.loadErr
	}
	m := s.records
	r, ok := m[id]
	if !ok {
		return Record{}, fmt.Errorf("store: job %q: %w", id, ErrNotFound)
	}
	if r.Status != job.StatusRunning {
		return Record{}, fmt.Errorf("store: job %q is %s: %w", id, r.Status, ErrNotRunning)
	}
	if r.LeaseToken != token {
		return Record{}, fmt.Errorf("store: job %q lease token %d: %w", id, token, ErrLeaseLost)
	}
	r.Result = o.Result
	r.Err = o.Err
	r.LastHeartbeat = &now
	r.LeaseOwner = ""
	switch {
	case o.Succeeded:
		r.Status = job.StatusSucceeded
		r.ReadyAt = nil
	case o.RetryAt != nil:
		// Copy the caller's instant: the store must not alias caller memory
		// (a slice header and a pointer are the same Go lesson — share the
		// pointee and the caller can rewrite the owner's truth).
		retryAt := *o.RetryAt
		r.Status = job.StatusPending
		r.ReadyAt = &retryAt
	default:
		r.Status = job.StatusFailed
		r.ReadyAt = nil
	}
	m[id] = r
	if err := s.writeLocked(m); err != nil {
		return Record{}, err
	}
	return cloneRecord(r), nil
}

/*
Expire reaps one silent lease and hands the record back to the queue — live
recovery, and the step a whole-record Save cannot do safely. Bumping the token
and clearing the owner happen in the same critical section as the status
change, so the instant the record is pending again its old worker is already
fenced out (the fence invariant: no non-running record carries a LeaseOwner).
A non-running record answers ErrNotRunning — someone else settled it first,
and the sweeper simply moves on.
*/
func (s *Store) Expire(id string, retryAt *time.Time) (Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.loadErr != nil {
		return Record{}, s.loadErr
	}
	m := s.records
	r, ok := m[id]
	if !ok {
		return Record{}, fmt.Errorf("store: job %q: %w", id, ErrNotFound)
	}
	if r.Status != job.StatusRunning {
		return Record{}, fmt.Errorf("store: job %q is %s: %w", id, r.Status, ErrNotRunning)
	}
	r.LeaseToken++
	r.LeaseOwner = ""
	if retryAt != nil {
		// Copy the instant, not the pointer: a *time.Time is one word, so a
		// caller-held pointer would let the caller move the store's clock.
		at := *retryAt
		r.Status = job.StatusPending
		r.ReadyAt = &at
	} else {
		r.Status = job.StatusFailed
		r.ReadyAt = nil
	}
	m[id] = r
	if err := s.writeLocked(m); err != nil {
		return Record{}, err
	}
	return cloneRecord(r), nil
}

/*
CancelLease is the server-side cancel path for fleet records. It is the only
mutation that moves pending→cancelled, which is what lets a cancel beat a
remote claim; on a running record it turns the lease terminal and bumps the
token so the in-flight attempt's next heartbeat or result is fenced out. A
terminal record answers ErrNotRunning — cancelling twice is not an error worth
retrying, and the API has already checked Terminal.
*/
func (s *Store) CancelLease(id string) (Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.loadErr != nil {
		return Record{}, s.loadErr
	}
	m := s.records
	r, ok := m[id]
	if !ok {
		return Record{}, fmt.Errorf("store: job %q: %w", id, ErrNotFound)
	}
	if r.Status.Terminal() {
		return Record{}, fmt.Errorf("store: job %q is %s: %w", id, r.Status, ErrNotRunning)
	}
	r.Status = job.StatusCancelled
	r.LeaseToken++
	r.LeaseOwner = ""
	r.ReadyAt = nil
	m[id] = r
	if err := s.writeLocked(m); err != nil {
		return Record{}, err
	}
	return cloneRecord(r), nil
}

/*
Heartbeat advances one record's liveness without touching status, result, or
attempts. It exists so the heartbeat goroutine and the worker never write the
same fields: two writers, one mutex, no lost update.
*/
func (s *Store) Heartbeat(id string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.loadErr != nil {
		return s.loadErr
	}
	m := s.records
	r, ok := m[id]
	if !ok {
		return fmt.Errorf("store: job %q: %w", id, ErrNotFound)
	}
	if r.Status != job.StatusRunning {
		return fmt.Errorf("store: job %q is %s: %w", id, r.Status, ErrNotRunning)
	}
	r.LastHeartbeat = &at
	m[id] = r
	return s.writeLocked(m)
}

/*
List returns a deterministic snapshot. sort.Slice is deliberate: Go randomizes
map iteration, and recovery must repair records in the same order every run.
*/
func (s *Store) List() ([]Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.loadErr != nil {
		return nil, s.loadErr
	}
	m := s.records
	out := make([]Record, 0, len(m))
	for _, r := range m {
		out = append(out, cloneRecord(r))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// Get returns the record for id, or a wrapped ErrNotFound.
func (s *Store) Get(id string) (Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.loadErr != nil {
		return Record{}, s.loadErr
	}
	r, ok := s.records[id]
	if !ok {
		return Record{}, fmt.Errorf("store: job %q: %w", id, ErrNotFound)
	}
	return cloneRecord(r), nil
}
