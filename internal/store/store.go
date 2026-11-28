// Package store persists job records in a single JSON file.
//
// V1 storage is deliberately dumb: one file, one mutex, atomic renames.
// Databases and concurrent-writer stories belong to later versions — the
// ladder pulls them in when a real need does.
//
// V10 makes the Store a snapshot owner: New reads jobs.json once and the
// in-memory map is authoritative from then on; the file is durability, not
// the source of truth. An external writer that edits the file behind a
// running instance is invisible — Forge is a single-owner process until
// V11's distributed state.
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
		*/
		r.LastHeartbeat = cur.LastHeartbeat
		r.IdempotencyKey = cur.IdempotencyKey
		r.Priority = cur.Priority
		r.Resources = cur.Resources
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
