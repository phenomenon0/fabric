// Package store is the coordinator's SQLite: BLUEPRINT §5.2's schema and
// §5.3's seven statements, which together are the protocol. Every worker-driven
// write carries the lease epoch and the worker id in its WHERE clause, and
// RowsAffected() != 1 is the only signal that means LEASE_LOST (Invariant I).
package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
	_ "modernc.org/sqlite"

	"github.com/phenomenon0/fabric/internal/res"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// ErrLeaseLost is the fence firing: the row was not in the state this worker
// and epoch were allowed to change. It is deliberately a plain sentinel rather
// than a *fabric.Error — the root package owns that vocabulary and imports this
// one — and the coordinator translates it to LEASE_LOST on the wire.
var ErrLeaseLost = errors.New("fabric/store: lease lost")

// ErrNotFound is §4.2's NOT_FOUND: this coordinator has no such task.
var ErrNotFound = errors.New("fabric/store: task not found")

// ErrUnauthorized is §B.3.3's refusal of a decision statement (Resume/Reject)
// to a caller whose identity is neither the task's principal nor an operator
// (§9.4's UNAUTHORIZED, BLUEPRINT §4.2). Like the other two it is a plain
// sentinel — the root package translates it to its own §4.2 vocabulary — and
// the denial is always journaled as a task_events row before it is returned.
var ErrUnauthorized = errors.New("fabric/store: unauthorized")

// Store owns two pools over one file.
//
// w is the single writer: SetMaxOpenConns(1) plus _txlock=immediate, so a
// transaction takes the write lock at BEGIN instead of discovering it needs one
// halfway through (the deferred→write upgrade is the SQLITE_BUSY that no
// busy_timeout can wait out, because the waiter already holds a read lock).
// r is a read-only pool so Watch, Await and the HTTP surface never queue behind
// the scheduler's writes.
type Store struct {
	w, r            *sql.DB
	journal         *journalState
	projectionFresh bool

	// txns counts the write transactions this store has begun. It is an
	// instrument, not bookkeeping: §5.3's whole reason for batching RENEW is
	// one transaction per worker per tick instead of one per running task, and
	// a claim about fsyncs that nothing measures is a claim that rots.
	//
	// ponytail: it counts explicit BEGINs, not SQLite's implicit
	// one-per-statement transactions. Every multi-statement write in this
	// package goes through begin(), which is what the batching claim is about.
	txns atomic.Uint64

	// closed is set by Close before either pool is torn down, so a Watch
	// goroutine still in flight can tell an orderly shutdown from a read that
	// actually failed. Without it every Close with a live watcher printed an
	// ERROR ("sql: database is closed", or "disk I/O error" once the file is
	// gone) on the happy path, which is how a real one gets skimmed past.
	closed atomic.Bool
	// done is closed with Store.Close so a watcher using a caller-owned
	// background context cannot remain parked forever on its in-process wake
	// channel after the database pools have gone away.
	done      chan struct{}
	closeOnce sync.Once

	mu    sync.Mutex
	subs  map[int]chan struct{}
	nextS int
}

// begin starts the one writer's transaction. _txlock=immediate makes it
// BEGIN IMMEDIATE, so it takes the write lock now rather than discovering
// halfway through that it needs one.
func (s *Store) begin() (*transaction, error) {
	s.txns.Add(1)
	return s.beginTransaction()
}

// Txns is the number of write transactions begun, for tests that assert the
// batching in §5.3's RENEW.
func (s *Store) Txns() uint64 { return s.txns.Load() }

// OpenReadOnly opens an existing ledger for reading. Both pools are mode=ro, so
// a write reaching this handle fails with SQLite's own "readonly database"
// rather than landing in a file another process leads (§13.1 rule 3).
//
// That is the point of it: the CLI answers questions off the ledger file
// because going through fabricd for a read would make asking a question
// contend for leadership, but the same handle used to let it write behind the
// leader's back. The type system cannot tell those apart — the driver can.
//
// No migrate and no seedQueues, because both write. A ledger that does not
// exist yet is an error here instead of an empty database that answers every
// question with "nothing", which is the failure mode of creating one on read.
func OpenReadOnly(path string) (*Store, error) {
	if path != ":memory:" {
		if _, err := os.Stat(path); err != nil {
			return nil, fmt.Errorf("fabric/store: no ledger at %s: %w", path, err)
		}
	}
	r, err := sql.Open("sqlite", dsn(path, true))
	if err != nil {
		return nil, err
	}
	w, err := sql.Open("sqlite", dsn(path, true))
	if err != nil {
		r.Close()
		return nil, err
	}
	w.SetMaxOpenConns(1)
	return &Store{w: w, r: r, done: make(chan struct{}), subs: map[int]chan struct{}{}}, nil
}

// Open opens (creating if needed) the coordinator database and seeds §7's four
// queues on first use.
func Open(path string) (*Store, error) {
	return openStore(path, false)
}

func openStore(path string, journalOpen bool) (*Store, error) {
	info, statErr := os.Stat(path)
	fresh := path == ":memory:" || os.IsNotExist(statErr) || (statErr == nil && info.Size() == 0)
	w, err := sql.Open("sqlite", dsn(path, false))
	if err != nil {
		return nil, err
	}
	// One writer. Not an optimisation: SQLite has one write lock, and letting
	// database/sql open a second connection only converts a wait into a
	// SQLITE_BUSY error under load.
	w.SetMaxOpenConns(1)
	var protected int
	if err := w.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='fabric_projection'`).Scan(&protected); err != nil {
		w.Close()
		return nil, err
	}
	if protected > 0 && !journalOpen {
		w.Close()
		return nil, errors.New("fabric/store: journal-backed projection requires OpenJournal; local writes refused")
	}
	// Existing projections must be schema-checked against their journal before
	// any migration is allowed to change operational rows.
	if protected == 0 {
		if err := migrate(w); err != nil {
			w.Close()
			return nil, fmt.Errorf("migrate: %w", err)
		}
	}
	r, err := sql.Open("sqlite", dsn(path, true))
	if err != nil {
		w.Close()
		return nil, err
	}
	s := &Store{w: w, r: r, projectionFresh: fresh, done: make(chan struct{}), subs: map[int]chan struct{}{}}
	if protected == 0 {
		if err := s.seedQueues(); err != nil {
			s.Close()
			return nil, err
		}
	}
	return s, nil
}

// dsn builds a SQLite URI from the path. Escaping the path is required even
// though normal callers choose it locally: a filename containing '?' or '&'
// must remain a filename, not become an extra pragma or connection option.
func dsn(path string, readOnly bool) string {
	q := url.Values{}
	q.Set("_txlock", "immediate")
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "synchronous(NORMAL)")
	q.Add("_pragma", "foreign_keys(1)")
	if readOnly {
		q.Set("mode", "ro")
	}
	if path == ":memory:" {
		// SQLite's named in-memory URI uses the double-colon spelling. Escaping
		// this path through url.URL would turn it into a different filename.
		return "file::memory:?" + q.Encode()
	}
	// OmitHost, or String() writes "file://" before a path that does not start
	// with a slash and SQLite reads the filename as an authority. The default
	// -db of both binaries is the relative "fabric.db", so without this every
	// stock invocation fails and every test here still passes: t.TempDir() is
	// absolute, which is the one shape that survives the extra slashes.
	return (&url.URL{Scheme: "file", OmitHost: true, Path: path, RawQuery: q.Encode()}).String()
}

// Close releases both pools, read pool first. Order matters: SQLite deletes
// the -wal and -shm sidecars when the *last* connection to the database closes,
// and a read-only connection cannot do that cleanup. Closing the writer first
// left the read pool as the last holder, so every Close leaked two files next
// to the database — which is a t.TempDir cleanup racing a live handle, not a
// test bug.
func (s *Store) Close() error {
	var err error
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		close(s.done)
		err = s.r.Close()
		if err2 := s.w.Close(); err == nil {
			err = err2
		}
	})
	return err
}

// Queue is a row of §5.2's queues table.
type Queue struct {
	ID              string
	Weight          float64
	Pass            float64
	MaxRunning      *int64
	MaxPending      *int64
	Quota           map[string]int64
	BudgetMicro     *int64
	BudgetWindowMS  *int64
	SpentMicro      int64
	WindowStartedAt *int64
}

// MaxBudgetWindowMS is also the maximum RetryAfterMs the wire contract can
// represent. Keeping persisted windows within it prevents duration and uint32
// wraparound when a budget refusal is returned to a submitter.
const MaxBudgetWindowMS = int64(^uint32(0))

// DefaultQueues is §7's table. Weights are the ratio the stride scheduler
// serves them in; max_running is the local cap.
//
// The quota column stays NULL. §7's example quotas (24 GiB of VRAM on batch,
// 4 CPUs on background) are facts about omen, and seeding one node's hardware
// into every fabric's database would silently starve a queue on a machine that
// has different hardware — the operator sets quota_json per deployment.
var DefaultQueues = []Queue{
	{ID: "interactive", Weight: 10, MaxRunning: ptr[int64](4)},
	{ID: "agents", Weight: 5, MaxRunning: ptr[int64](8)},
	{ID: "batch", Weight: 1, MaxRunning: ptr[int64](2)},
	{ID: "background", Weight: 0.25, MaxRunning: ptr[int64](1)},
}

func ptr[T any](v T) *T { return &v }

func (s *Store) seedQueues() error {
	for _, q := range DefaultQueues {
		// DO NOTHING, not UPSERT: an operator who retuned a weight or a budget
		// must not have it reset by the next process start.
		_, err := s.exec(`INSERT INTO queues (queue_id, weight, max_running) VALUES (?,?,?)
			ON CONFLICT(queue_id) DO NOTHING`, q.ID, q.Weight, q.MaxRunning)
		if err != nil {
			return err
		}
	}
	return nil
}

// SetQueue writes queue policy (weight, limits, quota, budget). It is the only
// way tests and operators change a queue; DefaultQueues is just the seed.
func (s *Store) SetQueue(q Queue) error {
	if q.ID == "" || q.Weight <= 0 || math.IsNaN(q.Weight) || math.IsInf(q.Weight, 0) ||
		(q.MaxRunning != nil && *q.MaxRunning < 0) ||
		(q.MaxPending != nil && *q.MaxPending < 0) ||
		(q.BudgetMicro != nil && *q.BudgetMicro < 0) ||
		(q.BudgetWindowMS != nil && (*q.BudgetWindowMS <= 0 || *q.BudgetWindowMS > MaxBudgetWindowMS)) ||
		!res.Valid(q.Quota) {
		return fmt.Errorf("fabric/store: invalid queue limits or resources for %q", q.ID)
	}
	if (q.BudgetMicro == nil) != (q.BudgetWindowMS == nil) {
		return fmt.Errorf("fabric/store: queue %q budget and budget window must be set together", q.ID)
	}
	quota, err := marshalRes(q.Quota)
	if err != nil {
		return err
	}
	var quotaArg any
	if q.Quota != nil {
		quotaArg = quota
	}
	_, err = s.exec(`INSERT INTO queues
		  (queue_id, weight, max_running, max_pending, quota_json, budget_micro, budget_window_ms)
		VALUES (?,?,?,?,?,?,?)
		ON CONFLICT(queue_id) DO UPDATE SET
		  weight=excluded.weight, max_running=excluded.max_running, max_pending=excluded.max_pending,
		  quota_json=excluded.quota_json, budget_micro=excluded.budget_micro,
		  budget_window_ms=excluded.budget_window_ms`,
		q.ID, q.Weight, q.MaxRunning, q.MaxPending, quotaArg, q.BudgetMicro, q.BudgetWindowMS)
	return err
}

// Queues returns every queue, ordered by pass so the caller sees the same order
// the stride scheduler serves them in.
func (s *Store) Queues() ([]Queue, error) {
	rows, err := s.r.Query(`SELECT queue_id, weight, pass, max_running, max_pending, quota_json,
		budget_micro, budget_window_ms, spent_micro, window_started_at FROM queues ORDER BY pass, queue_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Queue
	for rows.Next() {
		var q Queue
		var quota sql.NullString
		if err := rows.Scan(&q.ID, &q.Weight, &q.Pass, &q.MaxRunning, &q.MaxPending, &quota,
			&q.BudgetMicro, &q.BudgetWindowMS, &q.SpentMicro, &q.WindowStartedAt); err != nil {
			return nil, err
		}
		if quota.Valid {
			if q.Quota, err = unmarshalRes(quota.String); err != nil {
				return nil, err
			}
		}
		out = append(out, q)
	}
	return out, rows.Err()
}

// Worker is a row of §5.2's workers table: durability class C, rebuilt from
// heartbeats, which is why nothing here is fenced.
type Worker struct {
	ID            string
	Node          string
	BootID        string
	Advert        *fabricv0.Advert
	Total         map[string]int64
	LastHeartbeat time.Time
	Draining      bool
}

// UpsertWorker records a heartbeat. The advert is stored whole so placement can
// read capabilities, attributes and fingerprints without a second table.
func (s *Store) UpsertWorker(now time.Time, ad *fabricv0.Advert) error {
	if err := ValidateWorkerIdentity(ad.GetWorkerId(), ad.GetNode(), ad.GetBootId()); err != nil {
		return err
	}
	blob, err := proto.Marshal(ad)
	if err != nil {
		return err
	}
	total, err := marshalRes(ad.GetTotal().GetUnits())
	if err != nil {
		return err
	}
	if _, err := marshalRes(ad.GetFree().GetUnits()); err != nil {
		return fmt.Errorf("fabric/store: invalid worker free resources: %w", err)
	}
	for k, v := range ad.GetFree().GetUnits() {
		if v > ad.GetTotal().GetUnits()[k] {
			return fmt.Errorf("fabric/store: worker free resource %q (%d) exceeds total (%d)", k, v, ad.GetTotal().GetUnits()[k])
		}
	}
	draining := 0
	if ad.GetDraining() {
		draining = 1
	}
	_, err = s.exec(`INSERT INTO workers (worker_id,node,boot_id,advert,total_json,last_heartbeat_at,draining)
		VALUES (?,?,?,?,?,?,?)
		ON CONFLICT(worker_id) DO UPDATE SET advert=excluded.advert, total_json=excluded.total_json,
		  last_heartbeat_at=excluded.last_heartbeat_at, draining=excluded.draining`,
		ad.GetWorkerId(), ad.GetNode(), ad.GetBootId(), blob, total, ms(now), draining)
	return err
}

// ValidateWorkerIdentity enforces the durable worker identity tuple used by
// leases and bus subjects: worker_id is exactly node.boot_id. Empty or unsafe
// components are rejected before an advert can influence placement.
func ValidateWorkerIdentity(workerID, node, bootID string) error {
	if workerID == "" || node == "" || bootID == "" {
		return errors.New("fabric/store: worker identity requires non-empty worker_id, node, and boot_id")
	}
	for what, value := range map[string]string{"worker_id": workerID, "node": node, "boot_id": bootID} {
		if strings.ContainsAny(value, "*> \t\r\n") || strings.HasPrefix(value, ".") || strings.HasSuffix(value, ".") || strings.Contains(value, "..") {
			return fmt.Errorf("fabric/store: worker %s contains an unsafe subject token", what)
		}
	}
	want := node + "." + bootID
	if workerID != want {
		return fmt.Errorf("fabric/store: worker_id %q must equal node.boot_id %q", workerID, want)
	}
	return nil
}

// DeleteWorker drops one advert. The transport reporting a key as gone — a
// delete or a purge in FABRIC_WORKERS — is the prompt half of §6's "a worker
// that stops heartbeating disappears from placement in ≤15 s".
func (s *Store) DeleteWorker(id string) error {
	_, err := s.exec(`DELETE FROM workers WHERE worker_id=?`, id)
	return err
}

// PruneWorkers deletes adverts not heard from since `before`. It is the half
// that does not depend on the transport: a NATS bucket TTL expiry arrives as
// nothing at all (no delete marker), so without this the table would keep one
// permanent row per process start — every restart mints a new worker_id
// (<node>.<boot_id>) — and every placement cycle would load, unmarshal and
// filter all of them forever. §5.2 makes workers durability class C: rebuilt
// from heartbeats, so nothing is lost by forgetting one.
func (s *Store) PruneWorkers(before time.Time) (int64, error) {
	r, err := s.exec(`DELETE FROM workers WHERE last_heartbeat_at < ?`, ms(before))
	if err != nil {
		return 0, err
	}
	return r.RowsAffected()
}

// NodeOf is the machine half of a worker id. Ids are <node>.<boot_id> (see
// PruneWorkers), and the cut is at the LAST dot rather than the first because a
// hostname may contain one: cutting "pi.local.01K9…" at the first dot would
// credit the work to a node called "pi".
//
// It exists because a worker id is per-*process* — a crash mints a new one — so
// anything that judges a machine over time has to collapse the incarnations
// first. sched's quarantine is the caller: without this, a node that panics on
// every task looks like an endless supply of healthy new workers, and the
// counter meant to notice never reaches two.
//
// tasks.lease_node is the same identity written down rather than parsed, and is
// the better answer wherever a task row is at hand — it survives the worker row
// being pruned, and it is what ReservedByNode already reads. This is for the
// paths that have only the id: a Complete names its worker, not its machine.
func NodeOf(workerID string) string {
	if i := strings.LastIndex(workerID, "."); i >= 0 {
		return workerID[:i]
	}
	return workerID
}

// Workers returns every known worker; placement filters the dead ones by
// last_heartbeat_at, so they are not deleted here.
//
// Ordered by worker_id because §8's sort is stable: without a deterministic
// scan order, two workers that score equally are placed in whatever order
// SQLite happened to return, and the same fabric makes different placements
// from the same state.
func (s *Store) Workers() ([]*Worker, error) {
	rows, err := s.r.Query(`SELECT worker_id,node,boot_id,advert,total_json,last_heartbeat_at,draining FROM workers ORDER BY worker_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Worker
	for rows.Next() {
		var w Worker
		var blob []byte
		var total string
		var hb int64
		var draining int
		if err := rows.Scan(&w.ID, &w.Node, &w.BootID, &blob, &total, &hb, &draining); err != nil {
			return nil, err
		}
		w.Advert = &fabricv0.Advert{}
		if err := proto.Unmarshal(blob, w.Advert); err != nil {
			return nil, err
		}
		if w.Total, err = unmarshalRes(total); err != nil {
			return nil, err
		}
		w.LastHeartbeat, w.Draining = time.UnixMilli(hb), draining == 1
		out = append(out, &w)
	}
	return out, rows.Err()
}

func ms(t time.Time) int64 { return t.UnixMilli() }

func marshalRes(r map[string]int64) (string, error) {
	if r == nil {
		r = map[string]int64{}
	}
	if !res.Valid(r) {
		return "", errors.New("fabric/store: resource vectors require non-empty keys and non-negative values")
	}
	b, err := json.Marshal(r)
	return string(b), err
}

func unmarshalRes(s string) (map[string]int64, error) {
	if s == "" {
		return map[string]int64{}, nil
	}
	var r map[string]int64
	if err := json.Unmarshal([]byte(s), &r); err != nil {
		return nil, err
	}
	if r == nil {
		r = map[string]int64{}
	}
	if !res.Valid(r) {
		return nil, errors.New("fabric/store: stored resource vector has an empty key or negative value")
	}
	return r, nil
}
