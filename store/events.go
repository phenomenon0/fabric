package store

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/phenomenon0/fabric/internal/journal"
)

// EventPage is a bounded journal read. NextSeq is the continuation cursor;
// callers that need more rows pass it back as afterSeq. Events deliberately
// remain append-only: retention must never delete finalized rows that another
// projection still derives state from.
type EventPage struct {
	Events  []Event
	NextSeq uint64
	More    bool
}

const (
	DefaultEventPageLimit  = 256
	MaxEventPageLimit      = 1024
	DefaultEventPageBytes  = 1 << 20
	MaxEventTypeBytes      = journal.MaxTypeBytes
	MaxEventDedupeKeyBytes = journal.MaxDedupeKeyBytes
	// MaxEventPayloadBytes protects the durable journal itself; bulk content
	// belongs in the CAS, not a SQLite event row.
	MaxEventPayloadBytes = journal.MaxPayloadBytes
)

var (
	ErrEventPayloadTooLarge = journal.ErrPayloadTooLarge
	ErrEventMetadataInvalid = journal.ErrInvalidMetadata
)

// NewID mints a task id. ULID, not AUTOINCREMENT: it is sortable by submission
// time and can be generated off the coordinator without a round trip.
func NewID(now time.Time) string { return ulid.MustNewDefault(now).String() }

// Event is one row of the append-only journal.
type Event struct {
	TaskID  string
	Seq     uint64
	At      time.Time
	Epoch   uint64
	Type    string
	Payload string
	// DedupeKey is the row's idempotency key (agentd's per-run keys ride it);
	// "" when the row was written without one.
	DedupeKey string
}

// appendEvent writes the next journal row for a task. seq is assigned in SQL
// (max+1) rather than by AUTOINCREMENT so it is per task and gapless, and
// dedupe_key makes the write idempotent under replay — the same trick as
// agentd's idx_events_dedupe, which is what lets an approval or a completion be
// re-delivered without doubling the journal.
func appendEvent(tx sqlTransaction, id string, now time.Time, epoch uint64, typ, payload, dedupeKey string) error {
	if err := journal.Validate(typ, payload, dedupeKey); err != nil {
		return fmt.Errorf("task %s event %q: %w", id, typ, err)
	}
	_, err := tx.Exec(`INSERT INTO task_events (task_id, seq, ts, epoch, type, payload_json, dedupe_key)
		SELECT ?, COALESCE(MAX(seq),0)+1, ?, ?, ?, ?, ? FROM task_events WHERE task_id=?
		ON CONFLICT DO NOTHING`,
		id, ms(now), epoch, typ, strOrNil(payload), strOrNil(dedupeKey), id)
	return err
}

// PruneEvents drops the journal of tasks finalized before `before`, and is the
// retention §5.2 gives task_events none of. Without it the journal grows
// forever: a few rows per task is nothing on one box for a week and is a table
// nobody can query after a year of an agent fleet, because every task that ever
// ran is still in it at full width.
//
// Only *finalized* rows go. That is what makes this safe rather than a policy
// question about audit trails: replay is the resume path (BLUEPRINT §21, "the
// runlog is the ledger"), so deleting the journal of a task that could still
// resume would delete the run itself. A finalized task is one of succeeded,
// failed or cancelled — the CHECK in §5.2 ties finalized_at to exactly those —
// and none of them resume. `blocked`, which does resume once a human answers,
// has finalized_at NULL and is never touched here.
//
// The task row stays. It holds the result a caller may still Await and the
// state an operator may still ask about, and it is one row against a journal of
// many; what grows without bound is the journal, and that is what this deletes.
//
// Off unless configured (sched.Config.EventRetention), because how long an
// operator has to keep an audit trail is not a question this code can answer,
// and answering it wrongly deletes evidence rather than leaking it.
func (s *Store) PruneEvents(before time.Time) (int64, error) {
	r, err := s.exec(`DELETE FROM task_events WHERE task_id IN (
		SELECT task_id FROM tasks WHERE finalized_at IS NOT NULL AND finalized_at < ?
		AND (NOT EXISTS(SELECT 1 FROM schema_meta WHERE key_name='tape.required' AND value='1')
		OR finalized_at < COALESCE((SELECT json_extract(value,'$.finalized_ms') FROM schema_meta WHERE key_name='tape.cursor'),0)))`, ms(before))
	if err != nil {
		return 0, err
	}
	return r.RowsAffected()
}

// Events returns a task's journal rows after seq.
func (s *Store) Events(id string, afterSeq uint64) ([]Event, error) {
	rows, err := s.r.Query(`SELECT task_id, seq, ts, epoch, type, COALESCE(payload_json,''), COALESCE(dedupe_key,'')
		FROM task_events WHERE task_id=? AND seq>? ORDER BY seq`, id, afterSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var e Event
		var ts int64
		if err := rows.Scan(&e.TaskID, &e.Seq, &ts, &e.Epoch, &e.Type, &e.Payload, &e.DedupeKey); err != nil {
			return nil, err
		}
		e.At = time.UnixMilli(ts)
		out = append(out, e)
	}
	return out, rows.Err()
}

// EventsPage is the bounded alternative to Events. It avoids materializing a
// whole long-lived run journal and gives callers an explicit continuation
// cursor. Existing Events is retained for source compatibility with operator
// code that intentionally asks for a complete historical audit.
func (s *Store) EventsPage(id string, afterSeq uint64, limit, maxBytes int) (EventPage, error) {
	if limit <= 0 {
		limit = DefaultEventPageLimit
	}
	if limit > MaxEventPageLimit {
		limit = MaxEventPageLimit
	}
	if maxBytes <= 0 {
		maxBytes = DefaultEventPageBytes
	}
	rows, err := s.r.Query(`SELECT task_id, seq, ts, epoch, type, COALESCE(payload_json,''), COALESCE(dedupe_key,'')
		FROM task_events WHERE task_id=? AND seq>? ORDER BY seq LIMIT ?`, id, afterSeq, limit+1)
	if err != nil {
		return EventPage{}, err
	}
	defer rows.Close()
	page := EventPage{Events: make([]Event, 0, limit)}
	used := 0
	for rows.Next() {
		var e Event
		var ts int64
		if err := rows.Scan(&e.TaskID, &e.Seq, &ts, &e.Epoch, &e.Type, &e.Payload, &e.DedupeKey); err != nil {
			return EventPage{}, err
		}
		e.At = time.UnixMilli(ts)
		if len(page.Events) == limit {
			page.More = true
			break
		}
		rowBytes := len(e.Type) + len(e.Payload) + len(e.DedupeKey) + 64
		if rowBytes > maxBytes && len(page.Events) == 0 {
			return EventPage{}, fmt.Errorf("task %s seq %d: %w", id, e.Seq, ErrEventPayloadTooLarge)
		}
		if used+rowBytes > maxBytes {
			page.More = true
			break
		}
		used += rowBytes
		page.Events = append(page.Events, e)
		page.NextSeq = e.Seq
	}
	if err := rows.Err(); err != nil {
		return EventPage{}, err
	}
	return page, nil
}

// Watch replays a task's journal from the beginning and then follows it until
// ctx is done. The channel is closed when it stops.
//
// The subscription is registered before the first read, so an event written
// between the read and the subscribe cannot be missed. Wakeups are a single
// buffered slot per watcher and carry no payload: the watcher re-reads from its
// last seq, so a coalesced wakeup loses nothing and a slow watcher can never
// block a write (Invariant V — no unbounded buffers).
func (s *Store) Watch(ctx context.Context, id string) <-chan Event {
	out := make(chan Event, 16)
	wake, unsub := s.subscribe()
	go func() {
		defer close(out)
		defer unsub()
		var last uint64
		for {
			page, err := s.EventsPage(id, last, DefaultEventPageLimit, DefaultEventPageBytes)
			if err != nil {
				// An orderly Close is not a read failure. The caller's stream
				// ends either way — there is nothing left to read it from —
				// but saying so at ERROR on every shutdown with a watcher in
				// flight trains the reader to skim the one line in this
				// package that means the journal broke.
				if s.closed.Load() || ctx.Err() != nil {
					return
				}
				// ponytail: slog.Default(), because Open takes no logger and
				// this is the only place in the package that has to say
				// anything. Thread the coordinator's logger through if a
				// second one appears. Silence here is worse than an ugly
				// dependency: the watcher closes its channel and the caller
				// sees a finished stream for a task that never ended.
				slog.Default().Error("fabric/store: watch read", "task", id, "err", err)
				return
			}
			for _, e := range page.Events {
				select {
				case out <- e:
					last = e.Seq
				case <-ctx.Done():
					return
				case <-s.done:
					return
				}
			}
			if page.More {
				// Drain the next bounded page immediately. Waiting for a new
				// notification here would strand an already-existing backlog.
				continue
			}
			select {
			case <-wake:
			case <-ctx.Done():
				return
			case <-s.done:
				return
			}
		}
	}()
	return out
}

func (s *Store) subscribe() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	s.mu.Lock()
	id := s.nextS
	s.nextS++
	s.subs[id] = ch
	s.mu.Unlock()
	return ch, func() {
		s.mu.Lock()
		delete(s.subs, id)
		s.mu.Unlock()
	}
}

// Wake makes every watcher re-read, for a write this process did not make. The
// coordinator calls it once a cycle: notify() is in-process, so an approval
// written by `fabric approve -db …` from a second process is invisible to a
// Watch here until something local writes.
func (s *Store) Wake() { s.notify() }

// notify wakes every watcher after a committed write. Non-blocking: a watcher
// that has not drained its slot already knows there is something to re-read.
func (s *Store) notify() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, ch := range s.subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}
