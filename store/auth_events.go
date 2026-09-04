package store

import (
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/zeebo/blake3"
)

// AppendUnauthorized appends an UNAUTHORIZED row to a task's journal. It is
// the shared denial writer for §9.4's identity checks (Tier 1's
// body-vs-subject mismatch on the task-op lane, spec A.3.5) and §B.3.3's
// decision-time principal refusal (Resume/Reject on someone else's run). The
// C1 journal stays load-bearing: an intruder's probe writes a row, which is
// the point of journaling a denial at all.
//
// Unlike every other journal write this package makes, it is not called from
// inside a statement's transaction — the denial happens where no tx is in
// flight (a coordinator handler) or where the decision tx is about to roll
// back (authorizeDecision refuses before unblock begins), so it begins its own
// transaction and commits on its own. payload must be canonical JSON
// (CanonJSON/canonObj); each tier puts its own context in it — Tier 1 the
// worker-op triple, Tier 2 the run principal — and this method never parses
// it. epoch is the run's lease epoch at refusal time (0 for a task that never
// ran), recorded for the same reason every other row carries one.
//
// The task existence check prevents an attacker from creating orphan journal
// rows under arbitrary ids. A bounded payload digest is the dedupe key: a
// repeated authenticated probe is one row, while a changed denial payload is
// retained as a distinct audit fact. After the commit it notifies watchers
// exactly as every other one-tx journal writer does (appendEvent itself only
// inserts; the caller wakes Watch/Events consumers), so a denial row is visible
// to a task stream that is following the journal rather than polling it.
func (s *Store) AppendUnauthorized(now time.Time, taskID string, epoch uint64, payload string) error {
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var exists int
	if err := tx.QueryRow(`SELECT 1 FROM tasks WHERE task_id=?`, taskID).Scan(&exists); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	// Authentication probes are retried by transports. Scope a fixed-size
	// digest to this task so an identical denial is one durable fact, while a
	// changed caller/operation/payload remains a distinct audit row.
	sum := blake3.Sum256([]byte(payload))
	dedupeKey := "unauthorized:" + taskID + ":" + fmt.Sprintf("%x", sum[:16])
	if err := appendEvent(tx, taskID, now, epoch, "UNAUTHORIZED", payload, dedupeKey); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.notify()
	return nil
}
