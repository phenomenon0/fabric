package store

// Recorded protected-schema migration (grand-plan Phase-2 F16). The canonical
// schema fingerprint already gates journal replay (every journal batch is
// stamped with the projection schema at write time and replay refuses a
// mismatch), but nothing *records* that a projection's schema generation
// advanced. This file adds the revision ledger: a small, journal-protected
// record — schema_meta is one of the journaled tables — that names the schema
// revision a projection was born or advanced under, plus an explicit advance
// operation whose preconditions fail closed before any effect.
//
// Revision 1 is the canonical schema shipped in this tree. A future wave that
// changes schema.sql (or adds an ALTER) bumps CurrentSchemaRevision and runs
// RecordSchemaAdvance against existing projections after applying the DDL; new
// projections are stamped at genesis because migrate() records the revision
// row and schema_meta rows ride the genesis image into the journal.

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// CurrentSchemaRevision is the schema generation this build's canonical
// migration produces. It is an ordinal, not a hash: it names this build's
// canonical schema so that a migration record can say "advanced from revision
// N to revision N+1" without re-deriving an old fingerprint that the current
// code can no longer compute.
const CurrentSchemaRevision = 1

const (
	schemaRevisionKey = "schema.revision"
	schemaAdvancesKey = "schema.advances"
)

var (
	// ErrSchemaRevisionAhead refuses to open or import a projection recorded
	// under a newer schema revision than this build understands (downgrade).
	ErrSchemaRevisionAhead = errors.New("fabric/store: recorded schema revision is ahead of this build; downgrade refused")
	// ErrSchemaAdvanceRefused is the single sentinel for refused advance
	// operations (unprotected store, mismatched from, noncanonical or future
	// target, downgrade or no-op). Nothing is recorded when it is returned.
	ErrSchemaAdvanceRefused = errors.New("fabric/store: schema advance refused")
)

// SchemaAdvance names one recorded from/to revision advance. It is kept in
// schema_meta (a journal table), so the record is itself journal-protected:
// it replays with the journal and survives recovery onto a fresh database.
type SchemaAdvance struct {
	From int   `json:"from"`
	To   int   `json:"to"`
	AtMS int64 `json:"at_ms"`
}

// SchemaRevision returns the recorded schema revision of this store, or 0 when
// no revision row exists. A protected projection without the row predates
// revision tracking; under the current canonical schema that is exactly
// revision 1, which is what RecordSchemaAdvance(0, 1) records explicitly.
func (s *Store) SchemaRevision() (int, error) {
	var raw string
	err := s.r.QueryRow(`SELECT value FROM schema_meta WHERE key_name='schema.revision'`).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return parseSchemaRevision(raw)
}

// SchemaAdvanceHistory returns every recorded advance, oldest first.
func (s *Store) SchemaAdvanceHistory() ([]SchemaAdvance, error) {
	var raw string
	err := s.r.QueryRow(`SELECT value FROM schema_meta WHERE key_name='schema.advances'`).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []SchemaAdvance
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, fmt.Errorf("fabric/store: invalid schema advance history: %w", err)
	}
	return out, nil
}

// RecordSchemaAdvance records, in one journaled transaction, that this
// projection's schema generation advanced from `from` to `to`. Preconditions
// are checked before anything is written:
//
//   - the store must be a journal-backed projection (local databases migrate
//     by running the current code, not by record);
//   - `from` must equal the revision currently recorded on the projection;
//   - `to` must be this build's CurrentSchemaRevision (a target the running
//     code actually implements — anything else is a noncanonical or future
//     advance);
//   - the advance must be strict (a downgrade or a no-op is refused).
//
// The revision row and the appended history entry change schema_meta rows, so
// the whole advance is one journal transition: it replays with the journal and
// is visible to any projection built from it.
func (s *Store) RecordSchemaAdvance(from, to int) error {
	if s.journal == nil {
		return fmt.Errorf("%w: only journal-backed projections record schema advances", ErrSchemaAdvanceRefused)
	}
	if to != CurrentSchemaRevision {
		return fmt.Errorf("%w: cannot advance to revision %d; this build implements canonical revision %d", ErrSchemaAdvanceRefused, to, CurrentSchemaRevision)
	}
	current, err := s.SchemaRevision()
	if err != nil {
		return err
	}
	if from != current {
		return fmt.Errorf("%w: declared from %d does not match the recorded revision %d", ErrSchemaAdvanceRefused, from, current)
	}
	if to <= from {
		return fmt.Errorf("%w: an advance must be strict; %d -> %d is a downgrade or no-op", ErrSchemaAdvanceRefused, from, to)
	}
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	history, err := schemaAdvanceHistoryIn(tx)
	if err != nil {
		return err
	}
	history = append(history, SchemaAdvance{From: from, To: to, AtMS: time.Now().UnixMilli()})
	encoded, err := json.Marshal(history)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(`INSERT INTO schema_meta(key_name,value) VALUES('schema.revision',?) ON CONFLICT(key_name) DO UPDATE SET value=excluded.value`, strconv.Itoa(to)); err != nil {
		return err
	}
	if _, err := tx.Exec(`INSERT INTO schema_meta(key_name,value) VALUES('schema.advances',?) ON CONFLICT(key_name) DO UPDATE SET value=excluded.value`, string(encoded)); err != nil {
		return err
	}
	return tx.Commit()
}

// rowQueryer is the tiny read surface schema-revision helpers need (a *sql.Tx
// or a *sql.DB).
type schemaRowQueryer interface {
	QueryRow(string, ...any) *sql.Row
}

func schemaAdvanceHistoryIn(q schemaRowQueryer) ([]SchemaAdvance, error) {
	var raw string
	err := q.QueryRow(`SELECT value FROM schema_meta WHERE key_name='schema.advances'`).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []SchemaAdvance
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, fmt.Errorf("fabric/store: invalid schema advance history: %w", err)
	}
	return out, nil
}

func parseSchemaRevision(raw string) (int, error) {
	revision, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("fabric/store: invalid recorded schema revision %q: %w", raw, err)
	}
	if revision < 0 {
		return 0, fmt.Errorf("fabric/store: invalid recorded schema revision %q", raw)
	}
	return revision, nil
}

// schemaRevisionFromChanges scans a genesis row image for the recorded
// revision stamp. Both genesis sources (live ledger rows and staged parts)
// produce the same canonical schema_meta rows, so one check covers both
// before a genesis record is appended.
func schemaRevisionFromChanges(changes []journalChange) (int, bool, error) {
	for _, c := range changes {
		if c.Table != "schema_meta" || c.Delete || len(c.Values) < 2 {
			continue
		}
		// schema_meta columns are (key_name, value) positionally.
		if c.Values[0][0] != "text" || c.Values[0][1] != schemaRevisionKey {
			continue
		}
		if c.Values[1][0] != "text" {
			return 0, false, fmt.Errorf("fabric/store: schema revision is not text")
		}
		revision, err := parseSchemaRevision(c.Values[1][1])
		if err != nil {
			return 0, false, err
		}
		return revision, true, nil
	}
	return 0, false, nil
}
