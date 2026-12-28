package store

import "database/sql"

// sqlTransaction also admits plain migration transactions. Operational callers
// use transaction, whose Commit establishes remote durability before visibility.
type sqlTransaction interface {
	Exec(string, ...any) (sql.Result, error)
	Query(string, ...any) (*sql.Rows, error)
	QueryRow(string, ...any) *sql.Row
}

type transaction struct {
	*sql.Tx
	store    *Store
	finished bool
}

func (s *Store) beginTransaction() (*transaction, error) {
	if s.journal != nil {
		s.journal.mu.Lock()
		if s.journal.failed != nil {
			err := s.journal.failed
			s.journal.mu.Unlock()
			return nil, err
		}
	}
	tx, err := s.w.Begin()
	if err != nil {
		if s.journal != nil {
			s.journal.mu.Unlock()
		}
		return nil, err
	}
	return &transaction{Tx: tx, store: s}, nil
}

func (t *transaction) finish() {
	if !t.finished {
		t.finished = true
		if t.store.journal != nil {
			t.store.journal.mu.Unlock()
		}
	}
}

func (t *transaction) Commit() error {
	if t.finished {
		return sql.ErrTxDone
	}
	defer t.finish()
	if t.store.journal != nil {
		if err := t.commitJournal(); err != nil {
			_ = t.Tx.Rollback()
			return err
		}
	}
	err := t.Tx.Commit()
	if err != nil && t.store.journal != nil {
		t.store.journal.failed = err
	}
	return err
}

func (t *transaction) Rollback() error {
	if t.finished {
		return sql.ErrTxDone
	}
	defer t.finish()
	return t.Tx.Rollback()
}

// exec routes formerly implicit operational writes through the same boundary.
func (s *Store) exec(query string, args ...any) (sql.Result, error) {
	if s.journal == nil {
		return s.w.Exec(query, args...)
	}
	tx, err := s.begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	r, err := tx.Exec(query, args...)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return r, nil
}
