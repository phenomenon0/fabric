package store

import (
	"database/sql"
	"errors"
)

// Durability describes evidence in this projection. It deliberately does not
// claim live quorum health from an offline CLI read or a past successful write.
type Durability struct {
	Mode            string `json:"mode"`
	AppliedSequence uint64 `json:"applied_sequence,omitempty"`
	JournalIdentity string `json:"journal_identity,omitempty"`
	WriterAttached  bool   `json:"writer_attached"`
	WriteStopped    bool   `json:"write_stopped"`
	LastWriteError  string `json:"last_write_error,omitempty"`
}

func (s *Store) Durability() (Durability, error) {
	out := Durability{Mode: "local"}
	var exists int
	if err := s.r.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='fabric_projection'`).Scan(&exists); err != nil {
		return out, err
	}
	if exists == 0 {
		return out, nil
	}
	out.Mode = "journal"
	err := s.r.QueryRow(`SELECT applied_seq,origin_hash FROM fabric_projection WHERE singleton=1`).Scan(&out.AppliedSequence, &out.JournalIdentity)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return out, err
	}
	if s.journal != nil {
		s.journal.mu.Lock()
		defer s.journal.mu.Unlock()
		out.WriterAttached = true
		out.WriteStopped = s.journal.failed != nil
		if s.journal.failed != nil {
			out.LastWriteError = s.journal.failed.Error()
		}
	}
	return out, nil
}
