package store

import (
	"database/sql"
	"encoding/json"
	"errors"
)

type ExportCursor struct {
	FinalizedMS int64  `json:"finalized_ms"`
	TaskID      string `json:"task_id"`
}

func (s *Store) EnableTapeRetention() error {
	_, err := s.exec(`INSERT INTO schema_meta(key_name,value) VALUES('tape.required','1') ON CONFLICT(key_name) DO UPDATE SET value='1'`)
	return err
}

func (s *Store) TapeCursor() (ExportCursor, error) {
	var raw string
	err := s.r.QueryRow(`SELECT value FROM schema_meta WHERE key_name='tape.cursor'`).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return ExportCursor{}, nil
	}
	if err != nil {
		return ExportCursor{}, err
	}
	var out ExportCursor
	err = json.Unmarshal([]byte(raw), &out)
	return out, err
}

func (s *Store) SaveTapeCursor(cursor ExportCursor) error {
	if cursor.FinalizedMS < 0 {
		return errors.New("fabric/store: invalid export cursor")
	}
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var raw string
	var previous ExportCursor
	err = tx.QueryRow(`SELECT value FROM schema_meta WHERE key_name='tape.cursor'`).Scan(&raw)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if raw != "" {
		if err := json.Unmarshal([]byte(raw), &previous); err != nil {
			return err
		}
	}
	if cursor.FinalizedMS < previous.FinalizedMS || (cursor.FinalizedMS == previous.FinalizedMS && cursor.TaskID < previous.TaskID) {
		return errors.New("fabric/store: export cursor cannot regress")
	}
	encoded, err := json.Marshal(cursor)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(`INSERT INTO schema_meta(key_name,value) VALUES('tape.cursor',?) ON CONFLICT(key_name) DO UPDATE SET value=excluded.value`, string(encoded)); err != nil {
		return err
	}
	return tx.Commit()
}
