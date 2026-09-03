package store

import (
	"database/sql"
	_ "embed"
	"strings"
)

//go:embed schema.sql
var schemaSQL string

// alters is agentd's migration style (runlog_sqlite.go): every schema change
// after v0 is an `ALTER TABLE ... ADD COLUMN` (or an idempotent CREATE TABLE)
// appended here and applied unconditionally, with "duplicate column name"
// swallowed. No version table, no down migrations — an added column is the
// only shape of change SQLite applies cheaply in place, and re-running the
// whole list on every open is how a half-applied upgrade heals itself.
//
// Every entry is also in schema.sql, so on a fresh database the ALTER fails
// with "duplicate column name" (or the CREATE is a no-op via IF NOT EXISTS)
// and is swallowed; on a database created before the change existed it is the
// only thing that applies it. Both paths run every open, which is how a
// half-applied upgrade heals itself.
var alters = []string{
	// §13.2's delegation handle, added by the owner between phase 0 and phase 1.
	`ALTER TABLE tasks ADD COLUMN parent TEXT`,
	// Tier 2 run identity (§B.3.2): the submitter principal and the ValueHash
	// of the run claim, both written by Submit.
	`ALTER TABLE tasks ADD COLUMN principal TEXT`,
	`ALTER TABLE tasks ADD COLUMN run_token TEXT`,
	// Tier 2 vault (§C.2.1 in the coordinator store, §C.3): the same table
	// shape as agentd's own SQLite vault. A new table, not a column, so the
	// CREATE is unconditional and IF NOT EXISTS does the idempotence.
	`CREATE TABLE IF NOT EXISTS run_secrets (
	  run_id       TEXT NOT NULL,
	  key_name     TEXT NOT NULL,
	  ciphertext   BLOB NOT NULL,
	  wrap_key_id  TEXT NOT NULL,
	  created_at   INTEGER NOT NULL,
	  revoked_at   INTEGER,
	  PRIMARY KEY (run_id, key_name)
	) STRICT`,
	// The retention sweep's index (PruneEvents). An index, not a column, so
	// the CREATE is unconditional and IF NOT EXISTS does the idempotence.
	`CREATE INDEX IF NOT EXISTS tasks_finalized ON tasks(finalized_at) WHERE finalized_at IS NOT NULL`,
}

func migrate(db *sql.DB) error {
	if _, err := db.Exec(schemaSQL); err != nil {
		return err
	}
	for _, stmt := range alters {
		if _, err := db.Exec(stmt); err != nil && !isDuplicateColumn(err) {
			return err
		}
	}
	return nil
}

func isDuplicateColumn(err error) bool {
	return strings.Contains(err.Error(), "duplicate column name")
}
