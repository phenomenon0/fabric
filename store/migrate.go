package store

import (
	"database/sql"
	_ "embed"
	"strings"
)

//go:embed schema.sql
var schemaSQL string

// alters is agentd's migration style (runlog_sqlite.go): every schema change
// after v0 is an `ALTER TABLE ... ADD COLUMN` appended here and applied
// unconditionally, with "duplicate column name" swallowed. No version table, no
// down migrations — an added column is the only shape of change SQLite applies
// cheaply in place, and re-running the whole list on every open is how a
// half-applied upgrade heals itself.
//
// Its one entry is also in schema.sql, so on a fresh database the ALTER fails
// with "duplicate column name" and is swallowed; on a database created before
// the column existed it is the only thing that adds it. Both paths run every
// open, which is how a half-applied upgrade heals itself.
var alters = []string{
	// §13.2's delegation handle, added by the owner between phase 0 and phase 1.
	`ALTER TABLE tasks ADD COLUMN parent TEXT`,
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
