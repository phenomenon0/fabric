package store

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// canonicalJournalSchema returns the fingerprint of a database created by the
// current schema and migrations. Protected genesis import uses it to reject a
// local ledger whose shape only happens to be query-compatible: ALTER history,
// extra indexes, and hand-added columns would otherwise become part of the
// journal's replay contract without a migration record.
func canonicalJournalSchema() (string, error) {
	db, err := sql.Open("sqlite", dsn(":memory:", false))
	if err != nil {
		return "", err
	}
	db.SetMaxOpenConns(1)
	defer db.Close()
	if err := migrate(db); err != nil {
		return "", fmt.Errorf("canonical schema migration: %w", err)
	}
	return journalSchemaFingerprint(db)
}

// journalSchemaFingerprint is the schema material used by Store.EnableJournal
// and the canonical genesis check. Keep table columns, primary-key positions, and
// sqlite_master DDL in the digest so replay cannot silently accept a different
// projection shape.
func journalSchemaFingerprint(db *sql.DB) (string, error) {
	var defs []journalTable
	for _, name := range journalTables {
		rows, err := db.Query("PRAGMA table_info(" + quoteIdentifier(name) + ")")
		if err != nil {
			return "", err
		}
		d := journalTable{Name: name}
		for rows.Next() {
			var cid, notnull, pk int
			var column, typ string
			var defaultValue any
			if err := rows.Scan(&cid, &column, &typ, &notnull, &defaultValue, &pk); err != nil {
				rows.Close()
				return "", err
			}
			if pk > 0 {
				d.Keys = append(d.Keys, len(d.Columns))
			}
			d.Columns = append(d.Columns, column)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return "", err
		}
		if err := rows.Close(); err != nil {
			return "", err
		}
		if len(d.Keys) == 0 {
			return "", fmt.Errorf("journal table %s has no primary key", name)
		}
		defs = append(defs, d)
	}
	ddlRows, err := db.Query(`SELECT type,name,COALESCE(sql,'') FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' AND name != 'fabric_projection' ORDER BY type,name`)
	if err != nil {
		return "", err
	}
	var ddl [][3]string
	for ddlRows.Next() {
		var row [3]string
		if err := ddlRows.Scan(&row[0], &row[1], &row[2]); err != nil {
			ddlRows.Close()
			return "", err
		}
		if row[0] == "trigger" {
			ddlRows.Close()
			return "", fmt.Errorf("fabric/store: persistent SQL triggers require explicit journal replay support")
		}
		ddl = append(ddl, row)
	}
	if err := ddlRows.Err(); err != nil {
		ddlRows.Close()
		return "", err
	}
	if err := ddlRows.Close(); err != nil {
		return "", err
	}
	encoded, err := json.Marshal(struct {
		Tables []journalTable
		DDL    [][3]string
	}{defs, ddl})
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(encoded)
	return hex.EncodeToString(hash[:]), nil
}
