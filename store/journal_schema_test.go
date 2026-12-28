package store

import (
	"database/sql"
	"testing"
)

func schemaTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", dsn(":memory:", false))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	if err := migrate(db); err != nil {
		db.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestCanonicalJournalSchemaMatchesFreshMigratedDatabase(t *testing.T) {
	want, err := canonicalJournalSchema()
	if err != nil {
		t.Fatal(err)
	}
	got, err := journalSchemaFingerprint(schemaTestDB(t))
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("fresh schema fingerprint = %s, canonical = %s", got, want)
	}
}

func TestJournalSchemaFingerprintRejectsImportHistory(t *testing.T) {
	want, err := canonicalJournalSchema()
	if err != nil {
		t.Fatal(err)
	}
	withIndex := schemaTestDB(t)
	if _, err := withIndex.Exec(`CREATE INDEX imported_extra ON tasks(updated_at)`); err != nil {
		t.Fatal(err)
	}
	got, err := journalSchemaFingerprint(withIndex)
	if err != nil {
		t.Fatal(err)
	}
	if got == want {
		t.Fatal("schema with an imported extra index matched canonical fingerprint")
	}

	withColumn := schemaTestDB(t)
	if _, err := withColumn.Exec(`ALTER TABLE tasks ADD COLUMN imported_history TEXT`); err != nil {
		t.Fatal(err)
	}
	got, err = journalSchemaFingerprint(withColumn)
	if err != nil {
		t.Fatal(err)
	}
	if got == want {
		t.Fatal("schema with an imported historical column matched canonical fingerprint")
	}
}
