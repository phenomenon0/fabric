package store

import (
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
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
	`CREATE TABLE IF NOT EXISTS task_dependencies (
	  parent_task_id TEXT NOT NULL REFERENCES tasks(task_id),
	  semantic_key TEXT NOT NULL,
	  child_task_id TEXT NOT NULL REFERENCES tasks(task_id),
	  capability TEXT NOT NULL,
	  request_digest TEXT NOT NULL,
	  attrs_json TEXT NOT NULL,
	  created_at INTEGER NOT NULL,
	  PRIMARY KEY (parent_task_id, semantic_key)
	) STRICT`,
	`CREATE INDEX IF NOT EXISTS task_dependencies_child ON task_dependencies(child_task_id)`,
	// §13.2's delegation handle, added by the owner between phase 0 and phase 1.
	`ALTER TABLE tasks ADD COLUMN parent TEXT`,
	// Tier 2 run identity (§B.3.2): the submitter principal and the ValueHash
	// of the run claim, both written by Submit.
	`ALTER TABLE tasks ADD COLUMN principal TEXT`,
	`ALTER TABLE tasks ADD COLUMN run_token TEXT`,
	// End-to-end capability contract. Defaults keep pre-upgrade terminal rows
	// readable; migration finalizes their nonterminal peers below rather than
	// guessing reply, retry, or timeout semantics.
	`ALTER TABLE tasks ADD COLUMN request_type TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE tasks ADD COLUMN reply_fp BLOB NOT NULL DEFAULT X''`,
	`ALTER TABLE tasks ADD COLUMN reply_type TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE tasks ADD COLUMN contract_fp BLOB NOT NULL DEFAULT X''`,
	`ALTER TABLE tasks ADD COLUMN capability_timeout_ms INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE tasks ADD COLUMN lease_node TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE tasks ADD COLUMN charged_window_at INTEGER`,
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
	// §5 owned-descendant cancellation (phase-3 residuals). Three added
	// columns, all with conservative defaults that preserve pre-upgrade
	// behaviour exactly: 'detach' never cascades and 'leave_running' never
	// cancels a child, so an old projection upgraded in place keeps every
	// existing cancel semantics until a capability opts into ownership.
	`ALTER TABLE tasks ADD COLUMN cancellation_policy TEXT NOT NULL DEFAULT 'detach'`,
	`ALTER TABLE task_dependencies ADD COLUMN ownership TEXT NOT NULL DEFAULT 'owned'`,
	`ALTER TABLE task_dependencies ADD COLUMN cancel_policy TEXT NOT NULL DEFAULT 'leave_running'`,
	`CREATE INDEX IF NOT EXISTS task_dependencies_cancel ON task_dependencies(cancel_policy, child_task_id)`,
	// Schema rev 3 (§5.2 authority): durable grants and lease records. New
	// tables, so the CREATE is unconditional and IF NOT EXISTS idempotent —
	// they are journal tables and every row image is journal-protected. On a
	// protected (journal-backed) database migrate() never runs; projections
	// without these tables are refused at open by the shape gate until the
	// joint schema-migration tool ships.
	`CREATE TABLE IF NOT EXISTS grants (
	  grant_id                TEXT PRIMARY KEY,
	  issuer_id               TEXT NOT NULL,
	  subject_principal_id    TEXT NOT NULL,
	  audience_json           TEXT NOT NULL,
	  parent_grant_id         TEXT,
	  parent_scope_json       TEXT,
	  entity_id               TEXT NOT NULL,
	  capability_id           TEXT NOT NULL,
	  generation              TEXT NOT NULL,
	  operations_json         TEXT NOT NULL,
	  session_id              TEXT,
	  action_digest           TEXT,
	  destination_entity_ids_json TEXT NOT NULL DEFAULT '[]',
	  data_classes_json       TEXT NOT NULL DEFAULT '[]',
	  not_before_ms           INTEGER NOT NULL DEFAULT 0,
	  expires_at_ms           INTEGER NOT NULL,
	  revocation_epoch        INTEGER NOT NULL DEFAULT 0,
	  revoked_at_ms           INTEGER,
	  revocation_reason       TEXT,
	  lease_id                TEXT,
	  lease_term              INTEGER NOT NULL DEFAULT 0,
	  lease_epoch             INTEGER NOT NULL DEFAULT 0,
	  proof_ref               TEXT,
	  created_at_ms           INTEGER NOT NULL,
	  CHECK (revoked_at_ms IS NULL OR revocation_epoch > 0)
	) STRICT`,
	// Schema rev 4 (§4 provider-outcome evidence): append-only keyed event
	// table for the broker evidence engine. New table, so the CREATE is
	// unconditional and IF NOT EXISTS idempotent; journal-table discipline.
	`CREATE TABLE IF NOT EXISTS evidence_events (
	  seq            INTEGER NOT NULL,
	  term           INTEGER NOT NULL,
	  provider       TEXT NOT NULL,
	  capability     TEXT NOT NULL,
	  model          TEXT NOT NULL,
	  runtime        TEXT NOT NULL,
	  kind           TEXT NOT NULL CHECK (kind IN
	                    ('success','failure','user_cancel','approval_wait','dependency_wait')),
	  latency_ms     INTEGER NOT NULL CHECK (latency_ms >= 0),
	  pressure       REAL,
	  code           TEXT NOT NULL DEFAULT '',
	  policy_version INTEGER NOT NULL DEFAULT 0,
	  recorded_at_ms INTEGER NOT NULL,
	  PRIMARY KEY (seq)
	) STRICT`,
	`CREATE INDEX IF NOT EXISTS evidence_events_key_seq ON evidence_events(provider, capability, model, runtime, seq)`,
	// Schema rev 5 (§5 on-node session state): journaled per-session state
	// rows keyed by (task, session id). New table, so the CREATE is
	// unconditional and IF NOT EXISTS idempotent; journal-table discipline.
	`CREATE TABLE IF NOT EXISTS onnode_sessions (
	  task_id       TEXT NOT NULL,
	  session_id    TEXT NOT NULL,
	  state         TEXT NOT NULL CHECK (state IN
	                  ('bound','restored','torn-down','closed')),
	  updated_at_ms INTEGER NOT NULL,
	  PRIMARY KEY (task_id, session_id)
	) STRICT`,
	`CREATE TABLE IF NOT EXISTS leases (
	  lease_id             TEXT PRIMARY KEY,
	  entity_id            TEXT NOT NULL,
	  capability_id        TEXT NOT NULL,
	  holder_principal_id  TEXT NOT NULL,
	  grant_ids_json       TEXT NOT NULL DEFAULT '[]',
	  authority_term       INTEGER NOT NULL,
	  resource_epoch       INTEGER NOT NULL,
	  expires_at_ms        INTEGER NOT NULL,
	  state                TEXT NOT NULL DEFAULT 'active'
	                       CHECK (state IN ('active','released','revoked')),
	  revocation_epoch     INTEGER NOT NULL DEFAULT 0,
	  created_at_ms        INTEGER NOT NULL,
	  renewed_at_ms        INTEGER,
	  released_at_ms       INTEGER,
	  revocation_reason    TEXT
	) STRICT`,
	// Schema rev 6 (FNDW11-01): coordinator-durable operator node drains.
	// New table, so the CREATE is unconditional and IF NOT EXISTS idempotent.
	`CREATE TABLE IF NOT EXISTS node_drains (
	  node            TEXT PRIMARY KEY,
	  state           TEXT NOT NULL CHECK (state IN
	                   ('draining','drained','rejoined')),
	  since_ms        INTEGER NOT NULL,
	  done_ms         INTEGER NOT NULL DEFAULT 0,
	  boots_json      TEXT NOT NULL,
	  sessions_closed INTEGER NOT NULL DEFAULT 0,
	  leases_released INTEGER NOT NULL DEFAULT 0,
	  updated_at_ms   INTEGER NOT NULL
	) STRICT`,
}

// preRev2Shape reports whether the database carries a pre-rev-2 layout of the
// rev-2-era tables: both tasks and task_dependencies exist but at least one of
// the three rev-2 columns (tasks.cancellation_policy,
// task_dependencies.ownership / cancel_policy) is missing. Only that era has a
// column-shape difference; rev-3..6 only add whole tables.
func preRev2Shape(db *sql.DB) (bool, error) {
	tableExists := func(name string) (bool, error) {
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?`, name).Scan(&n); err != nil {
			return false, err
		}
		return n == 1, nil
	}
	hasTasks, err := tableExists("tasks")
	if err != nil {
		return false, err
	}
	hasDeps, err := tableExists("task_dependencies")
	if err != nil {
		return false, err
	}
	if !hasTasks || !hasDeps {
		return false, nil
	}
	hasColumn := func(table, column string) (bool, error) {
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info(?) WHERE name=?`, table, column).Scan(&n); err != nil {
			return false, err
		}
		return n == 1, nil
	}
	for _, want := range [][2]string{
		{"tasks", "cancellation_policy"},
		{"task_dependencies", "ownership"},
		{"task_dependencies", "cancel_policy"},
	} {
		ok, err := hasColumn(want[0], want[1])
		if err != nil {
			return false, err
		}
		if !ok {
			return true, nil
		}
	}
	return false, nil
}

// canonicalCreateSQL extracts the canonical CREATE TABLE IF NOT EXISTS
// statement for one rev-2-era table from the embedded schema.sql, so a rebuilt
// table's stored DDL text is byte-identical (after SQLite normalization) to a
// fresh database's — the property the protected genesis import fingerprints.
func canonicalCreateSQL(table string) (string, bool) {
	start := strings.Index(schemaSQL, "CREATE TABLE IF NOT EXISTS "+table+" (")
	if start < 0 {
		return "", false
	}
	end := strings.Index(schemaSQL[start:], "\n) STRICT;")
	if end < 0 {
		return "", false
	}
	return schemaSQL[start : start+end+len("\n) STRICT;")], true
}

// rebuildRev2Tables rewrites pre-rev-2 tasks and task_dependencies to their
// canonical rev-6-era shape, preserving every row. (W13-02(b): a tasks-ONLY
// legacy layout — tasks present but no task_dependencies — is not reached
// here: it is a pre-contract-era database, which preContractSchema flags and
// the protected genesis-import canonical gate refuses with the
// pre-contract / explicit-canonical-migration error rather than being silently
// rebuilt out of canonical order; see TestTasksOnlyLegacyLayoutIsRefused.) The
// old tables are renamed
// out of the way, canonical CREATEs (extracted from schema.sql) rebuild them at
// canonical column positions, rows are copied by name, and the legacy tables
// are dropped — all inside one transaction with foreign keys disabled, because
// task_dependencies references tasks. The schema.sql pass that runs after this
// helper then recreates the canonical indexes (their names are free again).
func rebuildRev2Tables(db *sql.DB) error {
	if _, err := db.Exec(`PRAGMA foreign_keys=OFF`); err != nil {
		return err
	}
	defer func() { _, _ = db.Exec(`PRAGMA foreign_keys=ON`) }()
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Drop every explicit index on the two tables first: renaming a table
	// keeps its index names occupied, which would make the later schema.sql
	// CREATE INDEX IF NOT EXISTS pass silently skip the canonical tables.
	rows, err := tx.Query(`SELECT name FROM sqlite_master WHERE type='index' AND tbl_name IN ('tasks','task_dependencies') AND name NOT LIKE 'sqlite_%'`)
	if err != nil {
		return err
	}
	var indexes []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return err
		}
		indexes = append(indexes, name)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	for _, name := range indexes {
		if _, err := tx.Exec("DROP INDEX " + quoteIdentifier(name)); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(`ALTER TABLE task_dependencies RENAME TO __mig_task_dependencies_old`); err != nil {
		return err
	}
	if _, err := tx.Exec(`ALTER TABLE tasks RENAME TO __mig_tasks_old`); err != nil {
		return err
	}
	for _, table := range []string{"tasks", "task_dependencies"} {
		create, ok := canonicalCreateSQL(table)
		if !ok {
			return fmt.Errorf("fabric/store: canonical CREATE for %s not found in schema.sql", table)
		}
		if _, err := tx.Exec(create); err != nil {
			return err
		}
	}
	for _, pair := range [][2]string{{"__mig_tasks_old", "tasks"}, {"__mig_task_dependencies_old", "task_dependencies"}} {
		oldName, newName := pair[0], pair[1]
		cols, err := tableColumns(tx, oldName)
		if err != nil {
			return err
		}
		if len(cols) > 0 {
			colList := make([]string, 0, len(cols))
			for _, c := range cols {
				colList = append(colList, quoteIdentifier(c))
			}
			q := "INSERT INTO " + quoteIdentifier(newName) + " (" + strings.Join(colList, ",") +
				") SELECT " + strings.Join(colList, ",") + " FROM " + quoteIdentifier(oldName)
			if _, err := tx.Exec(q); err != nil {
				// W13-02(a): a legacy row that violates a CURRENT canonical
				// CHECK (e.g. an invalid cancellation_policy / ownership /
				// cancel_policy token stored by an older append-heal that had
				// no check on the column) fails the copy with a raw
				// constraint error and rolls the whole heal back. Turn
				// constraint/DB failures into a precise heal error that names
				// the legacy shape and tells the operator what to do; other
				// (mechanical) errors stay plain.
				if isHealConstraintErr(err) {
					return fmt.Errorf("%w: copying %s into its canonical rebuild failed: %v; legacy rows must satisfy the current CHECKs (e.g. tasks.cancellation_policy, task_dependencies.ownership / cancel_policy) — migrate never guesses legacy semantics; repair or quarantine the offending rows and re-run the heal", ErrMigrationHealConstraint, newName, err)
				}
				return err
			}
		}
	}
	if _, err := tx.Exec(`DROP TABLE __mig_task_dependencies_old`); err != nil {
		return err
	}
	if _, err := tx.Exec(`DROP TABLE __mig_tasks_old`); err != nil {
		return err
	}
	return tx.Commit()
}

// isHealConstraintErr reports whether an error is a SQLite constraint/DB
// failure (CHECK, NOT NULL, UNIQUE, FOREIGN KEY or type) rather than a
// mechanical statement error, by the driver's message text.
func isHealConstraintErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, token := range []string{"constraint", "check", "not null", "unique", "foreign key", "datatype mismatch"} {
		if strings.Contains(msg, token) {
			return true
		}
	}
	return false
}

// tableColumns returns a table's columns in stored order (PRAGMA table_info).
func tableColumns(q interface {
	Query(string, ...any) (*sql.Rows, error)
}, table string) ([]string, error) {
	rows, err := q.Query("PRAGMA table_info(" + quoteIdentifier(table) + ")")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var cid, notnull, pk int
		var column, typ string
		var defaultValue any
		if err := rows.Scan(&cid, &column, &typ, &notnull, &defaultValue, &pk); err != nil {
			return nil, err
		}
		cols = append(cols, column)
	}
	return cols, rows.Err()
}

func migrate(db *sql.DB) error {
	preContract, err := preContractSchema(db)
	if err != nil {
		return err
	}
	// Order-safe pre-rev-2 heal (migration seams #1/#2): when tasks /
	// task_dependencies exist without the rev-2 columns, schema.sql's
	// task_dependencies_cancel index (which references cancel_policy) would
	// fail before the ALTER list re-adds the column, and appending the
	// columns cannot reproduce the canonical column order and stored CREATE
	// text the protected genesis import's schema fingerprint requires.
	// Rebuild the two tables to their canonical shape (rows preserved) before
	// the schema.sql pass below creates the canonical tables' indexes.
	preRev2, err := preRev2Shape(db)
	if err != nil {
		return err
	}
	if preRev2 {
		if err := rebuildRev2Tables(db); err != nil {
			return err
		}
	}
	if _, err := db.Exec(schemaSQL); err != nil {
		return err
	}
	for _, stmt := range alters {
		_, err := db.Exec(stmt)
		if err != nil && !isDuplicateColumn(err) {
			return err
		}
	}
	// A pre-contract nonterminal row cannot be replayed safely by a new
	// coordinator: its reply schema, timeout, and safety/retry contract were
	// never persisted. Do not infer those fields from a live provider (which
	// could have changed while the row was in flight). Finalize it with an
	// explicit upgrade error so Await returns promptly and an operator can
	// resubmit it through the current Submit path. Succeeded rows are left
	// untouched; Await has a narrow compatibility path for their wholly empty
	// reply metadata.
	origin, err := migrationOrigin(db)
	if err != nil {
		return err
	}
	// A current coordinator must fence untyped nonterminal rows on every open,
	// not only on the ALTER that first introduced the columns. A rolled-back
	// (or interrupted) old coordinator can insert all-default rows into an
	// already-current schema, and provenance alone cannot distinguish those
	// rows from the rows left by a partially completed migration. Terminal
	// succeeded rows are deliberately excluded so their result remains readable
	// by the narrow legacy Await path.
	if err := retireLegacyTasks(db); err != nil {
		return err
	}
	if origin == "" {
		origin = "current"
		if preContract {
			origin = "legacy"
		}
		if _, err := db.Exec(`INSERT INTO schema_meta(key_name,value) VALUES('contract_origin',?)`, origin); err != nil {
			return err
		}
	}
	// Schema revision ledger (F16, seam #3): every database this canonical
	// migration produces carries the current revision stamp — schema_meta is a
	// journal table, so on genesis import the stamp rides the ledger image
	// into the journal and replays with it. A local (non-journal) heal
	// RE-STAMPS a stale legacy revision (recorded 1..Current-1) to the current
	// one, so a healed ledger imports as genesis with the same revision as a
	// fresh DB; a recorded revision at or beyond the current one is left
	// untouched (a future-recorded ledger must keep failing the guarded
	// opens, never be silently downgraded).
	var recorded string
	stampErr := db.QueryRow(`SELECT value FROM schema_meta WHERE key_name='schema.revision'`).Scan(&recorded)
	if stampErr != nil && !errors.Is(stampErr, sql.ErrNoRows) {
		return stampErr
	}
	if errors.Is(stampErr, sql.ErrNoRows) {
		if _, err := db.Exec(`INSERT INTO schema_meta(key_name,value) VALUES('schema.revision',?)`, strconv.Itoa(CurrentSchemaRevision)); err != nil {
			return err
		}
	} else {
		rev, perr := strconv.Atoi(strings.TrimSpace(recorded))
		if perr != nil {
			return perr
		}
		if rev < CurrentSchemaRevision {
			if _, err := db.Exec(`UPDATE schema_meta SET value=? WHERE key_name='schema.revision'`, strconv.Itoa(CurrentSchemaRevision)); err != nil {
				return err
			}
		}
	}
	return nil
}

func preContractSchema(db *sql.DB) (bool, error) {
	var tables int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='tasks'`).Scan(&tables); err != nil {
		return false, err
	}
	if tables == 0 {
		return false, nil
	}
	var columns int
	if err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('tasks') WHERE name='contract_fp'`).Scan(&columns); err != nil {
		return false, err
	}
	return columns == 0, nil
}

func migrationOrigin(db *sql.DB) (string, error) {
	var origin string
	err := db.QueryRow(`SELECT value FROM schema_meta WHERE key_name='contract_origin'`).Scan(&origin)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return origin, err
}

// retireLegacyTasks atomically finalizes rows that cannot be replayed under a
// current typed contract and appends one upgrade event per row. It is safe to
// run on every open: the predicate is limited to nonterminal rows whose entire
// contract is absent, while succeeded rows retain their legacy Await path.
func retireLegacyTasks(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err := tx.Query(`UPDATE tasks
		SET state='failed', finalized_at=updated_at,
			block_reason=NULL, lease_owner=NULL, lease_node='', lease_until=NULL, reserved_json=NULL,
			charged_window_at=NULL,
			error_json=json_object('code','SCHEMA_MISMATCH','retryable',json('false'),
				'message','task predates the capability contract upgrade; resubmit it')
		WHERE state IN ('pending','eligible','leased','running','blocked')
		  AND request_type=''
		  AND length(reply_fp)=0
		  AND reply_type=''
		  AND length(contract_fp)=0
		  AND capability_timeout_ms=0
		RETURNING task_id, lease_epoch`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var epoch uint64
		if err := rows.Scan(&id, &epoch); err != nil {
			return err
		}
		var seq int64
		if err := tx.QueryRow(`SELECT COALESCE(MAX(seq), 0) + 1 FROM task_events WHERE task_id=?`, id).Scan(&seq); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO task_events(task_id,seq,ts,epoch,type,payload_json,dedupe_key)
			VALUES(?,?,?,?,?,?,?)
			ON CONFLICT DO NOTHING`, id, seq, time.Now().UnixMilli(), epoch, "FAILED",
			`{"code":"SCHEMA_MISMATCH","reason":"capability contract upgrade"}`, "upgrade-contract:"+id); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return tx.Commit()
}

func isDuplicateColumn(err error) bool {
	return strings.Contains(err.Error(), "duplicate column name")
}
