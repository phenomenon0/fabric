package store

import (
	"database/sql"
	_ "embed"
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

func migrate(db *sql.DB) error {
	preContract, err := preContractSchema(db)
	if err != nil {
		return err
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
	// Schema revision ledger (F16): every database this canonical migration
	// produces carries the current revision stamp. schema_meta is a journal
	// table, so on genesis import the stamp rides the ledger image into the
	// journal and replays with it.
	if _, err := db.Exec(`INSERT INTO schema_meta(key_name,value) VALUES('schema.revision',?) ON CONFLICT(key_name) DO NOTHING`, strconv.Itoa(CurrentSchemaRevision)); err != nil {
		return err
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
