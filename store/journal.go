package store

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/phenomenon0/fabric/transitionlog"
)

// StagedGenesisSource names an operator-staged genesis import produced by
// CheckpointEngine.StageImport: Dir is the checkpoint engine root directory
// that holds imports/<StageID>. When JournalConfig.StagedGenesis is set, the
// genesis row image is sourced from the staged, verified part files instead of
// from the rows of the live ledger at cfg.db at open time. Staging changes the
// image's provenance (a verified snapshot of the quiesced ledger) and its
// upload atomicity (partial or corrupt uploads fail closed before any journal
// append); it does not change the genesis record's size envelope — the record
// is still one self-contained batch, identical to the direct path, and must
// fit the configured journal payload bound. Small imports may leave
// StagedGenesis nil and keep the existing direct genesis behavior.
type StagedGenesisSource struct {
	Dir     string
	StageID string
}

// JournalConfig is installed before a Store is exposed to a coordinator. Import
// is explicit: an existing local ledger must never silently become the genesis
// of a different cell. Context is the coordinator lifetime, not an HTTP request.
type JournalConfig struct {
	Log     transitionlog.Log
	Term    uint64
	Import  bool
	Timeout time.Duration
	// VerifyArtifacts verifies referenced remote bytes before the referencing
	// transition commits. Production protected mode supplies this callback.
	VerifyArtifacts func(context.Context, []string) error
	// StagedGenesis, when non-nil, sources genesis from the named staged parts
	// instead of the live ledger rows. See StagedGenesisSource. It is consulted
	// only by the genesis branch; opens that replay an existing journal ignore
	// it.
	StagedGenesis *StagedGenesisSource
}

type journalState struct {
	mu     sync.Mutex
	ctx    context.Context
	cfg    JournalConfig
	seq    uint64
	failed error
	schema string
	origin string
	tables map[string]journalTable
}

type journalTable struct {
	Name    string   `json:"name"`
	Columns []string `json:"columns"`
	Keys    []int    `json:"keys"`
}

// SQL values are tagged strings: integers never pass through float64 and BLOBs
// never turn into text. Concrete row images preserve random retry jitter and
// all other decisions made by the existing, fenced SQL transaction.
type journalValue [2]string
type journalChange struct {
	Table  string         `json:"table"`
	Delete bool           `json:"delete,omitempty"`
	Values []journalValue `json:"values"`
}
type journalBatch struct {
	Version int             `json:"version"`
	Schema  string          `json:"schema"`
	Changes []journalChange `json:"changes"`
}

// journalTables is the set of row-image tables the protected journal captures,
// replays and checkpoints. Schema rev 3 added the authority tables (grants,
// leases) so grant/lease rows ride the same journal, checkpoints and
// StateDigest as every other operational table.
var journalTables = []string{"queues", "schema_meta", "workers", "tasks", "task_events", "run_secrets", "task_dependencies", "grants", "leases", "evidence_events", "onnode_sessions", "node_drains"}

// OpenJournal is the only writable open for an existing protected projection.
func OpenJournal(ctx context.Context, path string, cfg JournalConfig) (*Store, error) {
	if cfg.Log == nil || cfg.Term == 0 {
		return nil, errors.New("fabric/store: invalid journal configuration")
	}
	if err := journalOpenPreflight(ctx, path, cfg); err != nil {
		return nil, err
	}
	s, err := openStore(path, true)
	if err != nil {
		return nil, err
	}
	if err := s.EnableJournal(ctx, cfg); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

// Existing local ledgers must pass import admission before openStore can run
// migrations (which may finalize legacy untyped tasks). A refused recovery is
// not permission to modify those rows, even when no projection marker exists.
func journalOpenPreflight(ctx context.Context, path string, cfg JournalConfig) error {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) || (err == nil && info.Size() == 0) || path == ":memory:" {
		return nil
	}
	if err != nil {
		return err
	}
	db, err := sql.Open("sqlite", dsn(path, true))
	if err != nil {
		return err
	}
	defer db.Close()
	var protected int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='fabric_projection'`).Scan(&protected); err != nil {
		return err
	}
	if protected != 0 {
		return nil
	}
	if !cfg.Import {
		return errors.New("fabric/store: untracked existing ledger requires explicit genesis import")
	}
	head, err := cfg.Log.Head(ctx)
	if err != nil {
		return err
	}
	if head.Term != cfg.Term {
		return transitionlog.ErrFenced
	}
	entries, err := cfg.Log.Read(ctx, 1, transitionlog.MaxReadLimit)
	if err != nil {
		return err
	}
	if len(entries) == 0 || entries[0].Record.Kind != transitionlog.KindTerm {
		return errors.New("fabric/store: journal has no authority barrier")
	}
	for _, entry := range entries {
		if entry.Record.Kind == transitionlog.KindTransition {
			return errors.New("fabric/store: refusing to overlay journal on an untracked existing ledger")
		}
	}
	if head.Sequence > uint64(len(entries)) {
		return errors.New("fabric/store: genesis cannot be inferred from a partial journal")
	}
	actual, err := journalSchemaFingerprint(db)
	if err != nil {
		return fmt.Errorf("fabric/store: explicit canonical migration required before import: %w", err)
	}
	canonical, err := canonicalJournalSchema()
	if err != nil {
		return err
	}
	if actual != canonical {
		return errors.New("fabric/store: genesis schema cannot be recreated on a fresh projection; explicit canonical migration required")
	}
	return nil
}

// loadStagedGenesis verifies one staged genesis import (CheckpointEngine.
// StageImport's pending parts) and decodes its row image. It fails closed — no
// genesis record is appended — when the stage is missing, incomplete, corrupt,
// or not recorded under this build's canonical schema, so a partial or
// non-canonical upload is never a committed import and rows can never be
// applied positionally against a schema the image was not stamped with. The
// decoded rows are the same canonical, primary-key-ordered images genesisRows
// would have read from a live local ledger.
func loadStagedGenesis(src *StagedGenesisSource) ([]journalChange, error) {
	if src == nil || src.Dir == "" || src.StageID == "" ||
		strings.ContainsAny(src.StageID, "/\\") || strings.Contains(src.StageID, "..") {
		return nil, fmt.Errorf("%w: invalid staged genesis source", ErrImportIncomplete)
	}
	stageDir := filepath.Join(src.Dir, importsDirName, src.StageID)
	data, err := os.ReadFile(filepath.Join(stageDir, importPendingName))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("%w: stage %s has no pending manifest", ErrImportIncomplete, src.StageID)
	}
	if err != nil {
		return nil, err
	}
	var m ImportManifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("%w: stage %s: %v", ErrImportIncomplete, src.StageID, err)
	}
	// Schema gate, mirroring the direct-import path (journalOpenPreflight
	// refuses a non-canonical source) and FinalizeImport (materialize refuses
	// a non-matching SchemaHash): the staged image must be recorded under this
	// build's canonical schema, or its rows could be applied positionally
	// against a different column layout than the one they were stamped with.
	if m.SchemaHash == "" {
		return nil, fmt.Errorf("%w: stage %s carries no schema fingerprint", ErrImportIncomplete, src.StageID)
	}
	canonical, err := canonicalJournalSchema()
	if err != nil {
		return nil, err
	}
	if m.SchemaHash != canonical {
		return nil, fmt.Errorf("%w: staged genesis schema %s is not this build's canonical schema %s", ErrCheckpointConflict, shortHash(m.SchemaHash), shortHash(canonical))
	}
	if err := verifyDir(stageDir, m.Parts, m.ContentHash, m.Format); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%w: stage %s: %v", ErrImportIncomplete, src.StageID, err)
		}
		return nil, fmt.Errorf("%w: stage %s: %v", ErrCheckpointCorrupt, src.StageID, err)
	}
	return readParts(stageDir, CheckpointManifest{Format: m.Format, ContentHash: m.ContentHash, Parts: m.Parts})
}

// adoptLegacyRevision appends the journaled 0 -> 1 schema-revision adoption
// for a pre-revision protected projection (FNDW3-02). The record's content is
// fully determined by (journal origin, head sequence), so a crash between the
// append and the local replay retries under the same head as a byte-identical
// duplicate that the journal's command deduplication resolves to the original
// receipt — adoption happens exactly once per journal. at_ms in the recorded
// history entry is 0: the record is deterministic so exactly-once adoption
// cannot be broken by a wall clock on retry.
func adoptLegacyRevision(ctx context.Context, cfg JournalConfig, j *journalState, storedSchema string, head transitionlog.Head) error {
	canonical, err := canonicalJournalSchema()
	if err != nil {
		return err
	}
	if storedSchema == "" || storedSchema != canonical {
		// A projection whose stored schema is not this build's canonical
		// fingerprint is not a same-schema legacy projection; leave it
		// unadopted rather than stamping a revision it cannot attest.
		return nil
	}
	history, err := json.Marshal([]SchemaAdvance{{From: 0, To: CurrentSchemaRevision}})
	if err != nil {
		return err
	}
	changes := []journalChange{
		{Table: "schema_meta", Values: []journalValue{{"text", schemaRevisionKey}, {"text", strconv.Itoa(CurrentSchemaRevision)}}},
		{Table: "schema_meta", Values: []journalValue{{"text", schemaAdvancesKey}, {"text", string(history)}}},
	}
	batch, err := json.Marshal(journalBatch{Version: 1, Schema: j.schema, Changes: changes})
	if err != nil {
		return err
	}
	record := transitionlog.Record{
		Version:          transitionlog.Version,
		CommandID:        fmt.Sprintf("schema-adopt:%s:%d", j.origin, head.Sequence),
		Term:             cfg.Term,
		ExpectedSequence: head.Sequence,
		Kind:             transitionlog.KindTransition,
		Batch:            batch,
	}
	receipt, err := cfg.Log.Append(ctx, record)
	if err != nil {
		return fmt.Errorf("fabric/store: legacy schema adoption append: %w", err)
	}
	_, _, expectedDigest, err := transitionlog.CanonicalRecord(record)
	if err != nil {
		return err
	}
	if receipt.Digest != expectedDigest || receipt.Sequence != head.Sequence+1 || receipt.Term != cfg.Term {
		return errors.New("fabric/store: journal returned a mismatched receipt for legacy schema adoption")
	}
	return nil
}

// EnableJournal replays committed state and installs transaction-local capture.
// It must run before any concurrent access. A poisoned Store must be closed and
// reopened: continuing after an ambiguous append could fork acknowledged state.
func (s *Store) EnableJournal(ctx context.Context, cfg JournalConfig) error {
	if s.journal != nil || cfg.Log == nil || cfg.Term == 0 {
		return errors.New("fabric/store: invalid journal configuration")
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	j := &journalState{ctx: ctx, cfg: cfg, tables: map[string]journalTable{}}
	// Current-shape gate (FNDW4-01, extended to rev 3): a projection whose SQL
	// shape predates the current schema revision's additions (rev-2 columns on
	// tasks/task_dependencies; rev-3 grants/leases tables) is refused before
	// any introspection, replay or write with the migration-required sentinel.
	// migrate() never runs on protected databases, so such a projection would
	// otherwise pass the stored-vs-live fingerprint check and then fail
	// per-call once rev-3 code touches the missing tables/columns. The check is
	// table/column presence on the live database — it must run before
	// journalTables introspection, which itself would fail on the missing
	// tables.
	gaps, err := journalSchemaShapeGaps(s.w)
	if err != nil {
		return err
	}
	if len(gaps) > 0 {
		// FNDW9-04: name exactly which rev-2 columns / rev-3 tables are
		// missing so the operator knows what joint tooling would have to add.
		return fmt.Errorf("%w: %s", ErrSchemaMigrationRequired, strings.Join(gaps, "; "))
	}
	for _, name := range journalTables {
		rows, err := s.w.Query("PRAGMA table_info(" + quoteIdentifier(name) + ")")
		if err != nil {
			return err
		}
		d := journalTable{Name: name}
		for rows.Next() {
			var cid, notnull, pk int
			var column, typ string
			var defaultValue any
			if err := rows.Scan(&cid, &column, &typ, &notnull, &defaultValue, &pk); err != nil {
				rows.Close()
				return err
			}
			if pk > 0 {
				d.Keys = append(d.Keys, len(d.Columns))
			}
			d.Columns = append(d.Columns, column)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if len(d.Keys) == 0 {
			return fmt.Errorf("fabric/store: journal table %s has no primary key", name)
		}
		j.tables[name] = d
	}
	schema, err := journalSchemaFingerprint(s.w)
	if err != nil {
		return err
	}
	j.schema = schema
	var protected int
	if err := s.w.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='fabric_projection'`).Scan(&protected); err != nil {
		return err
	}
	var storedSchema, storedOrigin, appliedHash string
	if protected != 0 {
		err = s.w.QueryRow(`SELECT applied_seq,schema_hash,origin_hash,applied_hash FROM fabric_projection WHERE singleton=1`).Scan(&j.seq, &storedSchema, &storedOrigin, &appliedHash)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	if storedSchema != "" && storedSchema != j.schema {
		return errors.New("fabric/store: projection schema differs; explicit migration required")
	}
	// Schema revision ledger (F16/FNDW3-02): a projection recorded under a
	// newer schema revision than this build understands is refused before any
	// replay — a downgrade open can never advance rows it cannot interpret. A
	// protected projection without a recorded revision predates the ledger;
	// EnableJournal adopts it onto the current revision with one journaled
	// 0 -> 1 transition at this open (legacyUnstamped below), so in-place and
	// fresh-replay hosts converge on identical schema_meta content. The adopt
	// is forward only — there is never a silent downgrade.
	legacyUnstamped := false
	if protected != 0 {
		var revisionRaw string
		revErr := s.w.QueryRow(`SELECT value FROM schema_meta WHERE key_name='schema.revision'`).Scan(&revisionRaw)
		if revErr != nil && !errors.Is(revErr, sql.ErrNoRows) {
			return revErr
		}
		if revErr == nil {
			revision, convErr := parseSchemaRevision(revisionRaw)
			if convErr != nil {
				return convErr
			}
			if revision > CurrentSchemaRevision {
				return fmt.Errorf("%w: projection revision %d vs this build's revision %d", ErrSchemaRevisionAhead, revision, CurrentSchemaRevision)
			}
		} else {
			legacyUnstamped = true
		}
	}
	head, err := cfg.Log.Head(ctx)
	if err != nil {
		return err
	}
	if head.Term != cfg.Term {
		return transitionlog.ErrFenced
	}
	first, err := cfg.Log.Read(ctx, 1, 1)
	if err != nil {
		return err
	}
	if len(first) != 1 || first[0].Record.Kind != transitionlog.KindTerm || first[0].Receipt.Sequence != 1 {
		return errors.New("fabric/store: journal has no authority barrier")
	}
	j.origin = first[0].Receipt.Digest
	if storedOrigin != "" && storedOrigin != j.origin {
		return errors.New("fabric/store: projection belongs to a different journal")
	}
	if j.seq > head.Sequence {
		return errors.New("fabric/store: projection is ahead of authoritative journal")
	}
	if j.seq > 0 {
		last, err := cfg.Log.Read(ctx, j.seq, 1)
		if err != nil {
			return err
		}
		if len(last) != 1 || last[0].Receipt.Digest != appliedHash {
			return errors.New("fabric/store: applied record does not match authoritative journal")
		}
	}
	// Legacy adopt-on-open (FNDW3-02): a pre-revision protected projection
	// (validated above: same stored schema, not ahead of the journal, applied
	// record matches) is adopted onto revision 1 by one journaled transition.
	// Recording the adoption in the journal — never only in the local DB —
	// makes in-place and fresh-replay hosts converge on identical schema_meta
	// (and therefore identical StateDigest/checkpoint images), and the replay
	// below applies the record like any other suffix.
	if legacyUnstamped && j.seq > 0 {
		if err := adoptLegacyRevision(ctx, cfg, j, storedSchema, head); err != nil {
			return err
		}
	}
	if j.seq == 0 {
		var count int
		if err := s.w.QueryRow(`SELECT COUNT(*) FROM tasks`).Scan(&count); err != nil {
			return err
		}
		if count > 0 && !cfg.Import {
			return errors.New("fabric/store: nonempty ledger requires explicit genesis import")
		}
		entries, err := cfg.Log.Read(ctx, 1, transitionlog.MaxReadLimit)
		if err != nil {
			return err
		}
		hasState := false
		for _, e := range entries {
			if e.Record.Kind == transitionlog.KindTransition {
				hasState = true
				break
			}
		}
		if !hasState && head.Sequence > uint64(len(entries)) {
			return errors.New("fabric/store: genesis cannot be inferred from a partial journal")
		}
		if !hasState {
			if !cfg.Import {
				return errors.New("fabric/store: empty journal requires explicit genesis import")
			}
			canonical, err := canonicalJournalSchema()
			if err != nil {
				return err
			}
			if j.schema != canonical {
				return errors.New("fabric/store: genesis schema cannot be recreated on a fresh projection; explicit canonical migration required")
			}
			// A staged genesis imports its row image from the operator-staged,
			// verified parts (provenance + upload atomicity); anything else
			// keeps reading the local rows. Both produce the same single,
			// self-contained genesis record with the same size envelope, so
			// replay on a replacement host works from the journal alone.
			var changes []journalChange
			if cfg.StagedGenesis != nil {
				changes, err = loadStagedGenesis(cfg.StagedGenesis)
			} else {
				changes, err = s.genesisRows(j)
			}
			if err != nil {
				return err
			}
			// A genesis image recorded under a future schema revision is refused
			// before the genesis record is appended: the projection would open
			// once, then every later open would hit the downgrade guard.
			revision, hasRevision, revErr := schemaRevisionFromChanges(changes)
			if revErr != nil {
				return revErr
			}
			if hasRevision && revision > CurrentSchemaRevision {
				return fmt.Errorf("%w: genesis recorded under revision %d vs this build's revision %d", ErrSchemaRevisionAhead, revision, CurrentSchemaRevision)
			}
			batch, _ := json.Marshal(journalBatch{Version: 1, Schema: j.schema, Changes: changes})
			if err := verifyChangeArtifacts(ctx, j, changes); err != nil {
				return err
			}
			_, err = cfg.Log.Append(ctx, transitionlog.Record{Version: transitionlog.Version, CommandID: "genesis:" + strconv.FormatUint(cfg.Term, 10), Term: cfg.Term, ExpectedSequence: head.Sequence, Kind: transitionlog.KindTransition, Batch: batch})
			if err != nil {
				return err
			}
		} else if !s.projectionFresh {
			return errors.New("fabric/store: refusing to overlay journal on an untracked existing ledger")
		}
		// Genesis is a complete image. Remove defaults before replay so omitted
		// or deleted rows cannot survive as independent local state.
		tx, err := s.w.Begin()
		if err != nil {
			return err
		}
		// Mark protection only after validation. Reset and the first authority
		// receipt are atomic, so an interrupted replay can reopen this same
		// empty projection instead of mistaking it for unrelated local state.
		if _, err = tx.Exec(`CREATE TABLE IF NOT EXISTS fabric_projection (singleton INTEGER PRIMARY KEY CHECK(singleton=1), applied_seq INTEGER NOT NULL, schema_hash TEXT NOT NULL, origin_hash TEXT NOT NULL, applied_hash TEXT NOT NULL)`); err != nil {
			tx.Rollback()
			return err
		}
		for i := len(journalTables) - 1; i >= 0; i-- {
			if _, err = tx.Exec("DELETE FROM " + quoteIdentifier(journalTables[i])); err != nil {
				break
			}
		}
		if err != nil {
			tx.Rollback()
			return err
		}
		if err = saveProjection(tx, j, first[0].Receipt); err != nil {
			tx.Rollback()
			return err
		}
		if err = tx.Commit(); err != nil {
			return err
		}
		j.seq = first[0].Receipt.Sequence
	}
	if err := s.replayJournal(j); err != nil {
		return err
	}
	if err := s.installCapture(j); err != nil {
		return err
	}
	s.journal = j
	return nil
}

// journalSchemaShapeGaps reports which pieces of the current schema-revision
// shape are missing from a live database: the revision-3 grants/leases tables
// and the revision-2 columns on tasks / task_dependencies. It queries only
// sqlite_master / table_info directly, so it is safe to run before the
// journalTables introspection (which assumes the tables exist). The returned
// strings name the exact missing elements so the migration-required refusal
// tells the operator what joint tooling would have to add (FNDW9-04).
func journalSchemaShapeGaps(db *sql.DB) ([]string, error) {
	var gaps []string
	missingTables := func(names ...string) ([]string, error) {
		var missing []string
		for _, name := range names {
			var n int
			if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?`, name).Scan(&n); err != nil {
				return nil, err
			}
			if n == 0 {
				missing = append(missing, name)
			}
		}
		return missing, nil
	}
	if missing, err := missingTables("grants", "leases"); err != nil {
		return nil, err
	} else if len(missing) > 0 {
		gaps = append(gaps, "missing revision-3 tables: "+strings.Join(missing, ", "))
	}
	if missing, err := missingTables("evidence_events"); err != nil {
		return nil, err
	} else if len(missing) > 0 {
		gaps = append(gaps, "missing revision-4 tables: "+strings.Join(missing, ", "))
	}
	if missing, err := missingTables("onnode_sessions"); err != nil {
		return nil, err
	} else if len(missing) > 0 {
		gaps = append(gaps, "missing revision-5 tables: "+strings.Join(missing, ", "))
	}
	if missing, err := missingTables("node_drains"); err != nil {
		return nil, err
	} else if len(missing) > 0 {
		gaps = append(gaps, "missing revision-6 tables: "+strings.Join(missing, ", "))
	}
	hasColumn := func(table, column string) (bool, error) {
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info(?) WHERE name=?`, table, column).Scan(&n); err != nil {
			return false, err
		}
		return n == 1, nil
	}
	var missingColumns []string
	for _, want := range [][2]string{
		{"tasks", "cancellation_policy"},
		{"task_dependencies", "ownership"},
		{"task_dependencies", "cancel_policy"},
	} {
		ok, err := hasColumn(want[0], want[1])
		if err != nil {
			return nil, err
		}
		if !ok {
			missingColumns = append(missingColumns, want[0]+"."+want[1])
		}
	}
	if len(missingColumns) > 0 {
		gaps = append(gaps, "missing revision-2 columns: "+strings.Join(missingColumns, ", "))
	}
	return gaps, nil
}

func quoteIdentifier(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

func valueExpression(prefix, column string) string {
	v := prefix + "." + quoteIdentifier(column)
	return "json_array(typeof(" + v + "),CASE typeof(" + v + ") WHEN 'null' THEN '' WHEN 'blob' THEN hex(" + v + ") WHEN 'real' THEN printf('%!.17g'," + v + ") ELSE CAST(" + v + " AS TEXT) END)"
}

func (s *Store) installCapture(j *journalState) error {
	if _, err := s.w.Exec(`CREATE TEMP TABLE fabric_changes (seq INTEGER PRIMARY KEY, table_name TEXT NOT NULL, deleted INTEGER NOT NULL, row_json TEXT NOT NULL)`); err != nil {
		return err
	}
	for _, name := range journalTables {
		d := j.tables[name]
		for _, op := range []string{"INSERT", "UPDATE", "DELETE"} {
			prefix := "NEW"
			deleted := 0
			if op == "DELETE" {
				prefix = "OLD"
				deleted = 1
			}
			var values []string
			for _, column := range d.Columns {
				values = append(values, valueExpression(prefix, column))
			}
			query := fmt.Sprintf("CREATE TEMP TRIGGER %s AFTER %s ON main.%s BEGIN INSERT INTO fabric_changes(table_name,deleted,row_json) VALUES('%s',%d,json_array(%s)); END", quoteIdentifier("fabric_capture_"+name+"_"+op), op, quoteIdentifier(name), name, deleted, strings.Join(values, ","))
			if op == "UPDATE" {
				var oldValues, keyChanged []string
				for _, column := range d.Columns {
					oldValues = append(oldValues, valueExpression("OLD", column))
				}
				for _, k := range d.Keys {
					q := quoteIdentifier(d.Columns[k])
					keyChanged = append(keyChanged, "OLD."+q+" IS NOT NEW."+q)
				}
				query = fmt.Sprintf("CREATE TEMP TRIGGER %s AFTER UPDATE ON main.%s BEGIN INSERT INTO fabric_changes(table_name,deleted,row_json) SELECT '%s',1,json_array(%s) WHERE %s; INSERT INTO fabric_changes(table_name,deleted,row_json) VALUES('%s',0,json_array(%s)); END", quoteIdentifier("fabric_capture_"+name+"_"+op), quoteIdentifier(name), name, strings.Join(oldValues, ","), strings.Join(keyChanged, " OR "), name, strings.Join(values, ","))
			}
			if _, err := s.w.Exec(query); err != nil {
				return err
			}
		}
	}
	return nil
}

func encodeJournalValue(v any) (journalValue, error) {
	switch x := v.(type) {
	case nil:
		return journalValue{"null", ""}, nil
	case string:
		return journalValue{"text", x}, nil
	case []byte:
		return journalValue{"blob", hex.EncodeToString(x)}, nil
	case int64:
		return journalValue{"integer", strconv.FormatInt(x, 10)}, nil
	case float64:
		return journalValue{"real", strconv.FormatFloat(x, 'g', 17, 64)}, nil
	default:
		return journalValue{}, fmt.Errorf("fabric/store: unsupported SQL value %T", v)
	}
}
func decodeJournalValue(v journalValue) (any, error) {
	switch v[0] {
	case "null":
		return nil, nil
	case "text":
		return v[1], nil
	case "blob":
		return hex.DecodeString(v[1])
	case "integer":
		return strconv.ParseInt(v[1], 10, 64)
	case "real":
		return strconv.ParseFloat(v[1], 64)
	default:
		return nil, fmt.Errorf("fabric/store: unknown SQL value type %q", v[0])
	}
}

func (s *Store) genesisRows(j *journalState) ([]journalChange, error) {
	var changes []journalChange
	for _, name := range journalTables {
		d := j.tables[name]
		var order []string
		for _, k := range d.Keys {
			order = append(order, quoteIdentifier(d.Columns[k]))
		}
		rows, err := s.w.Query("SELECT * FROM " + quoteIdentifier(name) + " ORDER BY " + strings.Join(order, ","))
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			values := make([]any, len(d.Columns))
			ptrs := make([]any, len(values))
			for i := range values {
				ptrs[i] = &values[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				rows.Close()
				return nil, err
			}
			change := journalChange{Table: name}
			for _, v := range values {
				encoded, err := encodeJournalValue(v)
				if err != nil {
					rows.Close()
					return nil, err
				}
				change.Values = append(change.Values, encoded)
			}
			changes = append(changes, change)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return changes, nil
}

func (t *transaction) commitJournal() error {
	j := t.store.journal
	rows, err := t.Tx.Query(`SELECT table_name,deleted,row_json FROM temp.fabric_changes ORDER BY seq`)
	if err != nil {
		return err
	}
	var changes []journalChange
	for rows.Next() {
		var c journalChange
		var encoded string
		if err := rows.Scan(&c.Table, &c.Delete, &encoded); err != nil {
			rows.Close()
			return err
		}
		if err := json.Unmarshal([]byte(encoded), &c.Values); err != nil {
			rows.Close()
			return err
		}
		changes = append(changes, c)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if len(changes) == 0 {
		return nil
	}
	batch, err := json.Marshal(journalBatch{Version: 1, Schema: j.schema, Changes: changes})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(j.ctx, j.cfg.Timeout)
	defer cancel()
	if err := verifyChangeArtifacts(ctx, j, changes); err != nil {
		return err
	}
	record := transitionlog.Record{Version: transitionlog.Version, CommandID: string(NewID(time.Now())), Term: j.cfg.Term, ExpectedSequence: j.seq, Kind: transitionlog.KindTransition, Batch: batch}
	receipt, err := j.cfg.Log.Append(ctx, record)
	if err != nil {
		// Resolve only this exact append. A failed resolution poisons the writer;
		// reopening replays any entry committed despite a missing acknowledgment.
		resolveCtx, done := context.WithTimeout(j.ctx, j.cfg.Timeout)
		defer done()
		entry, resolveErr := j.cfg.Log.Resolve(resolveCtx, record.CommandID)
		if resolveErr != nil {
			j.failed = fmt.Errorf("fabric/store: journal append unresolved; reopen required: %w", err)
			return j.failed
		}
		receipt = entry.Receipt
	}
	_, _, expectedDigest, err := transitionlog.CanonicalRecord(record)
	if err != nil || receipt.Digest != expectedDigest || receipt.Sequence != j.seq+1 || receipt.Term != j.cfg.Term {
		j.failed = errors.New("fabric/store: journal returned a mismatched receipt")
		return j.failed
	}
	if err = saveProjection(t.Tx, j, receipt); err != nil {
		j.failed = err
		return err
	}
	if _, err = t.Tx.Exec(`DELETE FROM temp.fabric_changes`); err != nil {
		j.failed = err
		return err
	}
	j.seq = receipt.Sequence
	return nil
}

func (s *Store) replayJournal(j *journalState) error {
	for {
		entries, err := j.cfg.Log.Read(j.ctx, j.seq+1, 256)
		if err != nil {
			return err
		}
		if len(entries) == 0 {
			return nil
		}
		for _, entry := range entries {
			if entry.Receipt.Sequence != j.seq+1 {
				return errors.New("fabric/store: gap in authoritative journal")
			}
			tx, err := s.w.Begin()
			if err != nil {
				return err
			}
			if entry.Record.Kind == transitionlog.KindTransition {
				var batch journalBatch
				err = json.Unmarshal(entry.Record.Batch, &batch)
				if err == nil && (batch.Version != 1 || batch.Schema != j.schema) {
					err = errors.New("fabric/store: unsupported journal schema")
				}
				if err == nil {
					err = verifyChangeArtifacts(j.ctx, j, batch.Changes)
				}
				if err == nil {
					for _, change := range batch.Changes {
						if err = applyChange(tx, j, change); err != nil {
							break
						}
					}
				}
			}
			if err == nil {
				err = saveProjection(tx, j, entry.Receipt)
			}
			if err == nil {
				err = tx.Commit()
			} else {
				_ = tx.Rollback()
			}
			if err != nil {
				return err
			}
			j.seq = entry.Receipt.Sequence
		}
	}
}

func saveProjection(tx *sql.Tx, j *journalState, r transitionlog.Receipt) error {
	_, err := tx.Exec(`INSERT INTO fabric_projection VALUES(1,?,?,?,?) ON CONFLICT(singleton) DO UPDATE SET applied_seq=excluded.applied_seq,schema_hash=excluded.schema_hash,origin_hash=excluded.origin_hash,applied_hash=excluded.applied_hash`, r.Sequence, j.schema, j.origin, r.Digest)
	return err
}

func verifyChangeArtifacts(ctx context.Context, j *journalState, changes []journalChange) error {
	refs := map[string]bool{}
	for _, change := range changes {
		if change.Delete {
			continue
		}
		d := j.tables[change.Table]
		fields := map[string]string{}
		for i, column := range d.Columns {
			if i < len(change.Values) && change.Values[i][0] == "text" {
				fields[column] = change.Values[i][1]
			}
		}
		if change.Table == "tasks" {
			for _, key := range []string{"request_ref", "result_ref"} {
				if ref := fields[key]; ref != "" {
					refs[ref] = true
				}
			}
			if raw := fields["inputs_json"]; raw != "" {
				var inputs []string
				if err := json.Unmarshal([]byte(raw), &inputs); err != nil {
					return err
				}
				for _, ref := range inputs {
					refs[ref] = true
				}
			}
		}
		if change.Table == "task_events" && fields["type"] == "MANIFEST" {
			var payload struct {
				Manifest struct {
					Files map[string]struct {
						Addr string `json:"addr"`
					} `json:"files"`
				} `json:"manifest"`
			}
			if err := json.Unmarshal([]byte(fields["payload_json"]), &payload); err != nil {
				return err
			}
			for _, file := range payload.Manifest.Files {
				refs[file.Addr] = true
			}
		}
	}
	if len(refs) == 0 {
		return nil
	}
	if j.cfg.VerifyArtifacts == nil {
		return errors.New("fabric/store: referenced artifacts require a protected verifier")
	}
	list := make([]string, 0, len(refs))
	for ref := range refs {
		list = append(list, ref)
	}
	return j.cfg.VerifyArtifacts(ctx, list)
}

func applyChange(tx *sql.Tx, j *journalState, c journalChange) error {
	d, ok := j.tables[c.Table]
	if !ok || len(c.Values) != len(d.Columns) {
		return errors.New("fabric/store: malformed row transition")
	}
	values := make([]any, len(c.Values))
	for i, v := range c.Values {
		decoded, err := decodeJournalValue(v)
		if err != nil {
			return err
		}
		values[i] = decoded
	}
	var columns, marks, keys, updates []string
	for _, column := range d.Columns {
		q := quoteIdentifier(column)
		columns = append(columns, q)
		marks = append(marks, "?")
		updates = append(updates, q+"=excluded."+q)
	}
	for _, k := range d.Keys {
		keys = append(keys, quoteIdentifier(d.Columns[k]))
	}
	if c.Delete {
		var where []string
		var args []any
		for _, k := range d.Keys {
			where = append(where, quoteIdentifier(d.Columns[k])+"=?")
			args = append(args, values[k])
		}
		_, err := tx.Exec("DELETE FROM "+quoteIdentifier(c.Table)+" WHERE "+strings.Join(where, " AND "), args...)
		return err
	}
	_, err := tx.Exec("INSERT INTO "+quoteIdentifier(c.Table)+"("+strings.Join(columns, ",")+") VALUES("+strings.Join(marks, ",")+") ON CONFLICT("+strings.Join(keys, ",")+") DO UPDATE SET "+strings.Join(updates, ","), values...)
	return err
}
