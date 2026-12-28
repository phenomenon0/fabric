package store

// Verified checkpoints and fresh-database recovery for the journal-backed
// projection (grand plan Phase 2: "Add verified checkpoints tied to journal
// identity, schema, term and sequence … Recover from a verified checkpoint
// plus journal suffix … A corrupt latest checkpoint must have a valid retained
// fallback or fail closed").
//
// A checkpoint is the complete row image of every journal table (the same
// canonical encoding the transition journal itself uses), split into bounded
// part files whose digests are bound by a manifest. The manifest is written
// only after every part is on disk and fsynced, so a torn upload is never a
// committed checkpoint. The manifest ties the image to the journal: journal
// identity (the digest of the first, authority-barrier record), the projection
// schema hash, and the receipt digest + term of the applied sequence. Content
// hashes bind the parts to the manifest; journal receipts bind the manifest to
// the authoritative log.
//
// Recovery materializes a verified checkpoint onto a fresh, canonical SQLite
// projection and replays the journal suffix after the checkpoint's applied
// sequence through the existing OpenJournal path. Corruption of the newest
// retained checkpoint falls back to the next valid retained checkpoint; if no
// checkpoint verifies, recovery fails closed and never silently skips
// committed work — and a root that holds committed-but-unreadable checkpoints
// is never reported as "no checkpoints" (ErrNoCheckpoint is reserved for a
// genuinely empty or never-built root). Genesis imports stage the same
// part/manifest format; a partial upload is never a committed import.

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/phenomenon0/fabric/transitionlog"
)

// CheckpointFormatVersion is the format version of checkpoint part files and
// manifests. Bump it (and refuse older formats) whenever the encoding changes.
const CheckpointFormatVersion = 1

// File layout inside one committed checkpoint or staged import:
//
//	<dir>/checkpoint-<random>/manifest.json + part-000001.json, ...
//	<dir>/imports/<stage>/pending.json   + part-000001.json, ...
const (
	checkpointManifest  = "manifest.json"
	importsDirName      = "imports"
	importPendingName   = "pending.json"
	checkpointDirPrefix = "checkpoint-"
	defaultMaxPartBytes = 1 << 20
)

var (
	// ErrNoCheckpoint means no committed checkpoint verified against its parts
	// and the journal; the caller must fall back to a full genesis replay.
	ErrNoCheckpoint = errors.New("fabric/store: no usable retained checkpoint")
	// ErrCheckpointInvalid means a manifest or part set violates the format.
	ErrCheckpointInvalid = errors.New("fabric/store: invalid checkpoint")
	// ErrCheckpointCorrupt means a committed checkpoint failed content or
	// structure verification (part missing, digest mismatch, torn manifest).
	ErrCheckpointCorrupt = errors.New("fabric/store: corrupt checkpoint")
	// ErrCheckpointConflict means a checkpoint does not belong to the journal
	// it was offered to: different journal identity, schema, applied receipt,
	// or term. Recovery refuses it rather than replaying foreign state.
	ErrCheckpointConflict = errors.New("fabric/store: checkpoint conflicts with journal")
	// ErrCheckpointAhead means a checkpoint's applied sequence lies beyond the
	// authoritative journal head, so its state cannot be verified.
	ErrCheckpointAhead = errors.New("fabric/store: checkpoint ahead of journal")
	// ErrCheckpointTargetExists refuses to overwrite an existing database with
	// checkpoint or import state. An untracked existing ledger is never
	// overwritten with journal or snapshot state.
	ErrCheckpointTargetExists = errors.New("fabric/store: recovery target already exists")
	// ErrImportIncomplete means a staged genesis import is missing parts or its
	// pending manifest; partial uploads are not committed imports.
	ErrImportIncomplete = errors.New("fabric/store: staged import incomplete")
	// ErrNotJournalProjection means checkpoint building was offered a local
	// (non-journal) store, whose state has no journal identity to tie to.
	ErrNotJournalProjection = errors.New("fabric/store: checkpoint requires a journal-backed projection")
)

// CheckpointPart is one immutable part file of a checkpoint or staged import.
type CheckpointPart struct {
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
	Bytes  int64  `json:"bytes"`
}

// CheckpointManifest is the committed header of one verified checkpoint. It is
// written only after every part file is durably on disk.
type CheckpointManifest struct {
	Format      int              `json:"format"`
	JournalID   string           `json:"journal_id"` // digest of the first (authority barrier) record
	SchemaHash  string           `json:"schema_hash"`
	Term        uint64           `json:"term"` // term of the applied receipt
	AppliedSeq  uint64           `json:"applied_seq"`
	AppliedHash string           `json:"applied_hash"` // receipt digest at AppliedSeq
	ContentHash string           `json:"content_hash"`
	Parts       []CheckpointPart `json:"parts"`
	CreatedMS   int64            `json:"created_ms"`
}

// ImportManifest is the pending header of a staged genesis import. It is never
// committed by itself: only FinalizeImport, after every part verifies,
// materializes a ledger image from it.
type ImportManifest struct {
	Format      int              `json:"format"`
	SchemaHash  string           `json:"schema_hash"`
	ContentHash string           `json:"content_hash"`
	Parts       []CheckpointPart `json:"parts"`
	RowCounts   map[string]int64 `json:"row_counts,omitempty"`
	StagedMS    int64            `json:"staged_ms"`
}

// CheckpointOptions tune one CheckpointEngine.
type CheckpointOptions struct {
	// MaxPartBytes bounds each part file. Small values are useful in tests to
	// force multi-part checkpoints and exercise partial-upload failures.
	MaxPartBytes int
	// VerifyArtifacts, when non-nil, is consulted over the artifact references
	// inside a checkpoint's row image before the checkpoint is committed
	// (Build) and again before a retained checkpoint is used for recovery
	// (Recover). This is the same role the store's JournalConfig verifier plays
	// for journal records; checkpoint rows are not replayed, so they are
	// re-verified here instead.
	VerifyArtifacts func(context.Context, []string) error
}

// CheckpointEngine owns the retained checkpoint set under one directory. The
// engine is purely local: parts, manifests and materialized projections live
// under Dir on one host.
type CheckpointEngine struct {
	dir  string
	opts CheckpointOptions
	// mu serializes every operation that reads or mutates the checkpoint root
	// (Build, Recover, Trim, StageImport, FinalizeImport) so a single engine
	// instance is safe under concurrent use: temp files are unique per
	// operation and a target is never overwritten even if two recoveries race.
	// Cross-process use of one root directory is not supported (the checkpoint
	// set is single-operator, like the journal itself).
	mu sync.Mutex
}

// NewCheckpointEngine creates the checkpoint root directory.
func NewCheckpointEngine(dir string, opts CheckpointOptions) (*CheckpointEngine, error) {
	if dir == "" {
		return nil, errors.New("fabric/store: checkpoint engine requires a directory")
	}
	if opts.MaxPartBytes <= 0 {
		opts.MaxPartBytes = defaultMaxPartBytes
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return &CheckpointEngine{dir: dir, opts: opts}, nil
}

// ckQueryer is the small read surface Build and materialize need over either a
// *sql.DB or a *sql.Tx.
type ckQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// ckTableInfo mirrors EnableJournal's introspection over a queryer instead of
// the writer pool, so snapshots can run inside one consistent read snapshot.
func ckTableInfo(ctx context.Context, q ckQueryer) (map[string]journalTable, error) {
	info := make(map[string]journalTable, len(journalTables))
	for _, name := range journalTables {
		d := journalTable{Name: name}
		rows, err := q.QueryContext(ctx, "PRAGMA table_info("+quoteIdentifier(name)+")")
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var cid, notnull, pk int
			var column, typ string
			var defaultValue any
			if err := rows.Scan(&cid, &column, &typ, &notnull, &defaultValue, &pk); err != nil {
				rows.Close()
				return nil, err
			}
			if pk > 0 {
				d.Keys = append(d.Keys, len(d.Columns))
			}
			d.Columns = append(d.Columns, column)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if len(d.Keys) == 0 {
			return nil, fmt.Errorf("fabric/store: checkpoint table %s has no primary key", name)
		}
		info[name] = d
	}
	return info, nil
}

// ckSchemaFingerprint mirrors journalSchemaFingerprint over a queryer. Keeping
// the same material (column shapes + sqlite_master DDL, no fabric_projection,
// no persistent triggers) is what lets a checkpoint's SchemaHash equal the
// schema fingerprint OpenJournal computes on a fresh projection.
func ckSchemaFingerprint(ctx context.Context, q ckQueryer) (string, error) {
	info, err := ckTableInfo(ctx, q)
	if err != nil {
		return "", err
	}
	defs := make([]journalTable, 0, len(journalTables))
	for _, name := range journalTables {
		defs = append(defs, info[name])
	}
	ddlRows, err := q.QueryContext(ctx, `SELECT type,name,COALESCE(sql,'') FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' AND name != 'fabric_projection' ORDER BY type,name`)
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
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

// ckProjection is the fabric_projection singleton read inside one snapshot.
type ckProjection struct {
	present     bool
	seq         uint64
	schema      string
	origin      string
	appliedHash string
}

func ckReadProjection(ctx context.Context, q ckQueryer) (ckProjection, error) {
	var out ckProjection
	var count int
	if err := q.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='fabric_projection'`).Scan(&count); err != nil {
		return out, err
	}
	if count == 0 {
		return out, nil
	}
	out.present = true
	err := q.QueryRowContext(ctx, `SELECT applied_seq,schema_hash,origin_hash,applied_hash FROM fabric_projection WHERE singleton=1`).
		Scan(&out.seq, &out.schema, &out.origin, &out.appliedHash)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return out, err
	}
	if errors.Is(err, sql.ErrNoRows) {
		out.present = false
	}
	return out, nil
}

// ckReadTableRows reads one table's complete row image, ordered by primary key
// so the snapshot bytes are deterministic across hosts and rebuilds. Values
// use the same typed encoding as the transition journal.
func ckReadTableRows(ctx context.Context, q ckQueryer, d journalTable) ([]journalChange, error) {
	columns := make([]string, 0, len(d.Columns))
	for _, c := range d.Columns {
		columns = append(columns, quoteIdentifier(c))
	}
	order := make([]string, 0, len(d.Keys))
	for _, k := range d.Keys {
		order = append(order, quoteIdentifier(d.Columns[k]))
	}
	query := "SELECT " + strings.Join(columns, ",") + " FROM " + quoteIdentifier(d.Name) +
		" ORDER BY " + strings.Join(order, ",")
	rows, err := q.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []journalChange
	for rows.Next() {
		values := make([]any, len(d.Columns))
		ptrs := make([]any, len(values))
		for i := range values {
			ptrs[i] = &values[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		change := journalChange{Table: d.Name}
		for _, v := range values {
			encoded, err := encodeJournalValue(v)
			if err != nil {
				return nil, err
			}
			change.Values = append(change.Values, encoded)
		}
		out = append(out, change)
	}
	return out, rows.Err()
}

// ckSnapshot reads the complete row image of every journal table inside one
// consistent read snapshot, so the applied sequence and the rows it commits
// are always read together even while a writer is active.
func ckSnapshot(ctx context.Context, s *Store) ([]journalChange, error) {
	tx, err := s.r.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	info, err := ckTableInfo(ctx, tx)
	if err != nil {
		return nil, err
	}
	var all []journalChange
	for _, name := range journalTables {
		rows, err := ckReadTableRows(ctx, tx, info[name])
		if err != nil {
			return nil, err
		}
		all = append(all, rows...)
	}
	return all, nil
}

// journalFirst returns the digest of the first record — the journal identity a
// projection (and checkpoint) is tied to.
func journalFirst(ctx context.Context, log transitionlog.Log) (string, error) {
	if log == nil {
		return "", errors.New("fabric/store: checkpoint requires the authoritative journal")
	}
	entries, err := log.Read(ctx, 1, 1)
	if err != nil {
		return "", err
	}
	if len(entries) != 1 {
		return "", errors.New("fabric/store: journal has no authority barrier")
	}
	return entries[0].Receipt.Digest, nil
}

func ckJournalOrigin(ctx context.Context, log transitionlog.Log, origin string) error {
	actual, err := journalFirst(ctx, log)
	if err != nil {
		return err
	}
	if actual != origin {
		return fmt.Errorf("%w: projection journal identity %s does not match log identity %s", ErrCheckpointConflict, shortHash(origin), shortHash(actual))
	}
	return nil
}

// Build captures the projection's committed state at its applied sequence and
// durably commits a verified checkpoint under the engine directory. All part
// files are written and fsynced before the manifest is committed, so an
// interrupted build is never a usable checkpoint.
func (e *CheckpointEngine) Build(ctx context.Context, s *Store, log transitionlog.Log) (CheckpointManifest, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if s == nil {
		return CheckpointManifest{}, errors.New("fabric/store: checkpoint source is nil")
	}
	tx, err := s.r.BeginTx(ctx, nil)
	if err != nil {
		return CheckpointManifest{}, err
	}
	pr, err := ckReadProjection(ctx, tx)
	if err != nil {
		tx.Rollback()
		return CheckpointManifest{}, err
	}
	if !pr.present {
		tx.Rollback()
		return CheckpointManifest{}, ErrNotJournalProjection
	}
	if pr.seq == 0 {
		tx.Rollback()
		return CheckpointManifest{}, errors.New("fabric/store: no committed work to checkpoint")
	}
	info, err := ckTableInfo(ctx, tx)
	if err != nil {
		tx.Rollback()
		return CheckpointManifest{}, err
	}
	var changes []journalChange
	for _, name := range journalTables {
		rows, err := ckReadTableRows(ctx, tx, info[name])
		if err != nil {
			tx.Rollback()
			return CheckpointManifest{}, err
		}
		changes = append(changes, rows...)
	}
	schema, err := ckSchemaFingerprint(ctx, tx)
	if err != nil {
		tx.Rollback()
		return CheckpointManifest{}, err
	}
	if err := tx.Rollback(); err != nil {
		return CheckpointManifest{}, err
	}
	if schema != pr.schema {
		return CheckpointManifest{}, fmt.Errorf("%w: projection schema hash changed since its last apply", ErrCheckpointConflict)
	}
	if err := ckJournalOrigin(ctx, log, pr.origin); err != nil {
		return CheckpointManifest{}, err
	}
	head, err := log.Head(ctx)
	if err != nil {
		return CheckpointManifest{}, err
	}
	if pr.seq > head.Sequence {
		return CheckpointManifest{}, fmt.Errorf("%w: applied %d beyond journal head %d", ErrCheckpointAhead, pr.seq, head.Sequence)
	}
	applied, err := log.Read(ctx, pr.seq, 1)
	if err != nil {
		return CheckpointManifest{}, err
	}
	if len(applied) != 1 || applied[0].Receipt.Digest != pr.appliedHash {
		return CheckpointManifest{}, fmt.Errorf("%w: applied record %d does not match authoritative journal", ErrCheckpointConflict, pr.seq)
	}
	if e.opts.VerifyArtifacts != nil {
		if err := verifyCheckpointRefs(ctx, info, changes, e.opts.VerifyArtifacts); err != nil {
			return CheckpointManifest{}, fmt.Errorf("fabric/store: checkpoint references missing artifacts: %w", err)
		}
	}
	token, err := randomToken()
	if err != nil {
		return CheckpointManifest{}, err
	}
	dir := filepath.Join(e.dir, checkpointDirPrefix+token)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return CheckpointManifest{}, err
	}
	parts, contentHash, err := e.writeParts(dir, changes)
	if err != nil {
		_ = os.RemoveAll(dir)
		return CheckpointManifest{}, err
	}
	m := CheckpointManifest{
		Format:      CheckpointFormatVersion,
		JournalID:   pr.origin,
		SchemaHash:  schema,
		Term:        applied[0].Receipt.Term,
		AppliedSeq:  pr.seq,
		AppliedHash: pr.appliedHash,
		ContentHash: contentHash,
		Parts:       parts,
		CreatedMS:   time.Now().UnixMilli(),
	}
	if err := commitManifest(dir, m); err != nil {
		_ = os.RemoveAll(dir)
		return CheckpointManifest{}, err
	}
	return m, nil
}

// verifyCheckpointRefs extracts every artifact reference from a row image and
// asks verifier to confirm the referenced bytes still exist. Mirror of
// verifyChangeArtifacts for checkpoint rows, which are never replayed and so
// never re-verified by the journal path.
func verifyCheckpointRefs(ctx context.Context, info map[string]journalTable, changes []journalChange, verifier func(context.Context, []string) error) error {
	j := &journalState{tables: info, cfg: JournalConfig{VerifyArtifacts: verifier}}
	return verifyChangeArtifacts(ctx, j, changes)
}

func (e *CheckpointEngine) writeParts(dir string, changes []journalChange) ([]CheckpointPart, string, error) {
	encoded := make([][]byte, 0, len(changes))
	for _, c := range changes {
		b, err := json.Marshal(c)
		if err != nil {
			return nil, "", err
		}
		encoded = append(encoded, b)
	}
	hash := sha256.New()
	var parts []CheckpointPart
	writeRange := func(from, to int) error {
		var buf bytes.Buffer
		buf.WriteByte('[')
		for i := from; i < to; i++ {
			if i > from {
				buf.WriteByte(',')
			}
			buf.Write(encoded[i])
		}
		buf.WriteByte(']')
		data := buf.Bytes()
		sum := sha256.Sum256(data)
		p := CheckpointPart{
			Name:   fmt.Sprintf("part-%06d.json", len(parts)+1),
			SHA256: hex.EncodeToString(sum[:]),
			Bytes:  int64(len(data)),
		}
		if _, err := hash.Write(data); err != nil {
			return err
		}
		if err := writeFileSync(filepath.Join(dir, p.Name), data); err != nil {
			return err
		}
		parts = append(parts, p)
		return nil
	}
	start, size := 0, 2 // running part begins as "[]"
	for i, b := range encoded {
		add := len(b)
		if i > start {
			add++
		}
		if start < i && size+add > e.opts.MaxPartBytes {
			if err := writeRange(start, i); err != nil {
				return nil, "", err
			}
			start, size = i, 2+len(b)
			continue
		}
		size += add
	}
	if err := writeRange(start, len(encoded)); err != nil {
		return nil, "", err
	}
	return parts, hex.EncodeToString(hash.Sum(nil)), nil
}

func commitManifest(dir string, m CheckpointManifest) error {
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return atomicWrite(filepath.Join(dir, checkpointManifest), data)
}

// engineInventory classifies every checkpoint-* directory under the root so
// callers can tell a genuinely empty root from one whose checkpoints exist but
// are unreadable or corrupt:
//
//   - committed: manifest.json parses; the candidate Recover may use;
//   - unreadable: manifest.json exists but does not parse (bit rot of a
//     committed manifest — never a never-committed write, because manifests
//     are installed by atomic rename);
//   - interrupted: no manifest.json (a build/compaction that crashed before
//     commit — never a checkpoint).
type engineInventory struct {
	committed   []ckCommitted
	unreadable  []string
	interrupted []string
}

// inventory scans the checkpoint root. Callers must hold e.mu.
func (e *CheckpointEngine) inventory() (engineInventory, error) {
	entries, err := os.ReadDir(e.dir)
	if err != nil {
		return engineInventory{}, err
	}
	var inv engineInventory
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), checkpointDirPrefix) {
			continue
		}
		dir := filepath.Join(e.dir, entry.Name())
		data, err := os.ReadFile(filepath.Join(dir, checkpointManifest))
		if errors.Is(err, fs.ErrNotExist) {
			inv.interrupted = append(inv.interrupted, dir)
			continue
		}
		if err != nil {
			return engineInventory{}, err
		}
		var m CheckpointManifest
		if err := json.Unmarshal(data, &m); err != nil {
			inv.unreadable = append(inv.unreadable, dir)
			continue
		}
		inv.committed = append(inv.committed, ckCommitted{dir: dir, m: m})
	}
	sort.SliceStable(inv.committed, func(i, j int) bool {
		if inv.committed[i].m.AppliedSeq != inv.committed[j].m.AppliedSeq {
			return inv.committed[i].m.AppliedSeq > inv.committed[j].m.AppliedSeq
		}
		return inv.committed[i].m.CreatedMS > inv.committed[j].m.CreatedMS
	})
	return inv, nil
}

// committed returns the parseable committed checkpoints, newest first. It
// takes the engine lock so a concurrent List cannot observe a directory mid-
// Build or mid-Trim; Recover and Trim use inventory() under the lock they
// already hold, so that unreadable (bit-rotted) manifests are never confused
// with an empty root.
func (e *CheckpointEngine) committed() ([]ckCommitted, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	inv, err := e.inventory()
	if err != nil {
		return nil, err
	}
	return inv.committed, nil
}

type ckCommitted struct {
	dir string
	m   CheckpointManifest
}

// List returns every committed checkpoint manifest, newest first. Use it for
// operations and evidence; Recover performs the authoritative verification.
func (e *CheckpointEngine) List() ([]CheckpointManifest, error) {
	list, err := e.committed()
	if err != nil {
		return nil, err
	}
	out := make([]CheckpointManifest, 0, len(list))
	for _, c := range list {
		out = append(out, c.m)
	}
	return out, nil
}

// verifyDir checks one manifest's part files against the manifest: presence,
// sizes and digests, then the content hash over the ordered parts. It does not
// consult the journal.
func verifyDir(dir string, parts []CheckpointPart, contentHash string, format int) error {
	if format != CheckpointFormatVersion {
		return fmt.Errorf("%w: unsupported format %d", ErrCheckpointInvalid, format)
	}
	h := sha256.New()
	if len(parts) == 0 {
		if contentHash != "" {
			return fmt.Errorf("%w: empty part set but non-empty content hash", ErrCheckpointCorrupt)
		}
		return nil
	}
	seen := make(map[string]bool, len(parts))
	for _, p := range parts {
		if p.Name == "" || seen[p.Name] {
			return fmt.Errorf("%w: duplicate or empty part name %q", ErrCheckpointInvalid, p.Name)
		}
		if strings.Contains(p.Name, "/") || strings.Contains(p.Name, "\\") || strings.HasPrefix(p.Name, ".") {
			return fmt.Errorf("%w: unsafe part name %q", ErrCheckpointInvalid, p.Name)
		}
		seen[p.Name] = true
	}
	for _, p := range parts {
		data, err := os.ReadFile(filepath.Join(dir, p.Name))
		if err != nil {
			return fmt.Errorf("%w: %w", ErrCheckpointCorrupt, err)
		}
		if int64(len(data)) != p.Bytes {
			return fmt.Errorf("%w: part %s size %d != declared %d", ErrCheckpointCorrupt, p.Name, len(data), p.Bytes)
		}
		sum := sha256.Sum256(data)
		if got := hex.EncodeToString(sum[:]); got != p.SHA256 {
			return fmt.Errorf("%w: part %s digest mismatch", ErrCheckpointCorrupt, p.Name)
		}
		if _, err := h.Write(data); err != nil {
			return err
		}
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != contentHash {
		return fmt.Errorf("%w: content hash mismatch", ErrCheckpointCorrupt)
	}
	return nil
}

// verifyJournal ties a manifest to the authoritative journal: journal identity
// (first record digest), head coverage, and the applied receipt digest + term.
func (e *CheckpointEngine) verifyJournal(ctx context.Context, m CheckpointManifest, log transitionlog.Log) error {
	if err := ckJournalOrigin(ctx, log, m.JournalID); err != nil {
		return err
	}
	head, err := log.Head(ctx)
	if err != nil {
		return err
	}
	if m.AppliedSeq > head.Sequence {
		return fmt.Errorf("%w: checkpoint at %d beyond journal head %d", ErrCheckpointAhead, m.AppliedSeq, head.Sequence)
	}
	applied, err := log.Read(ctx, m.AppliedSeq, 1)
	if err != nil {
		return err
	}
	if len(applied) != 1 {
		return fmt.Errorf("%w: journal has no record at checkpoint sequence %d", ErrCheckpointConflict, m.AppliedSeq)
	}
	if applied[0].Receipt.Digest != m.AppliedHash || applied[0].Receipt.Term != m.Term {
		return fmt.Errorf("%w: applied receipt at %d does not match checkpoint", ErrCheckpointConflict, m.AppliedSeq)
	}
	return nil
}

// verifyCheckpointArtifacts re-verifies every artifact reference inside a
// retained checkpoint against the engine's verifier. Called only when the
// engine was constructed with one.
func (e *CheckpointEngine) verifyCheckpointArtifacts(ctx context.Context, dir string, m CheckpointManifest) error {
	if e.opts.VerifyArtifacts == nil {
		return nil
	}
	// Row decoding is positional against the projection's columns. Replay and
	// restore only ever see the canonical schema today (genesis import enforces
	// it), so decode against a canonical image; refuse loudly if the checkpoint
	// schema ever diverges from canonical.
	canonical, err := canonicalJournalSchema()
	if err != nil {
		return err
	}
	if m.SchemaHash != canonical {
		return fmt.Errorf("%w: checkpoint schema %s is not canonical; artifact re-verification unsupported", ErrCheckpointConflict, shortHash(m.SchemaHash))
	}
	info, err := canonicalTableInfo()
	if err != nil {
		return err
	}
	changes, err := readParts(dir, m)
	if err != nil {
		return err
	}
	return verifyCheckpointRefs(ctx, info, changes, e.opts.VerifyArtifacts)
}

// Recover chooses the newest retained checkpoint that verifies against both
// its own parts and the authoritative journal, materializes it onto a fresh
// projection at targetPath, and returns the manifest used. A corrupt newest
// checkpoint falls back to the next valid retained checkpoint; when none
// verifies, Recover fails closed and returns an error — never ErrNoCheckpoint
// unless the root is genuinely empty or never built. A root that holds
// committed checkpoints whose manifests no longer parse (bit rot) is reported
// as corrupt, so callers cannot mistake "all retained checkpoints are broken"
// for "no checkpoints exist" and silently fall back to a full replay. targetPath
// must not already exist: an untracked existing database is never overwritten.
//
// Recover leaves the projection closed. Callers continue with OpenJournal on
// targetPath, which replays the journal suffix after the checkpoint's applied
// sequence — the "verified checkpoint plus journal suffix" recovery path.
func (e *CheckpointEngine) Recover(ctx context.Context, log transitionlog.Log, targetPath string) (CheckpointManifest, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.recoverLocked(ctx, log, targetPath)
}

// recoverLocked implements Recover; callers must hold e.mu.
func (e *CheckpointEngine) recoverLocked(ctx context.Context, log transitionlog.Log, targetPath string) (CheckpointManifest, error) {
	if err := ensureFreshTarget(targetPath); err != nil {
		return CheckpointManifest{}, err
	}
	inv, err := e.inventory()
	if err != nil {
		return CheckpointManifest{}, err
	}
	if len(inv.committed) == 0 && len(inv.unreadable) == 0 {
		// Genuinely empty (or only interrupted, never-committed uploads): the
		// caller may fall through to a full genesis replay.
		return CheckpointManifest{}, ErrNoCheckpoint
	}
	var lastErr error
	if n := len(inv.unreadable); n > 0 {
		lastErr = fmt.Errorf("%w: %d retained checkpoint manifest(s) are unreadable (bit rot); an all-corrupt set is not an empty root", ErrCheckpointCorrupt, n)
	} else {
		lastErr = fmt.Errorf("%w: retained checkpoints exist but none verified usable", ErrCheckpointCorrupt)
	}
	for _, c := range inv.committed {
		if err := verifyDir(c.dir, c.m.Parts, c.m.ContentHash, c.m.Format); err != nil {
			lastErr = fmt.Errorf("%w: checkpoint at sequence %d: %v", ErrCheckpointCorrupt, c.m.AppliedSeq, err)
			continue
		}
		if err := e.verifyJournal(ctx, c.m, log); err != nil {
			lastErr = err
			continue
		}
		if err := e.verifyCheckpointArtifacts(ctx, c.dir, c.m); err != nil {
			// A referenced artifact is missing; older checkpoints replay the
			// same rows and cannot help. Fail closed.
			return CheckpointManifest{}, err
		}
		if err := e.materializeFromDir(ctx, c.dir, c.m, targetPath, true); err != nil {
			return CheckpointManifest{}, err
		}
		return c.m, nil
	}
	return CheckpointManifest{}, lastErr
}

// RecoverToStore is the complete "verified checkpoint plus journal suffix"
// recovery: pick and verify the newest usable retained checkpoint, materialize
// it onto the fresh projection at targetPath, then open it with OpenJournal so
// the existing authoritative path replays the suffix through the journal head.
// The returned Store is ready for service. ErrNoCheckpoint means no retained
// checkpoint verified; the caller should fall back to a full genesis replay.
func (e *CheckpointEngine) RecoverToStore(ctx context.Context, targetPath string, cfg JournalConfig) (*Store, error) {
	m, err := e.Recover(ctx, cfg.Log, targetPath)
	if err != nil {
		return nil, err
	}
	st, err := OpenJournal(ctx, targetPath, cfg)
	if err != nil {
		return nil, fmt.Errorf("fabric/store: checkpoint at sequence %d replayed: %w", m.AppliedSeq, err)
	}
	return st, nil
}

// Trim removes unusable or old checkpoint directories, keeping at most `keep`
// Recover-usable generations (newest first). "Usable" is the same content +
// journal-validity predicate Recover selects on, so Trim can never delete the
// checkpoint the journal would actually fall back to while retaining a newer,
// content-valid but journal-conflicting checkpoint for a different journal
// generation. `log` is required: retention without journal context would
// silently reintroduce the FNDW2-03 hazard (deleting the journal-valid
// fallback). Trim never deletes the sole usable checkpoint, and when no usable
// checkpoint exists it refuses to delete anything if committed (parseable or
// unreadable) checkpoints remain — a bit-rotted manifest is kept for
// inspection instead of being GC'd as an interrupted upload. Interrupted
// (never-committed) upload directories are swept only when a usable checkpoint
// remains, except that a root holding only interrupted uploads (never built a
// checkpoint) is cleaned as pure garbage.
func (e *CheckpointEngine) Trim(ctx context.Context, log transitionlog.Log, keep int) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if log == nil {
		return 0, errors.New("fabric/store: Trim requires the authoritative journal for journal-aware retention")
	}
	if keep <= 0 {
		keep = 1
	}
	inv, err := e.inventory()
	if err != nil {
		return 0, err
	}
	type candidate struct {
		dir    string
		m      CheckpointManifest
		usable bool
		kind   string // "usable", "committed", "unreadable", "interrupted"
	}
	var cands []candidate
	var usable []candidate
	contentAndJournalValid := func(c ckCommitted) bool {
		if err := verifyDir(c.dir, c.m.Parts, c.m.ContentHash, c.m.Format); err != nil {
			return false
		}
		return e.verifyJournal(ctx, c.m, log) == nil
	}
	for _, c := range inv.committed {
		ok := contentAndJournalValid(c)
		kind := "usable"
		if !ok {
			kind = "committed"
		}
		cc := candidate{dir: c.dir, m: c.m, usable: ok, kind: kind}
		cands = append(cands, cc)
		if ok {
			usable = append(usable, cc)
		}
	}
	for _, dir := range inv.unreadable {
		cands = append(cands, candidate{dir: dir, kind: "unreadable"})
	}
	for _, dir := range inv.interrupted {
		cands = append(cands, candidate{dir: dir, kind: "interrupted"})
	}
	// Sort committed by AppliedSeq descending; unreadable/interrupted carry no
	// manifest and sort last by zero AppliedSeq.
	sort.SliceStable(cands, func(i, j int) bool {
		if cands[i].m.AppliedSeq != cands[j].m.AppliedSeq {
			return cands[i].m.AppliedSeq > cands[j].m.AppliedSeq
		}
		return cands[i].m.CreatedMS > cands[j].m.CreatedMS
	})
	if len(usable) == 0 {
		if len(inv.committed)+len(inv.unreadable) > 0 {
			// Retained evidence exists but nothing is Recover-usable: fail
			// closed and keep everything (including unreadable manifests) for
			// inspection rather than GC-ing the last evidence.
			return 0, fmt.Errorf("%w: no Recover-usable checkpoint to retain; nothing trimmed (kept for inspection)", ErrCheckpointCorrupt)
		}
		// Root holds only interrupted, never-committed uploads: pure garbage.
		removed := 0
		for _, c := range cands {
			if err := os.RemoveAll(c.dir); err != nil {
				return removed, err
			}
			removed++
		}
		return removed, nil
	}
	keepUsable := usable
	if len(keepUsable) > keep {
		keepUsable = keepUsable[:keep]
	}
	keepSet := make(map[string]bool, len(keepUsable))
	for _, c := range keepUsable {
		keepSet[c.dir] = true
	}
	removed := 0
	for _, c := range cands {
		if keepSet[c.dir] {
			continue
		}
		if err := os.RemoveAll(c.dir); err != nil {
			return removed, err
		}
		removed++
	}
	return removed, nil
}

// materializeFromDir restores the parts of one verified manifest into a fresh
// canonical projection at targetPath. With createProjection=true (checkpoint
// recovery) the fabric_projection singleton is installed at the checkpoint's
// applied sequence, so OpenJournal can validate and replay the suffix. With
// createProjection=false (staged genesis import) the image is a plain ledger
// ready for explicit genesis import on an empty journal.
func (e *CheckpointEngine) materializeFromDir(ctx context.Context, dir string, m CheckpointManifest, targetPath string, createProjection bool) error {
	if err := ensureFreshTarget(targetPath); err != nil {
		return err
	}
	token, err := randomToken()
	if err != nil {
		return err
	}
	// The temp path is unique per operation (random token, not derived only
	// from the content hash), so two concurrent materializations in the same
	// directory can never clobber each other's in-progress files.
	tmp := filepath.Join(filepath.Dir(targetPath), "."+filepath.Base(targetPath)+".materialize-"+token)
	s, err := openStore(tmp, false)
	if err != nil {
		_ = os.RemoveAll(tmp)
		return err
	}
	ok := false
	defer func() {
		if !ok {
			// Close removes the WAL sidecars, then drop the temp database.
			_ = s.Close()
			_ = os.RemoveAll(tmp)
		}
	}()
	info, err := ckTableInfo(ctx, s.w)
	if err != nil {
		return err
	}
	schema, err := ckSchemaFingerprint(ctx, s.w)
	if err != nil {
		return err
	}
	if schema != m.SchemaHash {
		return fmt.Errorf("%w: checkpoint schema %s does not match a fresh projection (%s)", ErrCheckpointConflict, shortHash(m.SchemaHash), shortHash(schema))
	}
	j := &journalState{tables: info}
	changes, err := readParts(dir, m)
	if err != nil {
		return err
	}
	// The temp store has no journal attached (it was opened fresh), so the raw
	// writer transaction is the same one replayJournal uses.
	tx, err := s.w.Begin()
	if err != nil {
		return err
	}
	for i := len(journalTables) - 1; i >= 0; i-- {
		if _, err := tx.Exec("DELETE FROM " + quoteIdentifier(journalTables[i])); err != nil {
			tx.Rollback()
			return err
		}
	}
	for _, c := range changes {
		if c.Delete {
			tx.Rollback()
			return fmt.Errorf("%w: checkpoint part contains a delete transition", ErrCheckpointInvalid)
		}
		if err := applyChange(tx, j, c); err != nil {
			tx.Rollback()
			return err
		}
	}
	if createProjection {
		if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS fabric_projection (singleton INTEGER PRIMARY KEY CHECK(singleton=1), applied_seq INTEGER NOT NULL, schema_hash TEXT NOT NULL, origin_hash TEXT NOT NULL, applied_hash TEXT NOT NULL)`); err != nil {
			tx.Rollback()
			return err
		}
		if _, err := tx.Exec(`INSERT INTO fabric_projection VALUES(1,?,?,?,?)`, m.AppliedSeq, m.SchemaHash, m.JournalID, m.AppliedHash); err != nil {
			tx.Rollback()
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	// Closing the last connection checkpoints and removes the WAL sidecars, so
	// only the main database file remains to install into place.
	if err := s.Close(); err != nil {
		return err
	}
	// Install without ever replacing: if another recovery created the target
	// between the preflight stat and this rename, the recovery fails closed
	// instead of silently overwriting acknowledged state.
	if err := noReplaceRename(tmp, targetPath); err != nil {
		return err
	}
	ok = true
	return syncDir(filepath.Dir(targetPath))
}

func readParts(dir string, m CheckpointManifest) ([]journalChange, error) {
	var all []journalChange
	for _, p := range m.Parts {
		data, err := os.ReadFile(filepath.Join(dir, p.Name))
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrCheckpointCorrupt, err)
		}
		var chunk []journalChange
		if err := json.Unmarshal(data, &chunk); err != nil {
			return nil, fmt.Errorf("%w: part %s: %v", ErrCheckpointCorrupt, p.Name, err)
		}
		all = append(all, chunk...)
	}
	return all, nil
}

// StateDigest hashes the complete row image of every journal table (values
// typed exactly as the journal encodes them, rows ordered by primary key), so
// two projections with equal logical state — however they were produced — have
// equal digests. Recovery tests compare digests, not just task counts.
func (s *Store) StateDigest(ctx context.Context) (string, error) {
	changes, err := ckSnapshot(ctx, s)
	if err != nil {
		return "", err
	}
	encoded, err := json.Marshal(changes)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

// StageImport snapshots a local (or journal) ledger into a staged genesis
// import: bounded part files plus a pending manifest under
// <dir>/imports/<stage>/. Staging writes nothing into any database and never
// touches the journal: a partial upload is not a committed import. Complete
// the upload with FinalizeImport, which verifies every part before
// materializing a ledger image.
func (e *CheckpointEngine) StageImport(ctx context.Context, s *Store) (string, ImportManifest, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if s == nil {
		return "", ImportManifest{}, errors.New("fabric/store: import source is nil")
	}
	tx, err := s.r.BeginTx(ctx, nil)
	if err != nil {
		return "", ImportManifest{}, err
	}
	info, err := ckTableInfo(ctx, tx)
	if err != nil {
		tx.Rollback()
		return "", ImportManifest{}, err
	}
	schema, err := ckSchemaFingerprint(ctx, tx)
	if err != nil {
		tx.Rollback()
		return "", ImportManifest{}, err
	}
	var changes []journalChange
	counts := make(map[string]int64, len(journalTables))
	for _, name := range journalTables {
		rows, err := ckReadTableRows(ctx, tx, info[name])
		if err != nil {
			tx.Rollback()
			return "", ImportManifest{}, err
		}
		counts[name] = int64(len(rows))
		changes = append(changes, rows...)
	}
	if err := tx.Rollback(); err != nil {
		return "", ImportManifest{}, err
	}
	token, err := randomToken()
	if err != nil {
		return "", ImportManifest{}, err
	}
	dir := filepath.Join(e.dir, importsDirName, token)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", ImportManifest{}, err
	}
	parts, contentHash, err := e.writeParts(dir, changes)
	if err != nil {
		_ = os.RemoveAll(dir)
		return "", ImportManifest{}, err
	}
	m := ImportManifest{
		Format:      CheckpointFormatVersion,
		SchemaHash:  schema,
		ContentHash: contentHash,
		Parts:       parts,
		RowCounts:   counts,
		StagedMS:    time.Now().UnixMilli(),
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		_ = os.RemoveAll(dir)
		return "", ImportManifest{}, err
	}
	if err := atomicWrite(filepath.Join(dir, importPendingName), data); err != nil {
		_ = os.RemoveAll(dir)
		return "", ImportManifest{}, err
	}
	return token, m, nil
}

// FinalizeImport verifies every part of one staged import and materializes the
// verified ledger image at targetPath. targetPath must not exist. A missing
// part or a digest mismatch means the import never commits.
func (e *CheckpointEngine) FinalizeImport(ctx context.Context, stageID, targetPath string) (ImportManifest, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if stageID == "" || strings.ContainsAny(stageID, "/\\") || strings.Contains(stageID, "..") {
		return ImportManifest{}, errors.New("fabric/store: invalid import stage id")
	}
	if err := ensureFreshTarget(targetPath); err != nil {
		return ImportManifest{}, err
	}
	dir := filepath.Join(e.dir, importsDirName, stageID)
	data, err := os.ReadFile(filepath.Join(dir, importPendingName))
	if errors.Is(err, fs.ErrNotExist) {
		return ImportManifest{}, fmt.Errorf("%w: stage %s has no pending manifest", ErrImportIncomplete, stageID)
	}
	if err != nil {
		return ImportManifest{}, err
	}
	var m ImportManifest
	if err := json.Unmarshal(data, &m); err != nil {
		return ImportManifest{}, fmt.Errorf("%w: stage %s: %v", ErrImportIncomplete, stageID, err)
	}
	if err := verifyDir(dir, m.Parts, m.ContentHash, m.Format); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return ImportManifest{}, fmt.Errorf("%w: %v", ErrImportIncomplete, err)
		}
		return ImportManifest{}, err
	}
	cm := CheckpointManifest{Format: m.Format, SchemaHash: m.SchemaHash, ContentHash: m.ContentHash, Parts: m.Parts}
	if err := e.materializeFromDir(ctx, dir, cm, targetPath, false); err != nil {
		return ImportManifest{}, err
	}
	return m, nil
}

// canonicalTableInfo returns the journal table shapes of a fresh canonical
// projection. Used to decode checkpoint parts for artifact re-verification.
func canonicalTableInfo() (map[string]journalTable, error) {
	db, err := sql.Open("sqlite", dsn(":memory:", false))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	defer db.Close()
	if err := migrate(db); err != nil {
		return nil, err
	}
	return ckTableInfo(context.Background(), db)
}

func randomToken() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func shortHash(s string) string {
	if len(s) <= 12 {
		return s
	}
	return s[:12]
}

func ensureFreshTarget(path string) error {
	if _, err := os.Stat(path); err == nil {
		return fmt.Errorf("%w: %s", ErrCheckpointTargetExists, path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// noReplaceRename atomically installs src as dst and never overwrites an
// existing dst. os.Rename silently replaces, which would turn the "existing
// target is never overwritten" guarantee into a check-then-act race; a hard
// link makes the existence check and the install one atomic operation
// (EEXIST), and both paths live in the same directory so the link cannot cross
// filesystems.
func noReplaceRename(src, dst string) error {
	if err := os.Link(src, dst); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("%w: %s", ErrCheckpointTargetExists, dst)
		}
		return fmt.Errorf("fabric/store: installing recovery target %s: %w", dst, err)
	}
	if err := os.Remove(src); err != nil {
		return fmt.Errorf("fabric/store: removing materialize temp %s: %w", src, err)
	}
	return nil
}

func writeFileSync(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// atomicWrite writes data to path via a same-directory temp file, an fsync and
// a rename, then fsyncs the directory. A reader either sees the old file or
// the complete new one — never a torn manifest.
func atomicWrite(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := writeFileSync(tmp, data); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return syncDir(filepath.Dir(path))
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Sync(); err != nil {
		// Some filesystems refuse fsync on directories; the rename already
		// happened, so report the durable-rename uncertainty rather than
		// pretending success.
		return fmt.Errorf("fabric/store: fsync checkpoint directory: %w", err)
	}
	return nil
}
