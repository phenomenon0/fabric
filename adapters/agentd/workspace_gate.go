// Workspace object-set adapter (gap-close spec D.2): a run's workspace files
// become durable with the run. On every file write during a run the mirror
// puts the bytes into the fabric's content-addressed store (local CAS + bus
// object store) and journals a MANIFEST row; when an attempt resumes on
// another node, the materializer reads the run's latest MANIFEST row, fetches
// the blobs it names and writes them under the new node's workspace root
// before the loop acts — so a resumed run's workspace is the durable one, not
// whatever the dead node happened to leave behind.
//
// The division of labour follows the repo split (spec E.3): agentd stays free
// of fabric imports and only exposes the workspace-sync hook (core
// AgentLoopConfig.WorkspaceSync); this package owns the fabric handle — the
// object CAS, the bus and the fenced journal append. The manifest is fabric
// vocabulary: a MANIFEST row in the run task's task_events ledger, canonical
// JSON payload carrying the full manifest value plus its own digest
// (identity.ValueHash of the canonical manifest), dedupe key = that digest so
// a re-append of identical bytes no-ops instead of doubling the journal.
//
// Durability ordering: the hook fires inside agentd's loop after the tool
// executed but BEFORE its completed result is journaled, so "the tool
// completed durably" implies "its workspace effects are manifest-durable".
// Only the lease-holding attempt can append (fabric.JournalRunEvent under the
// attempt ctx) and only it can materialize (the resume handler runs under the
// survivor's lease) — no unfenced writer exists.
//
// The mirror walks and content-addresses the whole workspace after every
// successful tool call and appends a full file set when anything changes;
// therefore a later materialization can remove stale deleted files exactly.
// `.agentscope` (agentd's own backup dir) and `.git` are intentionally not
// part of the durable tool workspace.
package agentd

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/internal/identity"
	"github.com/phenomenon0/fabric/object"
	"github.com/phenomenon0/fabric/store"
)

// ManifestType is the task_events row type of a workspace manifest (D.2.4).
// It is fabric vocabulary, not agentd's: the run-event readers skip it (see
// ledger_read.go's fabricLifecycle) so it never disturbs replay or the run
// projection, and it is appended through the same fenced lane as everything
// else in the run's journal.
const ManifestType = "MANIFEST"

// manifestFile is one entry of a run's workspace manifest (D.2.1): the leaf
// bytes are content-addressed by the existing CAS identity (object.Address,
// sha256 cowrie multihash); mode and size ride along so a resume can stat
// what it materialized.
type manifestFile struct {
	Addr string `json:"addr"`
	Mode uint32 `json:"mode"`
	Size uint64 `json:"size"`
}

// workspaceManifest is the D.2.1 manifest value: one per run workspace, the
// complete durable file set as of the journal seq recorded. Canonical bytes
// via store.CanonJSON; its own digest (identity.ValueHash of those bytes) is
// the manifest/audit plane, distinct from the per-file leaf plane.
type workspaceManifest struct {
	Version int                     `json:"version"`
	RunID   string                  `json:"run_id"`
	Seq     uint64                  `json:"seq"` // ledger seq at write (raw last row seq)
	Files   map[string]manifestFile `json:"files"`
}

// manifestRowPayload is the canonical JSON of a MANIFEST journal row: the
// manifest value plus the digest of its canonical bytes, so a reader can
// verify the row is intact before trusting it (D.2.2's fingerprint verify).
type manifestRowPayload struct {
	Manifest workspaceManifest `json:"manifest"`
	Digest   string            `json:"digest"`
}

// workspaceSync is the write + materialize half of D.2, bound to one attempt.
// It is created at the top of an agent.run attempt (fresh or resume), seeded
// from the run's latest MANIFEST row, and handed to the agentd loop as its
// WorkspaceSync hook.
type workspaceSync struct {
	f      *fabric.Fabric
	taskID string
	root   string
	gate   *secureWorkspace
	log    *slog.Logger

	mu      sync.Mutex
	files   map[string]manifestFile // last durable state (journal-seeded)
	seq     uint64                  // ledger seq the seeded state was written at
	cursor  uint64                  // last raw journal row already scanned
	lastSeq func(context.Context, uint64) (uint64, error)
}

// newWorkspaceSync builds the sync for one attempt and seeds its state from
// the run's latest MANIFEST row, if any. root must be an absolute path. A
// fresh run (no row yet) seeds empty; a resumed run seeds exactly what the
// previous attempt made durable, so subsequent mirrors diff against it and a
// no-op walk appends nothing.
func newWorkspaceSync(ctx context.Context, f *fabric.Fabric, taskID, root string, log *slog.Logger) (*workspaceSync, error) {
	if log == nil {
		log = slog.Default()
	}
	isolated, err := taskWorkspaceRoot(root, taskID)
	if err != nil {
		return nil, fmt.Errorf("workspace sync: task workspace: %w", err)
	}
	gate, err := openSecureWorkspace(isolated)
	if err != nil {
		return nil, fmt.Errorf("workspace sync: open isolated workspace: %w", err)
	}
	m := &workspaceSync{f: f, taskID: taskID, root: isolated, gate: gate, log: log}
	m.lastSeq = func(ctx context.Context, afterSeq uint64) (uint64, error) {
		return rawJournalLastSeq(ctx, taskID, afterSeq)
	}
	row, rowSeq, found, err := latestManifestRow(ctx, taskID)
	if err != nil {
		_ = gate.close()
		return nil, fmt.Errorf("workspace sync: read manifest: %w", err)
	}
	if found {
		m.files = row.Manifest.Files
		m.seq = row.Manifest.Seq
	}
	m.cursor = rowSeq
	return m, nil
}

func (m *workspaceSync) close() error { return m.gate.close() }

// sync walks the workspace and journals a MANIFEST row when anything changed
// since the last durable state. It is the loop's WorkspaceSync hook: called
// after a tool executed, before the completed result is journaled, under the
// attempt's (fenced) ctx.
func (m *workspaceSync) sync(ctx context.Context) error {
	walked, err := m.walk()
	if err != nil {
		return fmt.Errorf("workspace sync: walk: %w", err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	changed := len(walked) != len(m.files)
	if !changed {
		for rel, f := range walked {
			if m.files[rel] != f.manifestFile {
				changed = true
				break
			}
		}
	}
	if !changed {
		return nil // nothing new on disk; no row
	}

	// The bytes that are new or changed go to the CAS (local + bus object
	// store) BEFORE the manifest row that names them, so the row is never
	// durable ahead of its leaves.
	for rel, f := range walked {
		if prev, ok := m.files[rel]; ok && prev == f.manifestFile {
			continue
		}
		r, err := m.gate.openRegular(rel, f.Size)
		if err != nil {
			return fmt.Errorf("workspace sync: open %s: %w", rel, err)
		}
		ref, putErr := fabric.Put(ctx, m.f, io.LimitReader(r, int64(f.Size)), "")
		closeErr := r.Close()
		if putErr != nil {
			return fmt.Errorf("workspace sync: put %s: %w", rel, putErr)
		}
		if closeErr != nil {
			return fmt.Errorf("workspace sync: close %s: %w", rel, closeErr)
		}
		if ref.Size != f.Size {
			return fmt.Errorf("workspace sync: %s changed size between walk and put (%d != %d)", rel, ref.Size, f.Size)
		}
		if ref.Hash != f.Addr {
			return fmt.Errorf("workspace sync: %s changed between walk and put (%s != %s)", rel, ref.Hash, f.Addr)
		}
	}

	// The manifest's seq is the ledger's last raw row seq at write time; the
	// row itself lands at seq+1. One round trip only when a row is being
	// written (file writes are rare next to model turns).
	seq, err := m.lastSeq(ctx, m.cursor)
	if err != nil {
		return fmt.Errorf("workspace sync: read journal seq: %w", err)
	}
	if seq < m.cursor {
		return fmt.Errorf("workspace sync: journal cursor regressed from %d to %d", m.cursor, seq)
	}
	files := make(map[string]manifestFile, len(walked))
	for rel, f := range walked {
		files[rel] = f.manifestFile
	}
	man := workspaceManifest{Version: 1, RunID: m.taskID, Seq: seq, Files: files}
	canon, err := store.CanonJSON(man)
	if err != nil {
		return fmt.Errorf("workspace sync: canon manifest: %w", err)
	}
	digest, err := identity.ValueHash([]byte(canon))
	if err != nil {
		return fmt.Errorf("workspace sync: digest manifest: %w", err)
	}
	payload, err := store.CanonJSON(manifestRowPayload{Manifest: man, Digest: digest})
	if err != nil {
		return fmt.Errorf("workspace sync: canon row: %w", err)
	}
	if len(payload) > maxJournalEventPayloadBytes {
		return fmt.Errorf("%w: manifest is %d bytes (max %d)", ErrJournalLimit, len(payload), maxJournalEventPayloadBytes)
	}
	if err := fabric.JournalRunEvent(ctx, ManifestType, payload, digest); err != nil {
		return fmt.Errorf("workspace sync: journal manifest: %w", err)
	}
	m.files = files
	m.seq = seq
	// task_events seq is gapless and the successful append above added exactly
	// one MANIFEST row. The next sync starts after it and scans only events
	// written since this durable state.
	m.cursor = seq + 1
	return nil
}

// materialize brings the run's durable workspace onto this node: read the
// latest MANIFEST row, verify its digest, fetch every blob (local CAS first,
// then the bus object store — fabric.Get verifies content against its address
// on read), and write the files under the workspace root with the same
// containment discipline the agentd jail applies to normal writes. It runs on
// the resume path before the loop acts, under the survivor's lease. A run
// with no MANIFEST row (never wrote a file, or nothing durable yet) leaves
// the workspace alone.
func (m *workspaceSync) materialize(ctx context.Context) error {
	row, rowSeq, found, err := latestManifestRow(ctx, m.taskID)
	if err != nil {
		return fmt.Errorf("workspace materialize: %w", err)
	}
	if !found {
		return nil
	}
	if err := validateManifest(row.Manifest, m.taskID); err != nil {
		return fmt.Errorf("workspace materialize: invalid manifest: %w", err)
	}
	for _, rel := range sortedManifestPaths(row.Manifest.Files) {
		f := row.Manifest.Files[rel]
		rc, err := fabric.Get(ctx, m.f, fabric.ObjectRef{Hash: f.Addr})
		if err != nil {
			return fmt.Errorf("workspace materialize: fetch %s (%s): %w", rel, f.Addr, err)
		}
		if err := m.gate.writeAtomicFrom(rel, rc, f.Size, f.Mode, f.Addr); err != nil {
			_ = rc.Close()
			return fmt.Errorf("workspace materialize: write %s: %w", rel, err)
		}
		if err := rc.Close(); err != nil {
			return fmt.Errorf("workspace materialize: close %s: %w", rel, err)
		}
		m.log.Info("workspace materialized", "task", m.taskID, "file", rel, "addr", f.Addr, "size", f.Size)
	}
	// A manifest is the exact durable file set. Reconciliation after all
	// writes makes deleted files stay deleted on a resumed attempt, while a
	// transient fetch failure leaves the pre-existing workspace intact.
	if err := m.gate.reconcile(row.Manifest.Files); err != nil {
		return fmt.Errorf("workspace materialize: reconcile stale files: %w", err)
	}
	// The materialized state is now the durable state this attempt started
	// from; mirrors diff against it from here on.
	m.mu.Lock()
	m.files = row.Manifest.Files
	m.seq = row.Manifest.Seq
	m.cursor = rowSeq
	m.mu.Unlock()
	return nil
}

// walk returns the workspace's regular files keyed by slash-separated
// root-relative path, with their content addresses, permission bits and
// sizes. Directories, symlinks (never followed out of the root) and agentd's
// own state (.agentscope backups, .git) are skipped. The root itself must
// exist or the walk is empty.
func (m *workspaceSync) walk() (map[string]workspaceFile, error) { return m.gate.walk() }

const (
	// Workspace bounds are checked for the complete tree before any object is
	// uploaded or fetched. They prevent a tool-controlled directory from
	// turning a sync or resume into unbounded descriptor, disk, or network use.
	maxWorkspaceFiles     = 1024
	maxWorkspaceEntries   = 4096
	maxWorkspaceDepth     = 64
	maxWorkspacePathBytes = 4096
	maxWorkspaceFileBytes = uint64(256 << 20)
	maxWorkspaceBytes     = uint64(1 << 30)
)

func validateManifest(man workspaceManifest, taskID string) error {
	if man.RunID != taskID {
		return fmt.Errorf("run id %q does not match task %q", man.RunID, taskID)
	}
	if len(man.Files) > maxWorkspaceFiles {
		return fmt.Errorf("%d files exceeds manifest limit %d", len(man.Files), maxWorkspaceFiles)
	}
	var total uint64
	for path, f := range man.Files {
		parts, err := secureParts(path)
		if err != nil {
			return err
		}
		if len(path) > maxWorkspacePathBytes || len(parts) > maxWorkspaceDepth {
			return fmt.Errorf("workspace path %q exceeds path budget", path)
		}
		if !object.Valid(f.Addr) {
			return fmt.Errorf("%s has invalid object address %q", path, f.Addr)
		}
		if f.Size > maxWorkspaceFileBytes {
			return fmt.Errorf("%s exceeds %d byte safety limit", path, maxWorkspaceFileBytes)
		}
		if f.Size > maxWorkspaceBytes-total {
			return fmt.Errorf("manifest exceeds %d aggregate bytes", maxWorkspaceBytes)
		}
		total += f.Size
		for parent := path; ; {
			idx := strings.LastIndex(parent, "/")
			if idx < 0 {
				break
			}
			parent = parent[:idx]
			if _, conflict := man.Files[parent]; conflict {
				return fmt.Errorf("%q is both a file and a parent of %q", parent, path)
			}
		}
	}
	return nil
}

// rawJournalLastSeq reads the task journal's last raw row seq (any row type —
// fabric lifecycle, agentd events, MANIFEST alike) over the bus read lane.
func rawJournalLastSeq(ctx context.Context, taskID string, afterSeq uint64) (uint64, error) {
	last := afterSeq
	_, _, cursor, err := scanJournalRows(ctx, taskID, afterSeq, 0, func(rows []journalRow) error {
		for _, r := range rows {
			last = r.Seq
		}
		return nil
	})
	if err == nil && cursor > last {
		last = cursor
	}
	return last, err
}

// latestManifestRow reads the task journal and returns the run's latest
// MANIFEST row, digest-verified. found is false when the run has none.
func latestManifestRow(ctx context.Context, taskID string) (manifestRowPayload, uint64, bool, error) {
	var last journalRow
	found := false
	_, _, cursor, err := scanJournalRows(ctx, taskID, 0, 0, func(rows []journalRow) error {
		for i := range rows {
			if rows[i].Type == ManifestType {
				last = rows[i]
				found = true
			}
		}
		return nil
	})
	if err != nil {
		return manifestRowPayload{}, 0, false, err
	}
	if !found {
		return manifestRowPayload{}, cursor, false, nil
	}
	var p manifestRowPayload
	if err := json.Unmarshal([]byte(last.Payload), &p); err != nil {
		return manifestRowPayload{}, 0, false, fmt.Errorf("decode %s row at seq %d: %w", ManifestType, last.Seq, err)
	}
	canon, err := store.CanonJSON(p.Manifest)
	if err != nil {
		return manifestRowPayload{}, 0, false, fmt.Errorf("canon manifest: %w", err)
	}
	digest, err := identity.ValueHash([]byte(canon))
	if err != nil {
		return manifestRowPayload{}, 0, false, fmt.Errorf("digest manifest: %w", err)
	}
	if digest != p.Digest {
		return manifestRowPayload{}, 0, false, fmt.Errorf("manifest digest mismatch: row says %s, canonical manifest is %s", p.Digest, digest)
	}
	if p.Manifest.Version != 1 {
		return manifestRowPayload{}, 0, false, fmt.Errorf("manifest version %d, want 1", p.Manifest.Version)
	}
	if err := validateManifest(p.Manifest, taskID); err != nil {
		return manifestRowPayload{}, 0, false, err
	}
	return p, cursor, true, nil
}
