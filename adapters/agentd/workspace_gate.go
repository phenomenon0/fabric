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
// ponytail (v0): the mirror walks and content-addresses the whole workspace
// after every successful tool call and appends a row only when something
// changed; deletes are not represented (a file removed by a tool stays in the
// manifest until a future version adds tombstones); `.agentscope` (agentd's
// own backup dir) and `.git` are skipped; the manifest value is carried
// inline in the row rather than as a separate CAS object, which is fine while
// manifests stay small and keeps replay independent of object-store state.
package agentd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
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
	log    *slog.Logger

	mu    sync.Mutex
	files map[string]manifestFile // last durable state (journal-seeded)
	seq   uint64                  // ledger seq the seeded state was written at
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
	m := &workspaceSync{f: f, taskID: taskID, root: root, log: log}
	row, found, err := latestManifestRow(ctx, taskID)
	if err != nil {
		return nil, fmt.Errorf("workspace sync: read manifest: %w", err)
	}
	if found {
		m.files = row.Manifest.Files
		m.seq = row.Manifest.Seq
	}
	return m, nil
}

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
			if m.files[rel] != f {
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
		if prev, ok := m.files[rel]; ok && prev == f {
			continue
		}
		b, err := os.ReadFile(filepath.Join(m.root, rel))
		if err != nil {
			return fmt.Errorf("workspace sync: read %s: %w", rel, err)
		}
		if got := object.Address(b); got != f.Addr {
			return fmt.Errorf("workspace sync: %s changed between walk and put (%s != %s)", rel, got, f.Addr)
		}
		ref, err := fabric.Put(ctx, m.f, bytes.NewReader(b), "")
		if err != nil {
			return fmt.Errorf("workspace sync: put %s: %w", rel, err)
		}
		if ref.Hash != f.Addr {
			return fmt.Errorf("workspace sync: CAS returned %s for %s, want %s", ref.Hash, rel, f.Addr)
		}
	}

	// The manifest's seq is the ledger's last raw row seq at write time; the
	// row itself lands at seq+1. One round trip only when a row is being
	// written (file writes are rare next to model turns).
	seq, err := rawJournalLastSeq(ctx, m.taskID)
	if err != nil {
		return fmt.Errorf("workspace sync: read journal seq: %w", err)
	}
	man := workspaceManifest{Version: 1, RunID: m.taskID, Seq: seq, Files: walked}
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
	if err := fabric.JournalRunEvent(ctx, ManifestType, payload, digest); err != nil {
		return fmt.Errorf("workspace sync: journal manifest: %w", err)
	}
	m.files = walked
	m.seq = seq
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
	row, found, err := latestManifestRow(ctx, m.taskID)
	if err != nil {
		return fmt.Errorf("workspace materialize: %w", err)
	}
	if !found {
		return nil
	}
	if err := os.MkdirAll(m.root, 0o755); err != nil {
		return fmt.Errorf("workspace materialize: root: %w", err)
	}
	for rel, f := range row.Manifest.Files {
		dest, err := materializePath(m.root, rel)
		if err != nil {
			return fmt.Errorf("workspace materialize: %s: %w", rel, err)
		}
		rc, err := fabric.Get(ctx, m.f, fabric.ObjectRef{Hash: f.Addr})
		if err != nil {
			return fmt.Errorf("workspace materialize: fetch %s (%s): %w", rel, f.Addr, err)
		}
		// One byte past the manifest size, so "exactly Size" reads clean and
		// a lying manifest (or a served blob larger than the entry claims) is
		// caught here rather than trusted downstream.
		b, rerr := io.ReadAll(io.LimitReader(rc, int64(f.Size)+1))
		cerr := rc.Close()
		if rerr != nil {
			return fmt.Errorf("workspace materialize: read %s: %w", rel, rerr)
		}
		if cerr != nil {
			return fmt.Errorf("workspace materialize: close %s: %w", rel, cerr)
		}
		if uint64(len(b)) != f.Size {
			return fmt.Errorf("workspace materialize: %s is %d bytes, manifest says %d", rel, len(b), f.Size)
		}
		// Fingerprint verify: the bytes must BE what the manifest's address
		// names (fabric.Get already verified content-vs-address on read; this
		// is the manifest-plane check the gate asserts).
		if got := object.Address(b); got != f.Addr {
			return fmt.Errorf("workspace materialize: %s hashes to %s, manifest says %s (corrupt or wrong blob)",
				rel, got, f.Addr)
		}
		if err := writeFileAtomic(dest, b, f.Mode); err != nil {
			return fmt.Errorf("workspace materialize: write %s: %w", rel, err)
		}
		m.log.Info("workspace materialized", "task", m.taskID, "file", rel, "addr", f.Addr, "size", f.Size)
	}
	// The materialized state is now the durable state this attempt started
	// from; mirrors diff against it from here on.
	m.mu.Lock()
	m.files = row.Manifest.Files
	m.seq = row.Manifest.Seq
	m.mu.Unlock()
	return nil
}

// walk returns the workspace's regular files keyed by slash-separated
// root-relative path, with their content addresses, permission bits and
// sizes. Directories, symlinks (never followed out of the root) and agentd's
// own state (.agentscope backups, .git) are skipped. The root itself must
// exist or the walk is empty.
func (m *workspaceSync) walk() (map[string]manifestFile, error) {
	out := map[string]manifestFile{}
	err := filepath.WalkDir(m.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == m.root {
			return nil
		}
		base := d.Name()
		if d.IsDir() {
			if base == ".agentscope" || base == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil // never hash through a symlink
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		rel, err := filepath.Rel(m.root, path)
		if err != nil {
			return err
		}
		if filepath.IsAbs(rel) || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return fmt.Errorf("walk escaped root: %s", rel)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		out[filepath.ToSlash(rel)] = manifestFile{
			Addr: object.Address(b),
			Mode: uint32(info.Mode().Perm()),
			Size: uint64(len(b)),
		}
		return nil
	})
	if errors.Is(err, os.ErrNotExist) {
		return out, nil
	}
	return out, err
}

// materializePath is the containment check for a manifest relpath (agentd
// SafePath semantics, mirrored here because agentd's jail lives in
// internal/core and is not importable from fabric): the cleaned joined path
// must stay under root, no NUL bytes, no symlink component anywhere in the
// existing tree (a manifest from a compromised peer must not write through a
// symlink the peer planted).
func materializePath(root, rel string) (string, error) {
	if rel == "" || filepath.IsAbs(rel) || strings.ContainsRune(rel, '\x00') {
		return "", fmt.Errorf("unsafe manifest path %q", rel)
	}
	clean := filepath.Clean(filepath.FromSlash(rel))
	if clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("manifest path escapes workspace: %q", rel)
	}
	dest := filepath.Join(root, clean)
	if !isUnder(dest, root) {
		return "", fmt.Errorf("manifest path escapes workspace: %q", rel)
	}
	// Symlink discipline: refuse if any existing component of dest is a
	// symlink. The jail allows symlinks that stay inside the root; the
	// materializer does not create symlinks at all, so refusing every one is
	// the conservative equivalent — a symlinked component would let a
	// manifest write land wherever the link points.
	cur := root
	for _, comp := range strings.Split(clean, string(filepath.Separator)) {
		cur = filepath.Join(cur, comp)
		fi, err := os.Lstat(cur)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				break // rest of the path does not exist yet; safe to create
			}
			return "", err
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("refusing to materialize through symlink %s", cur)
		}
	}
	return dest, nil
}

// isUnder reports whether path is root or inside it (agentd's isPathUnder
// rule: cleaned prefix with a separator boundary).
func isUnder(path, root string) bool {
	path = filepath.Clean(path)
	root = filepath.Clean(root)
	if path == root {
		return true
	}
	if !strings.HasSuffix(root, string(filepath.Separator)) {
		root += string(filepath.Separator)
	}
	return strings.HasPrefix(path, root)
}

// writeFileAtomic writes b to dest via a temp file + rename (the agentd
// WriteText discipline) and applies mode.
func writeFileAtomic(dest string, b []byte, mode uint32) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(dest), ".materialize-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Chmod(fs.FileMode(mode)); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), dest)
}

// rawJournalLastSeq reads the task journal's last raw row seq (any row type —
// fabric lifecycle, agentd events, MANIFEST alike) over the bus read lane.
func rawJournalLastSeq(ctx context.Context, taskID string) (uint64, error) {
	eventsJSON, _, _, err := fabric.ReadRunJournal(ctx, taskID, 0)
	if err != nil {
		return 0, err
	}
	if eventsJSON == "" {
		return 0, nil
	}
	var rows []journalRow
	if err := json.Unmarshal([]byte(eventsJSON), &rows); err != nil {
		return 0, fmt.Errorf("decode journal rows: %w", err)
	}
	var last uint64
	for _, r := range rows {
		if r.Seq > last {
			last = r.Seq
		}
	}
	return last, nil
}

// latestManifestRow reads the task journal and returns the run's latest
// MANIFEST row, digest-verified. found is false when the run has none.
func latestManifestRow(ctx context.Context, taskID string) (manifestRowPayload, bool, error) {
	eventsJSON, _, _, err := fabric.ReadRunJournal(ctx, taskID, 0)
	if err != nil {
		return manifestRowPayload{}, false, err
	}
	if eventsJSON == "" {
		return manifestRowPayload{}, false, nil
	}
	var rows []journalRow
	if err := json.Unmarshal([]byte(eventsJSON), &rows); err != nil {
		return manifestRowPayload{}, false, fmt.Errorf("decode journal rows: %w", err)
	}
	var last *journalRow
	for i := range rows {
		if rows[i].Type == ManifestType {
			last = &rows[i]
		}
	}
	if last == nil {
		return manifestRowPayload{}, false, nil
	}
	var p manifestRowPayload
	if err := json.Unmarshal([]byte(last.Payload), &p); err != nil {
		return manifestRowPayload{}, false, fmt.Errorf("decode %s row at seq %d: %w", ManifestType, last.Seq, err)
	}
	canon, err := store.CanonJSON(p.Manifest)
	if err != nil {
		return manifestRowPayload{}, false, fmt.Errorf("canon manifest: %w", err)
	}
	digest, err := identity.ValueHash([]byte(canon))
	if err != nil {
		return manifestRowPayload{}, false, fmt.Errorf("digest manifest: %w", err)
	}
	if digest != p.Digest {
		return manifestRowPayload{}, false, fmt.Errorf("manifest digest mismatch: row says %s, canonical manifest is %s", p.Digest, digest)
	}
	if p.Manifest.Version != 1 {
		return manifestRowPayload{}, false, fmt.Errorf("manifest version %d, want 1", p.Manifest.Version)
	}
	return p, true, nil
}
