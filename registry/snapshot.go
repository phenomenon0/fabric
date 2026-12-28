package registry

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

// snapshotName is the private on-disk state file. It is this package's own
// restart format, NOT the registry-route binding wire schema (OPEN, operator
// decision D9): nothing outside the package parses it, and it changes without
// ceremony when the package's mechanics change.
const snapshotName = "objects.json"

// maxSnapshotBytes refuses a snapshot that large, so a corrupted or
// attacker-controlled state directory cannot make Open allocate without
// bound (mirrors the guard enroll applies to its authority state).
const maxSnapshotBytes = 4 << 20 // 4 MiB

// snapshotObject is one row in the snapshot file.
type snapshotObject struct {
	Object            ObjectID     `json:"object"`
	Generation        string       `json:"generation"`
	Address           string       `json:"address,omitempty"`
	Caps              []Capability `json:"caps"`
	FirstObservedAtMS int64        `json:"firstObservedAtMs"`
	LastObservedAtMS  int64        `json:"lastObservedAtMs"`
}

type snapshotFile struct {
	Objects []snapshotObject `json:"objects"`
}

// loadSnapshot reads dir/objects.json if it exists; a missing file is an
// empty store.
func loadSnapshot(dir string) (map[ObjectID]*row, error) {
	path := filepath.Join(dir, snapshotName)
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return map[ObjectID]*row{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("fabric/registry: read snapshot: %w", err)
	}
	if len(b) > maxSnapshotBytes {
		return nil, fmt.Errorf("%w: %d bytes", ErrSnapshotTooLarge, len(b))
	}
	var f snapshotFile
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, fmt.Errorf("fabric/registry: decode snapshot: %w", err)
	}
	rows := map[ObjectID]*row{}
	for _, so := range f.Objects {
		if so.Object == "" || so.Generation == "" {
			return nil, fmt.Errorf("fabric/registry: snapshot holds an object with empty id or generation")
		}
		caps := make(map[string]Capability, len(so.Caps))
		for _, c := range so.Caps {
			if c.ID == "" || c.Type == "" {
				return nil, fmt.Errorf("fabric/registry: snapshot capability with empty id or type")
			}
			if _, dup := caps[c.ID]; dup {
				return nil, fmt.Errorf("fabric/registry: snapshot duplicates capability id %q on %s", c.ID, so.Object)
			}
			caps[c.ID] = c
		}
		if _, dup := rows[so.Object]; dup {
			return nil, fmt.Errorf("fabric/registry: snapshot duplicates object %s", so.Object)
		}
		rows[so.Object] = &row{
			generation:      so.Generation,
			address:         so.Address,
			caps:            caps,
			firstObservedAt: so.FirstObservedAtMS,
			lastObservedAt:  so.LastObservedAtMS,
		}
	}
	return rows, nil
}

// writeSnapshot persists rows to dir/objects.json atomically: it encodes the
// full proposed state (deterministically sorted), writes it to a fresh temp
// file in dir, fsyncs, and renames over the snapshot. A failed write leaves
// any previous snapshot intact.
func writeSnapshot(dir string, rows map[ObjectID]*row) error {
	path := filepath.Join(dir, snapshotName)
	b, err := encodeRows(rows)
	if err != nil {
		return err
	}
	if len(b) > maxSnapshotBytes {
		// FNDW6-03: refuse to persist a snapshot the package's own Open refuses
		// to load. Without this bound a live store could brick itself on
		// restart with ErrSnapshotTooLarge and no recovery path.
		return fmt.Errorf("%w: %d bytes exceed the %d-byte write bound", ErrSnapshotTooLarge, len(b), maxSnapshotBytes)
	}
	tmp, err := os.CreateTemp(dir, ".objects-*.json.tmp")
	if err != nil {
		return fmt.Errorf("fabric/registry: create snapshot temp: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // no-op after a successful rename
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return fmt.Errorf("fabric/registry: chmod snapshot temp: %w", err)
	}
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		return fmt.Errorf("fabric/registry: write snapshot temp: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("fabric/registry: sync snapshot temp: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("fabric/registry: close snapshot temp: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("fabric/registry: commit snapshot: %w", err)
	}
	// FNDW6-05: fsync the containing directory so the rename itself is durable
	// (same discipline as store's atomicWrite and halgw's send ledger).
	if err := syncDir(dir); err != nil {
		return fmt.Errorf("fabric/registry: sync snapshot dir: %w", err)
	}
	return nil
}

// syncDir is the directory-fsync seam: writeSnapshot calls this variable, and
// tests override it to prove the writer fails closed when the directory sync
// cannot be confirmed (FNDW6-05).
var syncDir = func(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// encodeRows renders the snapshot deterministically: objects sorted by ID,
// capabilities sorted by ID.
func encodeRows(rows map[ObjectID]*row) ([]byte, error) {
	ids := make([]ObjectID, 0, len(rows))
	for id := range rows {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	f := snapshotFile{Objects: make([]snapshotObject, 0, len(ids))}
	for _, id := range ids {
		r := rows[id]
		caps := make([]Capability, 0, len(r.caps))
		for _, c := range r.caps {
			caps = append(caps, c)
		}
		sortCaps(caps)
		f.Objects = append(f.Objects, snapshotObject{
			Object:            id,
			Generation:        r.generation,
			Address:           r.address,
			Caps:              caps,
			FirstObservedAtMS: r.firstObservedAt,
			LastObservedAtMS:  r.lastObservedAt,
		})
	}
	return json.Marshal(&f)
}
