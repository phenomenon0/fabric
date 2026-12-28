// Package replica is BLUEPRINT §13.1 rule 3: "the store is replicated, not
// shared." Rules 1 and 2 — leadership as a Cell lease, coord_epoch riding
// every coordinator-originated message — have been built since phase 0. Rule 3
// had not, so a cell's ledger was one SQLite file on one machine and the
// failover the other two rules make safe still had nothing to fail over to.
// The live failover test says so in its own header: both coordinators share
// one file, deliberately, to isolate the fence from the replication.
//
// What ships is a whole snapshot, not a WAL segment. §13.1 names Litestream as
// a library, and Litestream is the right answer for a database where shipping
// the whole file is the expensive option. This one is not that database: a
// four-node live gate leaves a 68 KiB ledger, and the retention sweep
// (-event-retention) is what keeps it there. Gzipped, a snapshot is a few
// kilobytes on a bus that already carries task payloads up to 64 KiB inline.
// Litestream would buy a better RPO measured against a lag that is already
// bounded by one tick, and cost a dependency plus a ReplicaClient
// implementation over this object store.
//
// ponytail: whole-snapshot shipping is O(ledger) per tick. The ceiling is a
// fleet that runs long enough without retention for the ledger to reach tens
// of megabytes, where the tick's cost stops being free and the upgrade path is
// the Litestream WAL segments §13.1 already names. -replicate is the knob:
// raising the interval trades RPO for bandwidth without changing anything
// else.
//
// The failure this cannot fix is a bus that dies with the leader. A standby
// restores from the object store, so the object store has to outlive the
// machine it is replicating away from — which is what fabricd's -nats flag is
// for and what the live failover test does by hosting the bus in a third
// process. A standby joined to the leader's own embedded server is replicating
// into the thing it is trying to survive.
package replica

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/phenomenon0/fabric/bus"

	_ "modernc.org/sqlite" // the ledger's driver; this package opens its own reader
)

// Pointer is what the KV holds: everything a standby needs to decide whether
// to restore and to prove it restored the right bytes.
//
// Epoch is the coordinator epoch of the leadership that shipped the snapshot,
// and it is the whole ordering. Wall-clock timestamps cannot order two
// coordinators — that is what the epoch exists for, and a fleet with a skewed
// clock is a fleet this package is supposed to survive, not trust.
type Pointer struct {
	Epoch   uint64 `json:"epoch"`
	Seq     uint64 `json:"seq"`    // snapshot number within that leadership; diagnostics only
	Object  string `json:"object"` // bus object-store name holding the gzipped snapshot
	SHA256  string `json:"sha256"` // of the gzip stream, not of the database
	Bytes   int64  `json:"bytes"`
	TakenAt int64  `json:"taken_at"` // unix ms, for a human reading the pointer
}

// ErrDeposed ends the ship loop: the pointer carries an epoch at or above this
// shipper's own, so another coordinator has taken leadership. The lease renewal
// will reach the same conclusion within a TTL and exit the process; this stops
// writing over the new leader's pointer in the meantime.
var ErrDeposed = errors.New("fabric/replica: a later coordinator epoch owns the replica")

// Key is where the pointer lives. It rides the FABRIC_CELLS bucket beside the
// coordinator lease because that is the only bucket bus.KV routes a cell's
// keys to, and because the two are the same fact from two sides: coord.<cell>
// says who leads, ledger.<cell> says what that leadership last durably wrote.
// Every worker watches this whole prefix (worker.go's coordinator watch) and
// ignores every key but its own, so a second key here costs a comparison.
func Key(cell string) string { return bus.KeyCell(cell, "ledger."+cell) }

// object names the blob for one leadership. It is per-epoch rather than one
// fixed name for the cell because PutObject has no compare-and-swap: a
// partitioned old leader that has not noticed yet would otherwise overwrite
// the bytes the new leader's pointer names, and the next takeover would find a
// digest mismatch and refuse to restore anything. Per-epoch, the stale writer
// can only overwrite its own. The cost is one object per leadership term,
// which is a handful over a fleet's life, not one per tick.
func object(cell string, epoch uint64) string {
	return fmt.Sprintf("fabric.%s.ledger.%d", cell, epoch)
}

// marker is where a node records what it last shipped, next to the ledger it
// shipped. Restore reads it to answer the one question the KV cannot: whether
// the pointer in the bus is *newer than this node's own file*.
//
// Without it, a coordinator restarting on the machine it was already leading
// would restore its own last snapshot over its own complete ledger and lose
// every task accepted since that tick. That is the common case — a deploy, a
// crash loop, systemd's Restart=on-failure — and it happens far more often
// than the failover this package is for.
func marker(dbPath string) string { return dbPath + ".shipped" }

// Ship replicates the ledger at dbPath every `every` until ctx is done. It
// blocks, and returns nil on a clean ctx cancellation so a caller can treat any
// non-nil return as the replication having actually stopped working.
func Ship(ctx context.Context, b bus.Bus, kv bus.KV, cell, dbPath string, epoch uint64, every time.Duration, log *slog.Logger) error {
	if log == nil {
		log = slog.Default()
	}
	t := time.NewTicker(every)
	defer t.Stop()
	var seq uint64
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		seq++
		p, err := ship(ctx, b, kv, cell, dbPath, epoch, seq)
		switch {
		case err == nil:
			log.Debug("fabric/replica: shipped", "epoch", epoch, "seq", seq, "bytes", p.Bytes)
		case errors.Is(err, ErrDeposed):
			return err
		case ctx.Err() != nil:
			return nil
		default:
			// One failed tick is not a reason to stop replicating: the next
			// one ships the same rows plus whatever arrived since, so a
			// transient bus error costs RPO and nothing else. A permanent one
			// keeps saying so in the log, once per tick, which is the signal
			// an operator can act on.
			log.Warn("fabric/replica: shipping the ledger failed", "err", err, "epoch", epoch, "seq", seq)
		}
	}
}

func ship(ctx context.Context, b bus.Bus, kv bus.KV, cell, dbPath string, epoch, seq uint64) (Pointer, error) {
	// Refuse before doing the work, not after: a snapshot is a full copy of
	// the ledger and a deposed leader has no use for one.
	cur, rev, err := read(ctx, kv, cell)
	if err != nil {
		return Pointer{}, err
	}
	if cur != nil && cur.Epoch > epoch {
		return Pointer{}, fmt.Errorf("%w: pointer is at epoch %d, this coordinator is %d", ErrDeposed, cur.Epoch, epoch)
	}

	dir := filepath.Dir(dbPath)
	snap, err := os.CreateTemp(dir, ".ledger-snap-*")
	if err != nil {
		return Pointer{}, err
	}
	defer os.Remove(snap.Name())
	snap.Close()
	// VACUUM INTO wants to create the file itself.
	if err := os.Remove(snap.Name()); err != nil {
		return Pointer{}, err
	}
	if err := snapshot(dbPath, snap.Name()); err != nil {
		return Pointer{}, err
	}

	gz, err := os.CreateTemp(dir, ".ledger-gz-*")
	if err != nil {
		return Pointer{}, err
	}
	defer os.Remove(gz.Name())
	defer gz.Close()
	sum, n, err := compress(snap.Name(), gz)
	if err != nil {
		return Pointer{}, err
	}
	if _, err := gz.Seek(0, io.SeekStart); err != nil {
		return Pointer{}, err
	}
	if err := b.PutObject(ctx, object(cell, epoch), gz); err != nil {
		return Pointer{}, fmt.Errorf("publishing the ledger snapshot: %w", err)
	}

	p := Pointer{
		Epoch: epoch, Seq: seq, Object: object(cell, epoch),
		SHA256: sum, Bytes: n, TakenAt: time.Now().UnixMilli(),
	}
	val, err := json.Marshal(p)
	if err != nil {
		return Pointer{}, err
	}
	// The bytes are in the object store before the pointer names them, so a
	// pointer a standby can read is always a pointer it can follow. The other
	// order would publish an address to bytes that are still on the wire.
	if cur == nil {
		_, err = kv.Create(ctx, Key(cell), val)
	} else {
		_, err = kv.Update(ctx, Key(cell), val, rev)
	}
	if err != nil {
		// A lost CAS is another writer, and the only other writer is another
		// coordinator. Re-read on the next tick rather than clobbering.
		if errors.Is(err, bus.ErrConflict) {
			return Pointer{}, fmt.Errorf("%w: the pointer moved under this coordinator (epoch %d)", ErrDeposed, epoch)
		}
		return Pointer{}, err
	}
	// Last, and only on success: the marker is this node's claim about what it
	// durably shipped, and a claim written before the ship would make a
	// restart skip a restore it needed.
	if err := os.WriteFile(marker(dbPath), val, 0o600); err != nil {
		return Pointer{}, err
	}
	return p, nil
}

// Restore replaces the ledger at dbPath with the cell's latest replica when
// that replica is from a later leadership than anything this node shipped. It
// returns the pointer it restored, or nil when there was nothing newer.
//
// It must run after leadership is won and before the store is opened. After,
// because a standby that restored while another coordinator was still leading
// would be restoring a moving target; before, because this replaces the file
// under any handle that has it open.
func Restore(ctx context.Context, b bus.Bus, kv bus.KV, cell, dbPath string, log *slog.Logger) (*Pointer, error) {
	if log == nil {
		log = slog.Default()
	}
	p, _, err := read(ctx, kv, cell)
	if err != nil || p == nil {
		return nil, err
	}
	mine, err := readMarker(dbPath)
	if err != nil {
		return nil, err
	}
	if mine != nil && p.Epoch <= mine.Epoch {
		// This node's own file is at least as new as the replica: either it is
		// the machine that shipped this very pointer and is restarting, or it
		// led more recently than whoever wrote it.
		return nil, nil
	}

	rc, err := b.GetObject(ctx, p.Object)
	if err != nil {
		return nil, fmt.Errorf("fetching the ledger snapshot %s: %w", p.Object, err)
	}
	defer rc.Close()
	tmp := dbPath + ".restore"
	if err := decompress(rc, tmp, p.SHA256); err != nil {
		os.Remove(tmp)
		return nil, err
	}
	// The sidecars belong to the file being replaced, not to the one arriving.
	// A restored database beside a WAL from a different database is not a
	// database that fails to open, it is one that opens and serves the wrong
	// rows.
	for _, s := range []string{dbPath + "-wal", dbPath + "-shm"} {
		if err := os.Remove(s); err != nil && !errors.Is(err, os.ErrNotExist) {
			os.Remove(tmp)
			return nil, err
		}
	}
	if err := os.Rename(tmp, dbPath); err != nil {
		os.Remove(tmp)
		return nil, err
	}
	// This node now holds what that leadership shipped, so its marker says so:
	// a restart after this must not restore the same snapshot over the rows
	// this coordinator is about to accept.
	val, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(marker(dbPath), val, 0o600); err != nil {
		return nil, err
	}
	log.Info("fabric/replica: restored the ledger from a replica",
		"epoch", p.Epoch, "seq", p.Seq, "bytes", p.Bytes, "taken_at", time.UnixMilli(p.TakenAt))
	return p, nil
}

func read(ctx context.Context, kv bus.KV, cell string) (*Pointer, uint64, error) {
	e, err := kv.Get(ctx, Key(cell))
	if errors.Is(err, bus.ErrKeyNotFound) || errors.Is(err, bus.ErrKeyDeleted) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	var p Pointer
	if err := json.Unmarshal(e.Value, &p); err != nil {
		return nil, 0, fmt.Errorf("fabric/replica: %s holds %d bytes that are not a pointer: %w", Key(cell), len(e.Value), err)
	}
	return &p, e.Revision, nil
}

func readMarker(dbPath string) (*Pointer, error) {
	b, err := os.ReadFile(marker(dbPath))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var p Pointer
	if err := json.Unmarshal(b, &p); err != nil {
		// A marker this node cannot read is a marker it cannot trust, and
		// trusting it by default means skipping a restore. Say so rather than
		// guessing in either direction.
		return nil, fmt.Errorf("fabric/replica: %s is not a pointer: %w", marker(dbPath), err)
	}
	return &p, nil
}

// snapshot writes a consistent copy of the ledger to dest.
//
// VACUUM INTO rather than copying the file: it runs inside a read transaction,
// so it is a point-in-time copy of a database that is still being written, and
// it folds the WAL into the output — the copy has no sidecars to ship or to
// get separated from. A cp of a live WAL-mode database is three files that
// have to be captured together and are not.
//
// The connection is this package's own, read-only, and deliberately not the
// store's pool: a reader taking a snapshot needs none of the writer's pragmas,
// and sharing the pool would mean a snapshot competing for the single write
// connection the store holds open on purpose.
func snapshot(dbPath, dest string) error {
	db, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		return err
	}
	defer db.Close()
	// dest is a name this process just made with os.CreateTemp; VACUUM INTO
	// takes a string literal, so a path from anywhere else would be an
	// injection site.
	if _, err := db.Exec("VACUUM INTO '" + dest + "'"); err != nil {
		return fmt.Errorf("snapshotting %s: %w", dbPath, err)
	}
	return nil
}

// compress gzips src into w and returns the hex sha256 of the gzip stream and
// its length. The digest is of the compressed bytes because those are what
// travels: it proves the object store served back what was published, which is
// the only thing between here and a restore.
func compress(src string, w io.Writer) (string, int64, error) {
	f, err := os.Open(src)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	c := &counter{}
	zw := gzip.NewWriter(io.MultiWriter(w, h, c))
	if _, err := io.Copy(zw, f); err != nil {
		return "", 0, err
	}
	if err := zw.Close(); err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), c.n, nil
}

// decompress gunzips r into dest, refusing to leave a file behind unless the
// gzip stream hashed to want.
func decompress(r io.Reader, dest, want string) error {
	h := sha256.New()
	zr, err := gzip.NewReader(io.TeeReader(r, h))
	if err != nil {
		return fmt.Errorf("fabric/replica: the replica is not a gzip stream: %w", err)
	}
	defer zr.Close()
	f, err := os.OpenFile(dest, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, zr); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	// After the copy, so the whole stream has been through the hash. A prefix
	// that decompresses is not a snapshot that is intact.
	if got := hex.EncodeToString(h.Sum(nil)); got != want {
		return fmt.Errorf("fabric/replica: replica hashed to %s, pointer says %s", got, want)
	}
	return nil
}

type counter struct{ n int64 }

func (c *counter) Write(p []byte) (int, error) { c.n += int64(len(p)); return len(p), nil }
