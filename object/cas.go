// Package object is BLUEPRINT §11: the content-addressed store that keeps bulk
// data out of the coordinator (Invariant III).
//
// An address is a cowrie multihash — 0x12 0x20 followed by the 32 raw SHA-256
// digest bytes, rendered as 68 lowercase hex characters. The five lines that
// compute it are ported from cogs/cowrie rather than imported: this repo does
// not depend on that one, and the definition is small enough that agreeing on
// it in writing is cheaper than agreeing on it by linkage.
//
// SHA-256 and not BLAKE3, even though internal/fp uses BLAKE3 for schema
// fingerprints: object identity is the hash four other systems already agree on
// (cowrie's conformance suite, DeepData's WAL codec, the pads' ATP `sha256:`
// ids), and the CAS integrity check on read is the *same* hash because it is
// the address — a second digest would be a second thing to be wrong about.
package object

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/phenomenon0/fabric/bus"
)

// MaxInline is §11's spill rule: an Envelope payload larger than this is
// written to the CAS and travels as payload_ref. It is a protocol constant, not
// a tuning knob — the coordinator's promise is "at most 64 KiB per task row",
// and a node that spilled at a different threshold would put a megabyte in
// somebody else's SQLite file.
const MaxInline = 64 << 10

// ErrMismatch is a read whose bytes do not hash to the address they were asked
// for: a corrupted or tampered CAS file, or a peer serving the wrong blob under
// the right name. It is deliberately not wrapped into a §4.2 code here —
// object/ is below that vocabulary — and every caller turns it into
// SCHEMA_MISMATCH, because a payload that is not what its reference says it is
// cannot be decoded as the type the envelope claims.
var ErrMismatch = errors.New("fabric/object: content does not match its address")

// multihashPrefix is sha2-256 (code 0x12) with a 32-byte digest (0x20).
// [cogs/cowrie SPEC-v1 §3]
var multihashPrefix = [2]byte{0x12, 0x20}

// Address is the content address of canonical bytes: 68 lowercase hex chars.
func Address(b []byte) string {
	d := sha256.Sum256(b)
	return addressOf(d[:])
}

func addressOf(digest []byte) string {
	out := make([]byte, 0, 2+sha256.Size)
	out = append(out, multihashPrefix[0], multihashPrefix[1])
	out = append(out, digest...)
	return hex.EncodeToString(out)
}

// Valid reports whether s is shaped like an address this store can hold.
// Callers check it before touching the filesystem: the address becomes a path,
// so a value that is not 68 hex characters is a path traversal waiting to be
// written, not merely a lookup that will miss.
// Lowercase only, because Address emits only lowercase and a content address
// has to be canonical: hex.DecodeString accepts "A-F", so an uppercase variant
// used to pass here, miss its own file on a case-sensitive filesystem, be
// fetched from the bus, land under the lowercase name and come back as
// ErrMismatch — a non-retryable SCHEMA_MISMATCH ("the bytes under this address
// are not the bytes it names") for what is only a spelling.
func Valid(s string) bool {
	if len(s) != 2*(2+sha256.Size) {
		return false
	}
	for i := range len(s) {
		if s[i] >= 'A' && s[i] <= 'F' {
			return false
		}
	}
	raw, err := hex.DecodeString(s)
	return err == nil && raw[0] == multihashPrefix[0] && raw[1] == multihashPrefix[1]
}

// Store is one node's local CAS plus the bus it can fetch from. Bus may be nil
// on a node that is its own whole fabric; Get then answers only out of the
// local directory.
type Store struct {
	dir     string
	bus     bus.Bus
	mu      sync.Mutex  // serializes local publication and corruption quarantine
	root    os.FileInfo // identity of the private directory validated by Open
	rootDir *os.File    // stays pinned to the opened directory, never its path
}

// RetentionPolicy is an explicit local-CAS eviction policy. Keep identifies
// addresses still rooted by durable task/manifests; callers must provide it
// when evicting a store that is not backed by a durable bus object store.
// Zero values retain everything.
type RetentionPolicy struct {
	Before   time.Time
	MaxBytes uint64
	Keep     func(addr string) bool
}

// Prune evicts only unprotected local objects selected by an explicit policy.
// It is never invoked by Put/Get, so CAS retention cannot silently invalidate
// an in-flight task or redefine the public store behavior.
func (s *Store) Prune(policy RetentionPolicy) (removed, freed uint64, err error) {
	if policy.Before.IsZero() && policy.MaxBytes == 0 {
		return 0, 0, nil
	}
	if err := s.checkRoot(); err != nil {
		return 0, 0, err
	}
	type candidate struct {
		shard string
		addr  string
		info  os.FileInfo
	}
	var all []candidate
	err = s.forEachObject(func(shard, addr string, info os.FileInfo) error {
		all = append(all, candidate{shard: shard, addr: addr, info: info})
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	var total uint64
	for _, c := range all {
		if c.info.Size() > 0 {
			total += uint64(c.info.Size())
		}
	}
	sort.Slice(all, func(i, j int) bool { return all[i].info.ModTime().Before(all[j].info.ModTime()) })
	for _, c := range all {
		if policy.Keep != nil && policy.Keep(c.addr) {
			continue
		}
		expired := !policy.Before.IsZero() && c.info.ModTime().Before(policy.Before)
		overCap := policy.MaxBytes > 0 && total > policy.MaxBytes
		if !expired && !overCap {
			continue
		}
		// Keep is caller code and deliberately ran without s.mu held above: a
		// policy often has to materialize or inspect another CAS object, and
		// calling Put from it must not self-deadlock. Take the publication lock
		// only for the identity check plus unlink. os.SameFile then prevents a
		// concurrent atomic replacement from being evicted under the old
		// candidate's retention decision.
		s.mu.Lock()
		if err := s.checkRoot(); err != nil {
			s.mu.Unlock()
			return removed, freed, err
		}
		shard, openErr := openPrivateDirAt(s.rootDir, c.shard)
		if openErr != nil {
			s.mu.Unlock()
			if errors.Is(openErr, os.ErrNotExist) {
				continue
			}
			return removed, freed, openErr
		}
		current, statErr := statAtNoFollow(shard, c.addr)
		if statErr != nil || !os.SameFile(c.info, current) {
			_ = shard.Close()
			s.mu.Unlock()
			continue
		}
		if removeErr := removeAt(shard, c.addr); removeErr != nil {
			_ = shard.Close()
			s.mu.Unlock()
			if errors.Is(removeErr, os.ErrNotExist) {
				continue
			}
			return removed, freed, removeErr
		}
		syncErr := syncDirFile(shard)
		closeErr := shard.Close()
		s.mu.Unlock()
		removed++
		if c.info.Size() > 0 {
			sz := uint64(c.info.Size())
			freed += sz
			if total >= sz {
				total -= sz
			} else {
				total = 0
			}
		}
		if syncErr != nil {
			return removed, freed, syncErr
		}
		if closeErr != nil {
			return removed, freed, closeErr
		}
	}
	return removed, freed, nil
}

// Open creates the CAS directory if it is not there.
func Open(dir string, b bus.Bus) (*Store, error) {
	if dir == "" {
		return nil, errors.New("fabric/object: Open needs a directory")
	}
	// 0700: the CAS is one user's store. §11 makes Has() the input to the
	// advert's locality bloom without verifying the file, so a directory
	// another account can write to is a directory another account can make
	// this node claim locality it does not have — and the default path is
	// under a shared parent.
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	rootDir, info, err := preparePrivateDir(dir)
	if err != nil {
		return nil, err
	}
	// A Put that dies after creating its staging file must not accumulate a
	// private-directory leak forever.  The cleanup only removes files for
	// which it can acquire the writer lock (on platforms that have one), so it
	// cannot remove another live Store's upload.
	if err := cleanPutTemps(rootDir); err != nil {
		_ = rootDir.Close()
		return nil, err
	}
	return &Store{dir: dir, bus: b, root: info, rootDir: rootDir}, nil
}

// preparePrivateDir tightens an existing directory owned by this process. This
// handles deploy tools (and test runners) that create the final path with 0755
// before handing it to Fabric. Chmod is performed on the verified directory
// descriptor, never on the path, so a parent-directory swap cannot redirect
// it through a symlink or onto a directory owned by somebody else.
func preparePrivateDir(dir string) (*os.File, os.FileInfo, error) {
	f, err := openDirNoFollow(dir)
	if err != nil {
		return nil, nil, err
	}
	opened, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	pathInfo, err := os.Lstat(dir)
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if pathInfo.Mode()&os.ModeSymlink != 0 || !opened.IsDir() || !os.SameFile(opened, pathInfo) {
		_ = f.Close()
		return nil, nil, fmt.Errorf("fabric/object: %s is not a real directory", dir)
	}
	if !ownedByCurrentUser(opened) {
		_ = f.Close()
		return nil, nil, fmt.Errorf("fabric/object: %s is not owned by the current user", dir)
	}
	if opened.Mode().Perm() != 0o700 {
		if err := f.Chmod(0o700); err != nil {
			_ = f.Close()
			return nil, nil, fmt.Errorf("fabric/object: securing %s: %w", dir, err)
		}
	}
	after, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	pathInfo, err = os.Lstat(dir)
	if err != nil || pathInfo.Mode()&os.ModeSymlink != 0 || !os.SameFile(after, pathInfo) {
		_ = f.Close()
		return nil, nil, fmt.Errorf("fabric/object: directory %s changed while it was secured", dir)
	}
	if after.Mode().Perm() != 0o700 {
		_ = f.Close()
		return nil, nil, fmt.Errorf("fabric/object: %s remained at permissions %04o after securing it", dir, after.Mode().Perm())
	}
	return f, after, nil
}

func validatePrivateDir(dir string) (os.FileInfo, error) {
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, fmt.Errorf("fabric/object: %s is not a real directory", dir)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("fabric/object: %s has permissions %04o; CAS directories must be private (0700)",
			dir, info.Mode().Perm())
	}
	if !ownedByCurrentUser(info) {
		return nil, fmt.Errorf("fabric/object: %s is not owned by the current user", dir)
	}
	return info, nil
}

func (s *Store) checkRoot() error {
	if s.rootDir == nil {
		return errors.New("fabric/object: CAS directory descriptor is unavailable")
	}
	opened, err := s.rootDir.Stat()
	if err != nil {
		return err
	}
	if !opened.IsDir() || opened.Mode().Perm()&0o077 != 0 || !ownedByCurrentUser(opened) {
		return fmt.Errorf("fabric/object: CAS directory %s is no longer private", s.dir)
	}
	if s.root == nil || !os.SameFile(s.root, opened) {
		return fmt.Errorf("fabric/object: CAS directory %s changed while it was open", s.dir)
	}
	info, err := validatePrivateDir(s.dir)
	if err != nil {
		return err
	}
	if s.root == nil || !os.SameFile(s.root, info) {
		return fmt.Errorf("fabric/object: CAS directory %s was replaced after Open", s.dir)
	}
	return nil
}

func (s *Store) Dir() string { return s.dir }

// path is §11's layout, `objects/<shard>/<address>`, sharded on the first byte
// of the *digest* rather than on the first byte of the address. §11 writes it
// as `<hex[0:2]>/<hex[2:]>`, but hex[0:2] of a multihash is the constant "12"
// (the sha2-256 code), so that split makes one directory holding every object
// on the node — the thing sharding exists to avoid. The name under the shard
// stays the full address so a file found on disk still says what it is.
func (s *Store) path(addr string) string {
	return filepath.Join(s.dir, addr[4:6], addr)
}

// isPutTempName recognizes names generated by createTempAt plus the decimal
// suffix Go's os.CreateTemp used before the descriptor-relative writer landed.
// Do not clean arbitrary put-* files: the root can contain administrator
// diagnostics, and accepting separators or unconstrained suffixes would turn
// crash recovery into a broad delete primitive.
func isPutTempName(name string) bool {
	const prefix = "put-"
	if len(name) <= len(prefix) || name[:len(prefix)] != prefix {
		return false
	}
	suffix := name[len(prefix):]
	if len(suffix) >= 1 && len(suffix) <= 10 {
		decimal := true
		for _, c := range suffix {
			if c < '0' || c > '9' {
				decimal = false
				break
			}
		}
		if decimal {
			return true
		}
	}
	if len(suffix) != 32 {
		return false
	}
	for _, c := range suffix {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func openPrivateDirAt(parent *os.File, name string) (*os.File, error) {
	dir, err := openDirAt(parent, name)
	if err != nil {
		return nil, err
	}
	info, err := dir.Stat()
	if err != nil {
		_ = dir.Close()
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm() != 0o700 || !ownedByCurrentUser(info) {
		_ = dir.Close()
		return nil, fmt.Errorf("fabric/object: %s is not a private directory", name)
	}
	return dir, nil
}

// Put writes r into the CAS and returns its address and size. The bytes are
// hashed as they are written, into a temp file that is renamed only once the
// whole stream has landed, so a crashed or truncated write leaves no file that
// a later Get would serve as complete.
//
// It also pushes the object onto the bus (§11's transfer: JetStream object
// store, with the local CAS as the cache) so another node's Get can find it.
// Eagerly, because the alternative is a pull protocol the Bus interface does
// not have: §9.1 gives it PutObject/GetObject and nothing that could ask a peer
// to produce a blob it never published.
//
// The publish is only for bytes this node is the origin of. A blob that came
// *from* the bus is cached with putLocal instead — pushing it back is the same
// 4 GB across the wire a second time, per fetching node, for a copy the object
// store already has.
func (s *Store) Put(ctx context.Context, r io.Reader) (string, uint64, error) {
	addr, n, err := s.putLocal(r)
	if err != nil {
		return "", 0, err
	}
	if s.bus != nil {
		f, _, err := s.openObject(addr)
		if err != nil {
			return "", 0, err
		}
		defer f.Close()
		if err := s.bus.PutObject(ctx, addr, f); err != nil {
			return "", 0, fmt.Errorf("fabric/object: publishing %s: %w", addr, err)
		}
	}
	return addr, n, nil
}

// putLocal is the write half without the publish.
func (s *Store) putLocal(r io.Reader) (string, uint64, error) { return s.putExpecting(r, "") }

// putExpecting is putLocal with an address the bytes must turn out to have.
// want == "" takes whatever arrives, which is what a local Put means; a fetch
// from the bus names the address it asked for, so a peer serving the wrong blob
// under the right name leaves nothing behind. It used to be committed under its
// own (correct) address before the caller compared, which cached junk a peer
// sent and then advertised it to the cell from this node's bloom.
func (s *Store) putExpecting(r io.Reader, want string) (string, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkRoot(); err != nil {
		return "", 0, err
	}
	tmp, tmpName, err := createTempAt(s.rootDir, "put-")
	if err != nil {
		return "", 0, err
	}
	defer func() {
		_ = tmp.Close()
		_ = removeAt(s.rootDir, tmpName)
	}()
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), r)
	if err != nil {
		return "", 0, err
	}
	// Flushed before the rename, not after it. The rename is what publishes the
	// file, and on a crash between the two a reader finds a file named after
	// content the disk never received — which Has() then advertises and Get
	// serves as ErrMismatch forever.
	if err := tmp.Sync(); err != nil {
		return "", 0, err
	}
	addr := addressOf(h.Sum(nil))
	if want != "" && addr != want {
		return addr, uint64(n), nil // the temp file is removed by the defer
	}
	shard, err := ensurePrivateDirAt(s.rootDir, addr[4:6])
	if err != nil {
		return "", 0, err
	}
	defer shard.Close()
	// A newly created shard directory is itself metadata. Sync the parent
	// before publishing into it, then both directories around the cross-dir
	// rename below: temp lives in s.dir, destination in the shard.
	if err := syncDirFile(s.rootDir); err != nil {
		return "", 0, err
	}
	// Rename over an existing object is a no-op by content: the address is the
	// hash, so the two files are the same bytes.
	if err := renameAt(s.rootDir, tmpName, shard, addr); err != nil {
		return "", 0, err
	}
	if err := syncDirFile(shard); err != nil {
		return "", 0, err
	}
	if err := syncDirFile(s.rootDir); err != nil {
		return "", 0, err
	}
	return addr, uint64(n), nil
}

// PutBytes is Put for something already in memory.
func (s *Store) PutBytes(ctx context.Context, b []byte) (string, uint64, error) {
	return s.Put(ctx, bytes.NewReader(b))
}

// Has reports whether the object is already local. It is the input to the
// advert's CAS summary (§8's locality term), not an admission check: a false
// answer costs a fetch, never correctness.
func (s *Store) Has(addr string) bool {
	if !Valid(addr) {
		return false
	}
	if err := s.checkRoot(); err != nil {
		return false
	}
	shard, err := openPrivateDirAt(s.rootDir, addr[4:6])
	if err != nil {
		return false
	}
	defer shard.Close()
	info, err := statAtNoFollow(shard, addr)
	return err == nil && info.Mode().IsRegular()
}

// openObject rejects symlinks and verifies that the path still names the inode
// opened. The CAS root and shard are private, but this also makes legacy or
// accidentally poisoned directories fail closed instead of following an
// object-shaped symlink to an arbitrary readable file.
func (s *Store) openObject(addr string) (*os.File, os.FileInfo, error) {
	if err := s.checkRoot(); err != nil {
		return nil, nil, err
	}
	shard, err := openPrivateDirAt(s.rootDir, addr[4:6])
	if err != nil {
		return nil, nil, err
	}
	defer shard.Close()
	return openRegularAt(shard, addr)
}

// Get opens the object, verifying as it is read. The verification is at EOF
// rather than up front because the reader is a stream: a caller that reads to
// the end — which every caller in this fabric does, since a spilled payload
// becomes a proto message — gets ErrMismatch, and a caller that stops early
// never claimed to have the whole object.
//
// Local first, then the bus (§11). A blob fetched from the bus is cached with
// putLocal — not Put, which would push it straight back at the object store it
// just came from — so it is verified by construction: the file is named after
// what was actually hashed, and a peer serving the wrong bytes lands under a
// different address and this Get still misses.
func (s *Store) Get(ctx context.Context, addr string) (io.ReadCloser, error) {
	if !Valid(addr) {
		return nil, fmt.Errorf("fabric/object: %q is not a content address", addr)
	}
	f, info, err := s.openObject(addr)
	if err == nil {
		return &verifier{f: f, h: sha256.New(), want: addr, identity: info, bad: s.forget}, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if s.bus == nil {
		return nil, fmt.Errorf("fabric/object: %s: %w", addr, os.ErrNotExist)
	}
	rc, err := s.bus.GetObject(ctx, addr)
	if err != nil {
		return nil, err
	}
	got, _, err := s.putExpecting(rc, addr)
	rc.Close()
	if err != nil {
		return nil, err
	}
	if got != addr {
		return nil, fmt.Errorf("fabric/object: bus served %s under %s: %w", got, addr, ErrMismatch)
	}
	f, info, err = s.openObject(addr)
	if err != nil {
		return nil, err
	}
	return &verifier{f: f, h: sha256.New(), want: addr, identity: info, bad: s.forget}, nil
}

// forget unlinks a local file that did not hash to its own name. A corrupt CAS
// entry is otherwise permanent: Get answers out of the local directory whenever
// the file exists, so it never reaches the bus copy that is sitting there
// intact, Has() keeps advertising the address in this node's locality bloom,
// and §8's placement then *prefers* the one node that cannot serve it — with
// ObjectFetchError making every one of those tasks a non-retryable
// SCHEMA_MISMATCH. Removing it turns all of that into one failed read.
func (s *Store) forget(addr string, verified os.FileInfo) {
	if !Valid(addr) || verified == nil {
		return
	}
	// The verifier holds an fd to the corrupt inode. A blind Remove(path)
	// could erase a good object another writer atomically replaced while the
	// caller streamed it. Compare identity, rename only that inode into a
	// quarantine name, compare again, then unlink the quarantine.
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.checkRoot() != nil {
		return
	}
	shard, err := openPrivateDirAt(s.rootDir, addr[4:6])
	if err != nil {
		return
	}
	defer shard.Close()
	current, err := statAtNoFollow(shard, addr)
	if err != nil || !os.SameFile(verified, current) {
		return
	}
	q, qname, err := createTempAt(shard, ".corrupt-")
	if err != nil {
		return
	}
	if q.Close() != nil || removeAt(shard, qname) != nil {
		return
	}
	if err := renameAt(shard, addr, shard, qname); err != nil {
		return
	}
	quarantined, err := statAtNoFollow(shard, qname)
	if err != nil || !os.SameFile(verified, quarantined) {
		// A replacement won the race before rename. Never unlink its inode.
		// Restore it only if the address is still vacant; Link is no-replace.
		if err == nil && statObjectAbsent(shard, addr) {
			if err := renameAt(shard, qname, shard, addr); err == nil {
				_ = syncDirFile(shard)
			}
		}
		return
	}
	_ = removeAt(shard, qname)
	_ = syncDirFile(shard)
}

func statObjectAbsent(dir *os.File, name string) bool {
	_, err := statAtNoFollow(dir, name)
	return errors.Is(err, os.ErrNotExist)
}

// maxBytes is the ceiling on GetBytes. An address proves what the bytes are,
// not how many there are, and §4.1's ObjectRef.Size has nowhere to travel on an
// Envelope's payload_ref (§10) — so until §9.4's principal auth lands, any
// publisher can name a multi-gigabyte object in a 68-byte message and OOM every
// worker that unspills it. Streaming callers use Get and are not bounded here:
// a 4 GB input (§17 row 3) is meant to be read a chunk at a time.
//
// ponytail: one number for every lane, rather than the expected size carried
// beside the reference. That is a field on Envelope, which is frozen (§10) —
// a v1 change, not a v0 one.
//
// A var so a test can lower it; nothing writes to it outside one.
var maxBytes int64 = 256 << 20

// ErrTooLarge is a GetBytes over maxBytes. Not retryable: re-fetching cannot
// make an object smaller.
var ErrTooLarge = errors.New("fabric/object: object is larger than a message may carry")

// GetBytes is Get read to the end, which is also where verification happens.
//
// A local file that failed verification has been unlinked by the time the error
// comes back (Store.forget), so one retry is the difference between "this node's
// copy is corrupt" and "this object is unreadable": the second attempt misses
// locally and fetches the good bytes the object store still holds. Once, and
// only with a bus — a second failure is the object, not the cache.
func (s *Store) GetBytes(ctx context.Context, addr string) ([]byte, error) {
	b, err := s.getBytes(ctx, addr)
	if errors.Is(err, ErrMismatch) && s.bus != nil {
		return s.getBytes(ctx, addr)
	}
	return b, err
}

func (s *Store) getBytes(ctx context.Context, addr string) ([]byte, error) {
	rc, err := s.Get(ctx, addr)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	// One byte past the ceiling, so "exactly at the limit" is still a clean
	// read that reaches EOF and therefore gets verified.
	b, err := io.ReadAll(io.LimitReader(rc, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > maxBytes {
		return nil, fmt.Errorf("fabric/object: %s: %w (over %d bytes)", addr, ErrTooLarge, maxBytes)
	}
	return b, nil
}

// verifier is the "verify on read" half of §11. It hashes everything that
// passes through and refuses to report a clean EOF unless the digest is the
// address the caller asked for.
type verifier struct {
	f        *os.File
	h        hash.Hash
	want     string
	identity os.FileInfo
	done     bool
	// bad is called once, with the address, when the bytes turn out not to be
	// the ones the address names.
	bad func(string, os.FileInfo)
}

func (v *verifier) Read(p []byte) (int, error) {
	n, err := v.f.Read(p)
	if n > 0 {
		v.h.Write(p[:n])
	}
	if errors.Is(err, io.EOF) && !v.done {
		v.done = true
		if got := addressOf(v.h.Sum(nil)); got != v.want {
			if v.bad != nil {
				v.bad(v.want, v.identity)
			}
			return n, fmt.Errorf("fabric/object: %s reads as %s: %w", v.want, got, ErrMismatch)
		}
	}
	return n, err
}

func (v *verifier) Close() error { return v.f.Close() }

// Hashes lists what this node holds, for the advert summary.
func (s *Store) Hashes() ([]string, error) {
	if err := s.checkRoot(); err != nil {
		return nil, err
	}
	var out []string
	err := s.forEachObject(func(_ string, addr string, _ os.FileInfo) error {
		out = append(out, addr)
		return nil
	})
	return out, err
}

// forEachObject walks from the directory descriptor retained by Open, never
// from Store.dir. A root or shard pathname can therefore be replaced while a
// scan is in progress without turning Hashes or Prune into a walk of an
// attacker-selected directory.
func (s *Store) forEachObject(fn func(shard, addr string, info os.FileInfo) error) error {
	if err := s.checkRoot(); err != nil {
		return err
	}
	shards, err := listDir(s.rootDir)
	if err != nil {
		return err
	}
	for _, shardEntry := range shards {
		shardName := shardEntry.Name()
		if !validShardName(shardName) {
			continue
		}
		shard, err := openPrivateDirAt(s.rootDir, shardName)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		entries, readErr := listDir(shard)
		if readErr != nil {
			_ = shard.Close()
			return readErr
		}
		for _, entry := range entries {
			addr := entry.Name()
			if !Valid(addr) || addr[4:6] != shardName {
				continue
			}
			info, statErr := statAtNoFollow(shard, addr)
			if errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			if statErr != nil {
				_ = shard.Close()
				return statErr
			}
			if !info.Mode().IsRegular() {
				continue
			}
			if err := fn(shardName, addr, info); err != nil {
				_ = shard.Close()
				return err
			}
		}
		if err := shard.Close(); err != nil {
			return err
		}
	}
	return nil
}

func validShardName(name string) bool {
	if len(name) != 2 {
		return false
	}
	for _, c := range name {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
