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
	dir string
	bus bus.Bus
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
	return &Store{dir: dir, bus: b}, nil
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
		f, err := os.Open(s.path(addr))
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
	tmp, err := os.CreateTemp(s.dir, "put-*")
	if err != nil {
		return "", 0, err
	}
	defer os.Remove(tmp.Name())
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(tmp, h), r)
	if err != nil {
		tmp.Close()
		return "", 0, err
	}
	// Flushed before the rename, not after it. The rename is what publishes the
	// file, and on a crash between the two a reader finds a file named after
	// content the disk never received — which Has() then advertises and Get
	// serves as ErrMismatch forever.
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return "", 0, err
	}
	if err := tmp.Close(); err != nil {
		return "", 0, err
	}
	addr := addressOf(h.Sum(nil))
	if want != "" && addr != want {
		return addr, uint64(n), nil // the temp file is removed by the defer
	}
	dst := s.path(addr)
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return "", 0, err
	}
	// Rename over an existing object is a no-op by content: the address is the
	// hash, so the two files are the same bytes.
	if err := os.Rename(tmp.Name(), dst); err != nil {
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
	_, err := os.Stat(s.path(addr))
	return err == nil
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
	f, err := os.Open(s.path(addr))
	if err == nil {
		return &verifier{f: f, h: sha256.New(), want: addr, bad: s.forget}, nil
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
	f, err = os.Open(s.path(addr))
	if err != nil {
		return nil, err
	}
	return &verifier{f: f, h: sha256.New(), want: addr, bad: s.forget}, nil
}

// forget unlinks a local file that did not hash to its own name. A corrupt CAS
// entry is otherwise permanent: Get answers out of the local directory whenever
// the file exists, so it never reaches the bus copy that is sitting there
// intact, Has() keeps advertising the address in this node's locality bloom,
// and §8's placement then *prefers* the one node that cannot serve it — with
// ObjectFetchError making every one of those tasks a non-retryable
// SCHEMA_MISMATCH. Removing it turns all of that into one failed read.
func (s *Store) forget(addr string) {
	if Valid(addr) {
		_ = os.Remove(s.path(addr))
	}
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
	f    *os.File
	h    hash.Hash
	want string
	done bool
	// bad is called once, with the address, when the bytes turn out not to be
	// the ones the address names.
	bad func(string)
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
				v.bad(v.want)
			}
			return n, fmt.Errorf("fabric/object: %s reads as %s: %w", v.want, got, ErrMismatch)
		}
	}
	return n, err
}

func (v *verifier) Close() error { return v.f.Close() }

// Hashes lists what this node holds, for the advert summary.
func (s *Store) Hashes() ([]string, error) {
	var out []string
	err := filepath.WalkDir(s.dir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if name := filepath.Base(p); Valid(name) {
			out = append(out, name)
		}
		return nil
	})
	return out, err
}
