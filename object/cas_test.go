package object_test

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus/inproc"
	"github.com/phenomenon0/fabric/object"
)

// TestAddressIsTheCowrieMultihash pins the one thing about this package that
// somebody else already depends on. The address is not "some hash of the
// bytes": four other systems (cowrie's four-language conformance suite,
// DeepData's WAL codec, the pads' ATP ids) compute this exact string, so a
// change of algorithm, prefix or encoding here is a change to a shared format
// and has to fail loudly rather than quietly re-address every blob.
func TestAddressIsTheCowrieMultihash(t *testing.T) {
	// sha256("") = e3b0c442..., prefixed with 0x12 0x20.
	const want = "1220e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	if got := object.Address(nil); got != want {
		t.Fatalf("Address(nil) = %s, want %s", got, want)
	}
	if len(want) != 68 {
		t.Fatalf("an address is 68 hex chars, got %d", len(want))
	}
	if !object.Valid(want) {
		t.Fatal("Valid rejected a real address")
	}
	// Uppercase hex included: it decodes to the same digest, so accepting it
	// gives one object two addresses — two files in the CAS, two entries in
	// the object store, and Has() answering no about a blob this node holds
	// under the other spelling. §11 names one encoding.
	for _, bad := range []string{"", "1220", strings.Repeat("z", 68), "../../etc/passwd",
		"1220E3B0C44298FC1C149AFBF4C8996FB92427AE41E4649B934CA495991B7852B855",
		"1220e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852B855",
		"0011e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"} {
		if object.Valid(bad) {
			t.Errorf("Valid(%q) = true; an address becomes a path, so a non-address must never reach the filesystem", bad)
		}
	}
}

func TestPutGetRoundTrip(t *testing.T) {
	s, err := object.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("fabric"), 1000)
	addr, n, err := s.Put(t.Context(), bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	if n != uint64(len(payload)) {
		t.Fatalf("size = %d, want %d", n, len(payload))
	}
	if addr != object.Address(payload) {
		t.Fatalf("Put addressed %s, Address says %s", addr, object.Address(payload))
	}
	got, err := s.GetBytes(t.Context(), addr)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("round trip changed the bytes")
	}
	if !s.Has(addr) {
		t.Fatal("Has says no about an object it just wrote")
	}
	// Putting the same content twice is one object: the address IS the
	// identity, so a second writer must not produce a second file or fail.
	addr2, _, err := s.PutBytes(t.Context(), payload)
	if err != nil || addr2 != addr {
		t.Fatalf("second Put = %s, %v; want the same address", addr2, err)
	}
}

func TestOpenSecuresOwnedRootAndRejectsSymlinkRoot(t *testing.T) {
	insecure := filepath.Join(t.TempDir(), "insecure")
	if err := os.Mkdir(insecure, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(insecure, 0o777); err != nil {
		t.Fatal(err)
	}
	if _, err := object.Open(insecure, nil); err != nil {
		t.Fatalf("Open could not tighten an owned CAS root: %v", err)
	}
	info, err := os.Lstat(insecure)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o700 {
		t.Fatalf("Open left CAS root permissions at %04o, want 0700", got)
	}
	real := t.TempDir()
	link := filepath.Join(t.TempDir(), "objects")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	if _, err := object.Open(link, nil); err == nil {
		t.Fatal("Open followed a symlink CAS root")
	}
}

func TestReplacedRootFailsClosedWithoutTouchingReplacement(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "objects")
	s, err := object.Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(parent, "objects-old")
	if err := os.Rename(root, old); err != nil {
		t.Fatal(err)
	}
	replacement := filepath.Join(parent, "replacement")
	if err := os.Mkdir(replacement, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(replacement, root); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutBytes(t.Context(), []byte("must stay out of replacement")); err == nil {
		t.Fatal("Put accepted a root whose configured pathname was replaced")
	}
	entries, err := os.ReadDir(replacement)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("CAS wrote %v through a replaced root", entries)
	}
}

func TestOpenCleansOnlySafeOrphanedPutTemps(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("safe live-writer detection uses Linux flock")
	}
	root := t.TempDir()
	orphan := filepath.Join(root, "put-0123456789abcdef0123456789abcdef")
	legacy := filepath.Join(root, "put-1234567890")
	keep := filepath.Join(root, "put-not-a-generated-temp")
	poisoned := filepath.Join(root, "put-fedcba9876543210fedcba9876543210")
	for _, path := range []string{orphan, legacy, keep} {
		if err := os.WriteFile(path, []byte("staging"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	target := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(target, []byte("do not follow"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, poisoned); err != nil {
		t.Fatal(err)
	}
	if _, err := object.Open(root, nil); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{orphan, legacy} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("Open did not clean orphan %s: %v", filepath.Base(path), err)
		}
	}
	if _, err := os.Lstat(keep); err != nil {
		t.Fatalf("Open removed non-temp file: %v", err)
	}
	if info, err := os.Lstat(poisoned); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("Open followed or removed a temp-shaped symlink: %v, %v", info, err)
	}
	if got, err := os.ReadFile(target); err != nil || string(got) != "do not follow" {
		t.Fatalf("temp cleanup changed symlink target to %q, %v", got, err)
	}
}

func TestSymlinkShardCannotRedirectObjectIO(t *testing.T) {
	root, outside := t.TempDir(), t.TempDir()
	s, err := object.Open(root, nil)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("do not redirect")
	addr := object.Address(payload)
	shard := filepath.Join(root, addr[4:6])
	if err := os.Symlink(outside, shard); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.PutBytes(t.Context(), payload); err == nil {
		t.Fatal("Put followed a symlink shard")
	}
	outsideObject := filepath.Join(outside, addr)
	if err := os.WriteFile(outsideObject, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	if s.Has(addr) {
		t.Fatal("Has trusted an object reached through a symlink shard")
	}
	if _, err := s.GetBytes(t.Context(), addr); err == nil {
		t.Fatal("Get followed a symlink shard")
	}
}

func TestPruneRequiresAnExplicitPolicyAndHonorsKeep(t *testing.T) {
	dir := t.TempDir()
	s, err := object.Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	oldAddr, _, err := s.PutBytes(t.Context(), []byte("old"))
	if err != nil {
		t.Fatal(err)
	}
	keepAddr, _, err := s.PutBytes(t.Context(), []byte("keep"))
	if err != nil {
		t.Fatal(err)
	}
	if removed, _, err := s.Prune(object.RetentionPolicy{}); err != nil || removed != 0 {
		t.Fatalf("zero policy pruned %d, %v; want no-op", removed, err)
	}
	if removed, _, err := s.Prune(object.RetentionPolicy{
		Before: time.Now().Add(time.Minute),
		Keep:   func(addr string) bool { return addr == keepAddr },
	}); err != nil || removed != 1 {
		t.Fatalf("explicit prune = %d, %v; want one removable object", removed, err)
	}
	if s.Has(oldAddr) {
		t.Fatal("expired unprotected object remains")
	}
	if !s.Has(keepAddr) {
		t.Fatal("retention policy evicted protected object")
	}
}

func TestPruneDoesNotHoldTheStoreLockWhileCallingKeep(t *testing.T) {
	s, err := object.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	old, _, err := s.PutBytes(t.Context(), []byte("old"))
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		removed uint64
		err     error
	}
	done := make(chan result, 1)
	go func() {
		inserted := false
		var callbackErr error
		removed, _, pruneErr := s.Prune(object.RetentionPolicy{
			Before: time.Now().Add(time.Minute),
			Keep: func(string) bool {
				if !inserted {
					inserted = true
					_, _, callbackErr = s.PutBytes(t.Context(), []byte("root discovered by policy"))
				}
				return false
			},
		})
		if pruneErr == nil {
			pruneErr = callbackErr
		}
		done <- result{removed: removed, err: pruneErr}
	}()
	select {
	case got := <-done:
		if got.err != nil || got.removed != 1 {
			t.Fatalf("Prune = %d, %v; want the snapshotted object removed", got.removed, got.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Prune deadlocked when Keep called PutBytes")
	}
	if s.Has(old) {
		t.Fatal("old unprotected object remains")
	}
	if !s.Has(object.Address([]byte("root discovered by policy"))) {
		t.Fatal("object created by Keep was included in an older prune snapshot")
	}
}

// TestGetOfATamperedFileFails is §17 row 3's integrity criterion. A CAS whose
// Get returns whatever is on disk is not content-addressed, it is a cache with
// a long filename: the whole reason a task's 4 GB input can travel as 68 bytes
// through the coordinator is that the receiver can prove the bytes it got are
// the bytes the reference named.
func TestGetOfATamperedFileFails(t *testing.T) {
	dir := t.TempDir()
	s, err := object.Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	addr, _, err := s.PutBytes(t.Context(), []byte("the real payload"))
	if err != nil {
		t.Fatal(err)
	}
	// Overwrite the file in place, keeping its name — exactly what a corrupt
	// disk or a hostile peer with write access to the directory produces.
	path := filepath.Join(dir, addr[4:6], addr)
	if err := os.WriteFile(path, []byte("the fake payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	// The streaming reader must fail, and at the end rather than never: a
	// caller that reads to EOF has been told it has the whole object.
	rc, err := s.Get(t.Context(), addr)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, rc); !errors.Is(err, object.ErrMismatch) {
		t.Fatalf("streamed read of a tampered object = %v, want ErrMismatch", err)
	}
	rc.Close()
	// Reading it also unlinked it: a store with no bus behind it cannot heal,
	// so all it can do is stop answering with bytes it has proved are wrong.
	// The next read is a miss rather than a second ErrMismatch.
	if s.Has(addr) {
		t.Fatal("a file that failed verification is still in the CAS; Get will keep serving it")
	}
	if err := os.WriteFile(path, []byte("the fake payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetBytes(t.Context(), addr); !errors.Is(err, object.ErrMismatch) {
		t.Fatalf("GetBytes of a tampered object = %v, want ErrMismatch", err)
	}
}

// Verification happens at EOF, so another writer can repair a name between
// opening the corrupt inode and discovering that it is corrupt. Forgetting by
// pathname in that window would unlink the new good object instead of the fd
// we actually verified.
func TestCorruptVerificationNeverUnlinksAReplacement(t *testing.T) {
	dir := t.TempDir()
	s, err := object.Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	good := []byte("the good replacement")
	addr, _, err := s.PutBytes(t.Context(), good)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, addr[4:6], addr)
	if err := os.WriteFile(path, []byte("corrupt bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	rc, err := s.Get(t.Context(), addr) // captures the corrupt inode
	if err != nil {
		t.Fatal(err)
	}
	tmp := path + ".replacement"
	if err := os.WriteFile(tmp, good, 0o600); err != nil {
		rc.Close()
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		rc.Close()
		t.Fatal(err)
	}
	if _, err := io.ReadAll(rc); !errors.Is(err, object.ErrMismatch) {
		rc.Close()
		t.Fatalf("read stale corrupt fd = %v, want ErrMismatch", err)
	}
	if err := rc.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetBytes(t.Context(), addr)
	if err != nil {
		t.Fatalf("replacement was removed by corrupt verification: %v", err)
	}
	if !bytes.Equal(got, good) {
		t.Fatalf("replacement = %q, want %q", got, good)
	}
}

// The same corruption on a node that has a bus behind it. This is the case that
// actually happens — a worker's cache of an object the object store still holds
// — and it used to be terminal: Get answers out of the local directory whenever
// the file is there, so the good copy one hop away was unreachable forever,
// Has() went on advertising the address, and §8's locality term then *preferred*
// the one node that could not serve it. Every task routed to it failed with a
// non-retryable SCHEMA_MISMATCH (worker.ObjectFetchError), which is a permanent
// wrong answer produced by a cache.
func TestACorruptCachedObjectHealsFromTheBus(t *testing.T) {
	b := inproc.New()
	dir := t.TempDir()
	src, err := object.Open(t.TempDir(), b)
	if err != nil {
		t.Fatal(err)
	}
	dst, err := object.Open(dir, b)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("the real payload")
	addr, _, err := src.PutBytes(t.Context(), payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dst.GetBytes(t.Context(), addr); err != nil {
		t.Fatal(err)
	}
	// Rot in dst's cache, under the right name and the same length, which is
	// what silent corruption looks like.
	if err := os.WriteFile(filepath.Join(dir, addr[4:6], addr), []byte("the fake payload"), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := dst.GetBytes(t.Context(), addr)
	if err != nil {
		t.Fatalf("GetBytes over a corrupt cache = %v, want the object store's copy", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("GetBytes returned %q, want %q", got, payload)
	}
}

// A peer that answers with bytes that are not the ones asked for must not leave
// them in the CAS. The fetch path used to write whatever arrived under the
// address it wanted and only then compare, so one bad answer poisoned the cache
// permanently — a store that had never held the object now reads as if it did.
func TestBytesServedUnderTheWrongAddressAreNotCached(t *testing.T) {
	b := inproc.New()
	dir := t.TempDir()
	s, err := object.Open(dir, b)
	if err != nil {
		t.Fatal(err)
	}
	// The object store holds the wrong bytes under this name. Nothing in §11
	// stops that: PutObject takes the name from its caller, so one buggy or
	// hostile publisher is enough.
	addr := object.Address([]byte("the real payload"))
	if err := b.PutObject(t.Context(), addr, strings.NewReader("not the payload")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetBytes(t.Context(), addr); !errors.Is(err, object.ErrMismatch) {
		t.Fatalf("GetBytes from a lying peer = %v, want ErrMismatch", err)
	}
	if s.Has(addr) {
		t.Fatal("the wrong bytes were cached under the address they are not; every later " +
			"read of this object on this node returns them")
	}
	// And not under their own address either. A fetch is not a Put: nobody
	// asked this node to hold "not the payload", so writing it means one bad
	// answer per bogus reference accumulates in a directory nothing evicts,
	// and Hashes() — the advert's locality summary — starts offering it.
	if held, err := s.Hashes(); err != nil || len(held) != 0 {
		t.Fatalf("the CAS holds %v after a failed fetch (err %v), want nothing", held, err)
	}
}

// TestGetFallsBackToTheBusAndCaches is §11's transfer rule: local CAS first,
// then the bus. The second node never saw the object put, which is the whole
// point — the coordinator handed it 68 bytes of reference and it has to be able
// to turn that into the payload on its own.
func TestGetFallsBackToTheBusAndCaches(t *testing.T) {
	b := inproc.New()
	src, err := object.Open(t.TempDir(), b)
	if err != nil {
		t.Fatal(err)
	}
	dst, err := object.Open(t.TempDir(), b)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("x"), 200_000)
	addr, _, err := src.PutBytes(t.Context(), payload)
	if err != nil {
		t.Fatal(err)
	}
	if dst.Has(addr) {
		t.Fatal("the second store already has it; the test proves nothing")
	}
	got, err := dst.GetBytes(t.Context(), addr)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("the bus served different bytes")
	}
	// Cached locally, so the second read costs no transfer. §11 calls the
	// local CAS the cache in front of the object store; without this it is
	// only a staging directory.
	if !dst.Has(addr) {
		t.Fatal("a fetched object was not cached locally")
	}
}

func TestGetOfAnUnknownObject(t *testing.T) {
	s, err := object.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetBytes(t.Context(), object.Address([]byte("never stored"))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Get of an unknown address = %v, want os.ErrNotExist", err)
	}
	if _, err := s.GetBytes(t.Context(), "not-an-address"); err == nil {
		t.Fatal("Get of a non-address must not reach the filesystem at all")
	}
}

// TestBloomAnswersForWhatIsHeld is the locality summary §11 puts in the advert.
// It is allowed to say "probably yes" about an object a node does not have —
// that costs one fetch — but it must never say "no" about one it does, because
// §8 scores with it and a false negative is a task placed away from its inputs.
func TestBloomAnswersForWhatIsHeld(t *testing.T) {
	s, err := object.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var held []string
	for i := range 200 {
		a, _, err := s.PutBytes(t.Context(), []byte{byte(i), byte(i >> 8), 'h'})
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, a)
	}
	names, err := s.Hashes()
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != len(held) {
		t.Fatalf("Hashes listed %d objects, %d were written", len(names), len(held))
	}
	filter := object.Bloom(names)
	if len(filter) != object.BloomBytes {
		t.Fatalf("filter is %d bytes, want %d", len(filter), object.BloomBytes)
	}
	for _, a := range held {
		if !object.BloomHas(filter, a) {
			t.Fatalf("bloom said no about %s, which is held; a false negative misplaces work", a)
		}
	}
	var fp int
	const absent = 2000
	for i := range absent {
		a := object.Address([]byte{byte(i), byte(i >> 8), 'a'})
		if object.BloomHas(filter, a) {
			fp++
		}
	}
	// 200 addresses in 8192 bits with k=4 is well under 1 %; 5 % is the alarm
	// threshold for "the geometry changed", not a tuning target.
	if fp*20 > absent {
		t.Fatalf("%d/%d false positives; the filter is not discriminating", fp, absent)
	}
	// A summary of a different size is not readable as ours.
	if object.BloomHas(make([]byte, 16), held[0]) {
		t.Fatal("a wrong-length filter must answer no, not guess at a geometry")
	}
}
