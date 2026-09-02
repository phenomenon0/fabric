package object_test

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
	for _, bad := range []string{"", "1220", strings.Repeat("z", 68), "../../etc/passwd",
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
	if _, err := s.GetBytes(t.Context(), addr); !errors.Is(err, object.ErrMismatch) {
		t.Fatalf("GetBytes of a tampered object = %v, want ErrMismatch", err)
	}
	// The streaming reader must fail too, and at the end rather than never:
	// a caller that reads to EOF has been told it has the whole object.
	rc, err := s.Get(t.Context(), addr)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	if _, err := io.Copy(io.Discard, rc); !errors.Is(err, object.ErrMismatch) {
		t.Fatalf("streamed read of a tampered object = %v, want ErrMismatch", err)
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
