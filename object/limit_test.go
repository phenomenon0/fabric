package object

import (
	"bytes"
	"errors"
	"testing"
)

// GetBytes is what unspill calls, and unspill is reached from a payload_ref on
// an Envelope any peer can write. An address proves what the bytes are, not how
// many there are, and §10's frozen Envelope has nowhere to carry the expected
// size — so without a ceiling here a 68-byte message names a multi-gigabyte
// object and OOMs every worker that decodes it. Until §9.4's principal auth
// lands, that is an unauthenticated remote kill.
//
// The error is not retryable in any caller's hands: re-fetching cannot make an
// object smaller. Streaming callers use Get and are deliberately not bounded —
// §17 row 3's 4 GB input is meant to be read a chunk at a time.
func TestGetBytesRefusesAnObjectTooBigToBeAMessage(t *testing.T) {
	restore := maxBytes
	maxBytes = 32
	t.Cleanup(func() { maxBytes = restore })

	s, err := Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()

	// Exactly at the ceiling still reads, and still verifies: the limit reader
	// is given one byte of slack so a legal object reaches EOF, which is where
	// the address check happens.
	fits := bytes.Repeat([]byte("f"), int(maxBytes))
	addr, _, err := s.PutBytes(ctx, fits)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.GetBytes(ctx, addr)
	if err != nil {
		t.Fatalf("an object exactly at the ceiling: %v", err)
	}
	if !bytes.Equal(got, fits) {
		t.Fatalf("read %d bytes, want %d", len(got), len(fits))
	}

	over, _, err := s.PutBytes(ctx, bytes.Repeat([]byte("o"), int(maxBytes)+1))
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.GetBytes(ctx, over)
	if err == nil {
		t.Fatalf("GetBytes read %d bytes past the ceiling into memory", len(b))
	}
	if !errors.Is(err, ErrTooLarge) {
		t.Fatalf("GetBytes = %v, want ErrTooLarge (callers turn it into a permanent code)", err)
	}
	// Get is the streaming half and is not bounded: the ceiling is about
	// holding a whole object in one buffer, not about the object existing.
	rc, err := s.Get(ctx, over)
	if err != nil {
		t.Fatalf("Get of the same object: %v", err)
	}
	defer rc.Close()
	if _, err := rc.Read(make([]byte, 1)); err != nil {
		t.Fatalf("streaming read: %v", err)
	}
}
