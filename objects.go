package fabric

import (
	"context"
	"io"
	"os"
	"path/filepath"

	"github.com/phenomenon0/fabric/object"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

// DefaultObjectDir is where a Config with no Objects path puts its CAS. Every
// node needs one (§4), and a fabric that refused to open without a path
// configured would make the 40-line day-one program in §15.1 a 41-line one for
// a directory whose location nobody has an opinion about.
//
// Shared per machine and not per process, because the store is content
// addressed: two fabrics on one desk pointing at the same directory is a cache
// hit, not a collision.
//
// ponytail: nothing evicts from it. §11 names no retention rule; when the
// directory needs bounding it wants a size-capped LRU sweep, not a per-Fabric
// directory that loses the sharing.
func DefaultObjectDir() string { return filepath.Join(os.TempDir(), "fabric", "objects") }

// Put writes bulk data into the content-addressed store and returns the
// reference that stands in for it everywhere else (§4, §11). The bytes go to
// the local CAS and onto the bus's object store, so a task placed on another
// node can Get them.
func Put(ctx context.Context, f *Fabric, r io.Reader, schema string) (ObjectRef, error) {
	hash, size, err := f.obj.Put(ctx, r)
	if err != nil {
		return ObjectRef{}, err
	}
	return ObjectRef{Hash: hash, Size: size, Schema: schema}, nil
}

// Get opens an object, verifying its content against its address as it is read
// (§11). Local CAS first, then the bus.
func Get(ctx context.Context, f *Fabric, ref ObjectRef) (io.ReadCloser, error) {
	return f.obj.Get(ctx, ref.Hash)
}

// spill is §11's rule in one place: a payload over 64 KiB is written to the CAS
// and travels as a reference. Both halves of every Envelope this package sends
// go through here, so "the coordinator stores at most 64 KiB per task row" is a
// property of the code rather than a rule each call site has to remember.
func (f *Fabric) spill(ctx context.Context, payload []byte) (inline []byte, ref string, err error) {
	if len(payload) <= object.MaxInline {
		return payload, "", nil
	}
	hash, _, err := f.obj.PutBytes(ctx, payload)
	if err != nil {
		return nil, "", err
	}
	return nil, hash, nil
}

// unspill is the other end: the bytes an envelope names, fetched and verified,
// or the bytes it carried.
func (f *Fabric) unspill(ctx context.Context, inline []byte, ref string) ([]byte, error) {
	if ref == "" {
		return inline, nil
	}
	b, err := f.obj.GetBytes(ctx, ref)
	if err != nil {
		return nil, &Error{
			Code: ErrSchemaMismatch.Code, Retryable: true,
			Message: "fetching " + ref + ": " + err.Error(),
			Hint:    "the reference names bytes this node could not obtain or could not verify",
		}
	}
	return b, nil
}

// envelope wraps a Command's request so it can carry a payload_ref. §10 gives
// every one of the five semantics an Envelope; the command lane had been
// sending bare payload bytes, which left §11's spill rule nowhere to write.
func (f *Fabric) envelope(ctx context.Context, kind fabricv0.Kind, cap string, in []byte) (*fabricv0.Envelope, error) {
	payload, ref, err := f.spill(ctx, in)
	if err != nil {
		return nil, err
	}
	return &fabricv0.Envelope{
		// The id is what a streaming capability names its stream after
		// (worker.CallID); on the task lane the task id plays that part.
		Id:   store.NewID(f.cfg.Now()),
		Kind: kind, Capability: cap, Payload: payload, PayloadRef: ref,
		Caller: f.w.ID(),
	}, nil
}
