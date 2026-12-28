package fabric

import (
	"context"
	"io"
	"os"
	"path/filepath"

	"github.com/phenomenon0/fabric/internal/telemetry"
	"github.com/phenomenon0/fabric/object"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

// DefaultObjectDir is where a Config with no Objects path puts its CAS. Every
// node needs one (§4), and a fabric that refused to open without a path
// configured would make the 40-line day-one program in §15.1 a 41-line one for
// a directory whose location nobody has an opinion about.
//
// **The durability of a spilled payload is the durability of this directory.**
// A task row is durability class A (§5.2) and a spilled request_ref is a
// pointer into here, so with a coordinator store configured the CAS goes beside
// it: a task that outlives a restart can still read its own input, which
// §13.1's "a lost completion re-runs if idempotent" depends on. Only a node
// with no store of its own — a pure worker — falls back to the user's cache
// directory, where the copy is a cache of bytes the bus also holds.
//
// Not os.TempDir(): that path is shared with every other account on the
// machine, and Has() is the input to the advert's locality bloom without
// verifying the file it stats.
//
// Shared per machine and not per process, because the store is content
// addressed: two fabrics on one desk pointing at the same directory is a cache
// hit, not a collision.
//
// ponytail: nothing evicts from it. §11 names no retention rule; when the
// directory needs bounding it wants a size-capped LRU sweep, not a per-Fabric
// directory that loses the sharing.
func DefaultObjectDir(store string) string {
	if store != "" {
		return filepath.Join(filepath.Dir(store), "objects")
	}
	if cache, err := os.UserCacheDir(); err == nil {
		return filepath.Join(cache, "fabric", "objects")
	}
	return filepath.Join(os.TempDir(), "fabric", "objects")
}

// Put writes bulk data into the content-addressed store and returns the
// reference that stands in for it everywhere else (§4, §11). The bytes go to
// the local CAS and onto the bus's object store, so a task placed on another
// node can Get them.
func Put(ctx context.Context, f *Fabric, r io.Reader, schema string) (ObjectRef, error) {
	hash, size, err := f.obj.Put(ctx, r)
	if err != nil {
		return ObjectRef{}, objectError("", err)
	}
	return ObjectRef{Hash: hash, Size: size, Schema: schema}, nil
}

// Get opens an object, verifying its content against its address as it is read
// (§11). Local CAS first, then the bus.
func Get(ctx context.Context, f *Fabric, ref ObjectRef) (io.ReadCloser, error) {
	if !object.Valid(ref.Hash) {
		return nil, &Error{
			Code:      ErrSchemaMismatch.Code,
			Message:   "fabric: malformed object reference hash",
			Field:     "hash",
			Retryable: false,
		}
	}
	rc, err := f.obj.Get(ctx, ref.Hash)
	if err != nil {
		// Coded, like the unspill path below. §4.2 is what a caller branches
		// on, and a Get of an object no store has was returning a bare
		// os.ErrNotExist wrapper — an error that matches none of the thirteen.
		return nil, objectError(ref.Hash, err)
	}
	return rc, nil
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
		return nil, objectError(ref, err)
	}
	return b, nil
}

// objectError names an object fetch failure in §4.2's vocabulary: content that
// is not what its address says is SCHEMA_MISMATCH and not retryable, an object
// no store has is NOT_FOUND, and anything else is the transport.
//
// The switch itself lives in worker, in wire form, because the worker classifies
// the same failures on the same object store and two copies of one mapping is
// two places for §4.2's vocabulary to drift.
func objectError(ref string, err error) error {
	return ErrorFromProto(worker.ObjectFetchError(ref, err))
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
		Caller: f.commandCaller(),
		// §10: the command lane's send half of the propagator. A Do is
		// synchronous, so the caller's span is still open while the handler
		// runs on the other node — joining it is the whole point.
		Trace: telemetry.Inject(ctx),
	}, nil
}

// commandCaller identifies the principal that originated a Command. Most
// Fabrics are workers, where the per-boot worker id is the truthful identity.
// fabricd's Attach surface deliberately has no worker, however: it is the
// stable coordinator principal using the Command lane on behalf of its
// authenticated control surface, not an imaginary worker. Keeping that
// identity stable also makes command audit/trace consumers distinguish it from
// a worker restart.
func (f *Fabric) commandCaller() string {
	if f.w != nil {
		return f.w.ID()
	}
	return "user:coordinator"
}
