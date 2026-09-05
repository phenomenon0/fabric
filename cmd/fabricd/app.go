package main

// app.go is the exported entry surface of the fabricd daemon.
//
// main() delegates here (Run), and the recovery tests drive the same
// coordinator machinery programmatically against temporary directories through
// the two helpers below. The helpers exist because the crash windows Phase 2
// must prove (grand-plan §5 Phase 2, "Crash before append, after
// append/before acknowledgment, and before local SQLite commit") sit between
// journal append and acknowledgment inside store's synchronous commit path: a
// running fabricd process cannot be stopped at exactly that instruction, so
// the tests reproduce serve()'s protected-mode wiring at this seam — the same
// bus → transition log → term barrier → store.OpenJournal sequence serve()
// runs — and inject faults into the transitionlog.Log boundary instead of
// killing a process. The seam is labeled in the Phase 2 evidence; serve()
// itself is unchanged and remains the production path.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"sync"

	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/transitionlog"
)

// Run is the exported fabricd entrypoint that main() delegates to. It blocks
// until ctx is cancelled or leadership is lost, exactly as serve() did when
// main called it directly; keeping the daemon body in serve() means every
// existing config-level test (journal_config_test.go, main_test.go,
// journal_lifecycle_test.go) exercises the identical code path it always did.
//
// stop is the signal-context stop function main owns (it is what turns a lost
// lease into a process exit a supervisor can see); tests pass their own cancel.
func Run(ctx context.Context, stop func(), cfg config, log *slog.Logger) error {
	return serve(ctx, stop, cfg, log)
}

// OpenProtectedStore reproduces the -journal wiring serve() runs between
// winning the coordinator lease and opening the SQLite projection
// (main.go serve()): open (or reuse) the cell's transition log, establish the
// term barrier that makes term authoritative, then open the store over it.
//
// It is the seam the recovery_e2e tests drive when an operation has to be
// acknowledged by the store — journal append plus local projection commit —
// while a fault is injected between the two, which a running fabricd cannot
// express without crashing the process at a chosen instruction. term is the
// coordinator epoch the caller believes it won (serve() stamps its lease epoch
// onto every record); provision/syncAttested/importGenesis map to serve()'s
// -journal-provision / -journal-sync-always-attested / -journal-import flags.
//
// checkpointDir wires the store CheckpointEngine's verified-checkpoint
// recovery (store/checkpoint_recovery.go) into this boot path. When it is
// non-empty AND db does not exist yet (the projection is gone and must be
// rebuilt), recovery first tries to materialize the newest retained checkpoint
// that verifies against its own parts and this journal, then lets the existing
// OpenJournal path replay the journal suffix after the checkpoint's applied
// sequence — the "verified checkpoint plus journal suffix" path. Semantics,
// which follow the engine exactly:
//
//   - no usable retained checkpoint (ErrNoCheckpoint) falls back to the
//     unchanged full-genesis/suffix replay below, so an empty checkpoint root
//     is byte-for-byte today's behavior;
//   - a corrupt newest checkpoint falls back to the next valid retained one;
//     if none verifies, recovery fails closed and this open fails;
//   - a checkpoint that conflicts with this journal (foreign identity,
//     schema, applied receipt or term) or lies beyond the journal head fails
//     closed;
//   - recovery is only ever attempted onto a target that does not exist — an
//     existing database is never overwritten, and a projection that already
//     exists reopens through OpenJournal below, where the protected-store
//     preflight (wrong journal / schema mismatch) stays authoritative.
//
// Checkpoints are not built here: building is a quiesced, operator-invoked
// step (engine.Build against the live journal-backed store, e.g. before a
// planned shutdown); this seam consumes what an operator built. log and
// verify substitute the journal and the artifact verifier when non-nil (nil
// means the bus's own OpenTransitionLog and ArtifactVerifier). A term older
// than the journal head is refused by the store with transitionlog.ErrFenced
// — the stale-writer case — and an append is only issued when head.Term <
// term so a retry of a failed open within the same term does not duplicate the
// barrier.
func OpenProtectedStore(ctx context.Context, b *natsbus.Bus, cell, db string, term uint64, provision, syncAttested, importGenesis bool, checkpointDir string, log transitionlog.Log, verify func(context.Context, []string) error) (*store.Store, error) {
	if term == 0 {
		return nil, errors.New("fabricd: protected recovery requires a nonzero term")
	}
	jl := log
	if jl == nil {
		var err error
		jl, err = b.OpenTransitionLog(ctx, transitionlog.Config{
			Stream:        "FABRIC_JOURNAL_" + cell,
			SubjectPrefix: "fabric." + cell + ".journal",
			Provision:     provision,
			// The attestation is the coordinator's own deployment claim
			// (transitionlog.Config doc): the embedded test cluster runs with
			// SyncAlways, so the caller asserts it exactly as serve() does
			// under -journal-sync-always-attested.
			SyncAlwaysAttested: syncAttested,
		})
		if err != nil {
			return nil, err
		}
	}
	head, err := jl.Head(ctx)
	if err != nil {
		return nil, err
	}
	if head.Term < term {
		if _, err = jl.Append(ctx, transitionlog.Record{
			Version:          transitionlog.Version,
			CommandID:        "term:" + cell + ":" + strconv.FormatUint(term, 10),
			Term:             term,
			ExpectedSequence: head.Sequence,
			Kind:             transitionlog.KindTerm,
		}); err != nil {
			return nil, err
		}
	}
	if verify == nil {
		verify = b.ArtifactVerifier()
	}
	cfg := store.JournalConfig{
		Log:             jl,
		Term:            term,
		Import:          importGenesis,
		VerifyArtifacts: verify,
	}
	if checkpointDir != "" {
		engine, err := store.NewCheckpointEngine(checkpointDir, store.CheckpointOptions{VerifyArtifacts: verify})
		if err != nil {
			return nil, err
		}
		if targetIsFresh(db) {
			st, err := engine.RecoverToStore(ctx, db, cfg)
			switch {
			case err == nil:
				return st, nil
			case errors.Is(err, store.ErrNoCheckpoint):
				// No usable retained checkpoint: fall through to the unchanged
				// full replay path below.
			default:
				// A corrupt, conflicting or ahead checkpoint fails closed: a
				// verified checkpoint plus suffix is the only way committed
				// work is skipped, so recovery never silently ignores it.
				return nil, err
			}
		}
	}
	return store.OpenJournal(ctx, db, cfg)
}

// targetIsFresh reports whether db is absent on disk — the only state a
// checkpoint (or a full replay) may materialize onto. ":memory:" never
// materializes from a checkpoint: a checkpoint is files on disk.
func targetIsFresh(db string) bool {
	if db == ":memory:" {
		return false
	}
	_, err := os.Stat(db)
	return errors.Is(err, os.ErrNotExist)
}

// JournalFault decorates a transitionlog.Log so a recovery test can open a
// real fault window at the append/acknowledgment boundary. Every hook fires at
// most once and is consumed by the append that triggers it, so the log is
// otherwise a transparent pass-through to Inner (a live NATS journal).
//
// The three windows map to grand-plan §5 Phase 2's crash list:
//   - ArmFailBefore  — the append never reaches the log (crash before append);
//     the store returns the error and nothing becomes durable.
//   - ArmDropAck     — the record commits to Inner, then Append returns
//     transitionlog.ErrAmbiguous: an append that committed remotely but whose
//     acknowledgment was lost (crash between append and acknowledgment). The
//     store resolves the identical command ID through Inner and commits.
//   - ArmPoisonReceipt — the record commits to Inner, then Append returns a
//     receipt that cannot match the committed record: a corrupted
//     acknowledgment. The store refuses the write, poisons itself
//     (Durability().WriteStopped), and must be closed and reopened; reopening
//     replays the committed record onto the projection (crash between append
//     and local SQLite commit).
type JournalFault struct {
	Inner transitionlog.Log

	mu            sync.Mutex
	failBefore    error
	dropAck       bool
	poisonReceipt bool
}

var _ transitionlog.Log = (*JournalFault)(nil)

// ArmFailBefore arms one append to fail before it reaches Inner.
func (f *JournalFault) ArmFailBefore(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failBefore = err
}

// ArmDropAck arms one append to commit to Inner and then report ErrAmbiguous.
func (f *JournalFault) ArmDropAck() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dropAck = true
}

// ArmPoisonReceipt arms one append to commit to Inner and then return a
// receipt whose digest cannot match the committed record.
func (f *JournalFault) ArmPoisonReceipt() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.poisonReceipt = true
}

// Disarm clears every armed hook.
func (f *JournalFault) Disarm() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failBefore, f.dropAck, f.poisonReceipt = nil, false, false
}

// consume returns the armed hook for the next append, clearing it.
func (f *JournalFault) consume() (err error, dropAck, poison bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	err, dropAck, poison = f.failBefore, f.dropAck, f.poisonReceipt
	f.failBefore, f.dropAck, f.poisonReceipt = nil, false, false
	return
}

func (f *JournalFault) Append(ctx context.Context, r transitionlog.Record) (transitionlog.Receipt, error) {
	fail, dropAck, poison := f.consume()
	if fail != nil {
		return transitionlog.Receipt{}, fail
	}
	receipt, err := f.Inner.Append(ctx, r)
	if err != nil {
		return receipt, err
	}
	if dropAck {
		return transitionlog.Receipt{}, transitionlog.ErrAmbiguous
	}
	if poison {
		// Real sequence and term, an impossible digest: the record committed,
		// but the acknowledgment the caller sees cannot be the one the log
		// produced (store/journal.go commitJournal's receipt check).
		bad := make([]byte, len(receipt.Digest))
		for i := range bad {
			bad[i] = '0'
		}
		return transitionlog.Receipt{Sequence: receipt.Sequence, Term: receipt.Term, CommandID: receipt.CommandID, Digest: string(bad)}, nil
	}
	return receipt, nil
}

func (f *JournalFault) Read(ctx context.Context, from uint64, limit int) ([]transitionlog.Entry, error) {
	return f.Inner.Read(ctx, from, limit)
}

func (f *JournalFault) Head(ctx context.Context) (transitionlog.Head, error) {
	return f.Inner.Head(ctx)
}

func (f *JournalFault) Resolve(ctx context.Context, commandID string) (transitionlog.Entry, error) {
	return f.Inner.Resolve(ctx, commandID)
}

// describe returns a one-line statement of the protected-mode seam for
// evidence logs. Exported so the recovery tests can record what they drove.
func describeProtected(cell, db string, term uint64, importGenesis bool) string {
	return fmt.Sprintf("protected recovery: cell=%s db=%s term=%d import=%t", cell, db, term, importGenesis)
}
