// Package transitionlog stores the ordered authority for a cell's state machine.
// SQLite projections and callers must apply a receipt before acknowledging the
// corresponding operation. The log never executes a transition's opaque batch.
package transitionlog

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
)

const Version uint32 = 1

type Kind string

const (
	KindTerm       Kind = "term"
	KindTransition Kind = "transition"
)

var (
	ErrConflict        = errors.New("transitionlog: sequence conflict")
	ErrFenced          = errors.New("transitionlog: superseded term")
	ErrCommandConflict = errors.New("transitionlog: command ID reused with different contents")
	ErrNotFound        = errors.New("transitionlog: command not found")
	ErrUnsafeConfig    = errors.New("transitionlog: unsafe configuration")
	ErrNotReady        = errors.New("transitionlog: quorum not ready")
	ErrCorrupt         = errors.New("transitionlog: corrupt journal")
	ErrInvalidRecord   = errors.New("transitionlog: invalid record")
	// ErrAmbiguous means Append cannot determine whether the command committed.
	// Resolve the SAME CommandID or retry the identical record. Never rebase it.
	ErrAmbiguous = errors.New("transitionlog: append outcome unknown")
	// ErrJournalTrimmed means a read asked for an absolute sequence that
	// predates the journal's retained prefix (the prefix was trimmed after a
	// verified checkpoint). Callers must not treat the read as empty or clamp
	// silently: the sequences before FirstSeq no longer exist, and a projection
	// that needs them must be recovered from a checkpoint at or after the trim
	// point, not by replay.
	ErrJournalTrimmed = errors.New("transitionlog: sequence predates retained journal prefix")
)

// Record contains every input to deterministic replay. Callers supply generated
// IDs, chosen timestamps and decisions inside Batch; replay must not regenerate
// them. A term record is the takeover barrier, with a null Batch.
type Record struct {
	Version          uint32          `json:"version"`
	CommandID        string          `json:"command_id"`
	Term             uint64          `json:"term"`
	ExpectedSequence uint64          `json:"expected_sequence"`
	Kind             Kind            `json:"kind"`
	Batch            json.RawMessage `json:"batch"`
}

type Receipt struct {
	Sequence  uint64 `json:"sequence"`
	Term      uint64 `json:"term"`
	CommandID string `json:"command_id"`
	Digest    string `json:"digest"`
}

type Entry struct {
	Record  Record  `json:"record"`
	Receipt Receipt `json:"receipt"`
}

type Head struct {
	Sequence uint64
	Term     uint64
}

// Log is an append-only journal. Read starts at fromSequence (inclusive), with
// zero meaning the beginning. Results are bounded by limit (1..MaxReadLimit).
// Resolve is permanent for the retained journal, not a timed deduplication
// window. A successful duplicate Append returns the original receipt.
type Log interface {
	Append(context.Context, Record) (Receipt, error)
	Read(context.Context, uint64, int) ([]Entry, error)
	Head(context.Context) (Head, error)
	Resolve(context.Context, string) (Entry, error)
}

const MaxReadLimit = 4096

// CanonicalRecord validates and normalizes JSON object ordering/whitespace.
// JSON numbers retain their lexical representation: 1 and 1.0 are deliberately
// different commands. The digest covers the COMPLETE record, including term
// and expected sequence, so an ambiguous append cannot be silently rebased.
func CanonicalRecord(r Record) (Record, []byte, string, error) {
	if r.Version != Version || r.CommandID == "" || len(r.CommandID) > 1024 || r.Term == 0 || r.ExpectedSequence == math.MaxUint64 {
		return Record{}, nil, "", ErrInvalidRecord
	}
	if r.Kind != KindTerm && r.Kind != KindTransition {
		return Record{}, nil, "", fmt.Errorf("%w: unknown kind %q", ErrInvalidRecord, r.Kind)
	}
	if r.Kind == KindTerm && len(r.Batch) == 0 {
		r.Batch = json.RawMessage("null")
	}
	var batch any
	dec := json.NewDecoder(bytes.NewReader(r.Batch))
	dec.UseNumber()
	if err := dec.Decode(&batch); err != nil {
		return Record{}, nil, "", fmt.Errorf("%w: batch: %v", ErrInvalidRecord, err)
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return Record{}, nil, "", fmt.Errorf("%w: batch contains trailing data", ErrInvalidRecord)
	}
	if r.Kind == KindTerm && batch != nil {
		return Record{}, nil, "", fmt.Errorf("%w: term barrier batch must be null", ErrInvalidRecord)
	}
	var err error
	r.Batch, err = json.Marshal(batch)
	if err != nil {
		return Record{}, nil, "", err
	}
	b, err := json.Marshal(r)
	if err != nil {
		return Record{}, nil, "", err
	}
	hash := sha256.Sum256(b)
	return r, b, hex.EncodeToString(hash[:]), nil
}

func checkAppend(h Head, r Record) error {
	// Check term before sequence so refreshing an old writer's sequence can
	// never authorize it after a takeover barrier.
	if r.Kind == KindTerm {
		if r.Term <= h.Term {
			return ErrFenced
		}
	} else if h.Term == 0 || r.Term != h.Term {
		return ErrFenced
	}
	if r.ExpectedSequence != h.Sequence {
		return ErrConflict
	}
	return nil
}

func receipt(r Record, sequence uint64, digest string) Receipt {
	return Receipt{Sequence: sequence, Term: r.Term, CommandID: r.CommandID, Digest: digest}
}

func checkLimit(limit int) error {
	if limit < 1 || limit > MaxReadLimit {
		return fmt.Errorf("%w: read limit must be 1..%d", ErrInvalidRecord, MaxReadLimit)
	}
	return nil
}

func clone(e Entry) Entry {
	e.Record.Batch = append(json.RawMessage(nil), e.Record.Batch...)
	return e
}
