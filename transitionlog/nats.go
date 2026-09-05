package transitionlog

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode"

	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Config describes a dedicated journal stream. Provision only creates an
// absent stream; it never changes a preexisting stream's durability settings.
// Every hosting nats-server must use persistent storage and sync_interval:
// always. JetStream's stream API does NOT expose that server setting, so
// SyncAlwaysAttested is an explicit deployment attestation, not a measurement.
// Likewise, three distinct servers do not prove independent hosts or disks.
type Config struct {
	Stream             string
	SubjectPrefix      string
	Provision          bool
	SyncAlwaysAttested bool
	Placement          *jetstream.Placement
}

type Readiness struct {
	Replicas           int
	AvailableReplicas  int
	Leader             string
	SyncAlwaysAttested bool
}

// NATS uses normal (leader-served) stream gets, conditional quorum publishes,
// and permanent per-command subjects. It neither owns nor closes the caller's
// connection. Only trusted coordinator credentials may publish to this stream.
type NATS struct {
	js     jetstream.JetStream
	stream jetstream.Stream
	cfg    Config
	// Keep publication at an injectable transport boundary so tests can lose
	// its reply after a real quorum commit, without altering journal storage.
	publish func(context.Context, string, []byte, ...jetstream.PublishOpt) (*jetstream.PubAck, error)
	// info and getMsg are the same injectable seams for the read side: stream
	// metadata and per-sequence fetches. Tests model a journal whose prefix was
	// trimmed after a verified checkpoint (FirstSeq > 1) and concurrent
	// trim/read activity without touching a live cluster.
	info   func(context.Context) (*jetstream.StreamInfo, error)
	getMsg func(context.Context, uint64) (*jetstream.RawStreamMsg, error)
}

var _ Log = (*NATS)(nil)

func OpenNATS(ctx context.Context, nc *nats.Conn, cfg Config) (*NATS, error) {
	if nc == nil || !validName(cfg.Stream, false) || !validName(cfg.SubjectPrefix, true) || !cfg.SyncAlwaysAttested {
		return nil, fmt.Errorf("%w: require connection, stream, subject prefix and explicit sync-always attestation", ErrUnsafeConfig)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}
	s, err := js.Stream(ctx, cfg.Stream)
	if errors.Is(err, jetstream.ErrStreamNotFound) && cfg.Provision {
		s, err = js.CreateStream(ctx, streamConfig(cfg))
		// Another authorized provisioner may have won creation. Bind and
		// validate; never repair its configuration implicitly.
		if err != nil && ctx.Err() == nil {
			if existing, bindErr := js.Stream(ctx, cfg.Stream); bindErr == nil {
				s, err = existing, nil
			}
		}
	}
	if err != nil {
		return nil, err
	}
	n := &NATS{
		js:      js,
		stream:  s,
		cfg:     cfg,
		publish: js.Publish,
		info:    func(ctx context.Context) (*jetstream.StreamInfo, error) { return s.Info(ctx) },
		getMsg:  func(ctx context.Context, seq uint64) (*jetstream.RawStreamMsg, error) { return s.GetMsg(ctx, seq) },
	}
	if _, err := n.Readiness(ctx); err != nil {
		return nil, err
	}
	return n, nil
}

func validName(s string, dots bool) bool {
	if s == "" || strings.ContainsAny(s, "*>/\\") {
		return false
	}
	for _, r := range s {
		if unicode.IsSpace(r) || unicode.IsControl(r) || (!dots && r == '.') {
			return false
		}
	}
	return !strings.HasPrefix(s, ".") && !strings.HasSuffix(s, ".") && !strings.Contains(s, "..")
}

func streamConfig(cfg Config) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name: cfg.Stream, Subjects: []string{cfg.SubjectPrefix + ".>"},
		Storage: jetstream.FileStorage, Replicas: 3,
		Retention: jetstream.LimitsPolicy, Discard: jetstream.DiscardNew,
		MaxMsgs: -1, MaxBytes: -1, MaxMsgsPerSubject: -1,
		DenyDelete: true, DenyPurge: true, Placement: cfg.Placement,
		Metadata: map[string]string{"fabric.transitionlog.version": "1"},
	}
}

func (n *NATS) validateConfig(c jetstream.StreamConfig) error {
	if c.Name != n.cfg.Stream || len(c.Subjects) != 1 || c.Subjects[0] != n.cfg.SubjectPrefix+".>" ||
		c.Storage != jetstream.FileStorage || c.Replicas != 3 || c.Retention != jetstream.LimitsPolicy ||
		c.Discard != jetstream.DiscardNew || c.MaxAge != 0 || c.NoAck || !c.DenyDelete || !c.DenyPurge ||
		c.AllowRollup || c.AllowDirect || c.MirrorDirect || c.Sealed || c.Mirror != nil || len(c.Sources) != 0 ||
		c.SubjectTransform != nil || c.AllowMsgTTL || c.SubjectDeleteMarkerTTL != 0 ||
		c.AllowMsgCounter || c.AllowAtomicPublish || c.AllowMsgSchedules || c.FirstSeq > 1 ||
		c.Metadata["fabric.transitionlog.version"] != "1" {
		return fmt.Errorf("%w: stream %s must be an untransformed, append-only, acknowledged, three-replica file journal without expiry", ErrUnsafeConfig, n.cfg.Stream)
	}
	// Finite storage limits are safe with DiscardNew: capacity exhaustion must
	// reject NEW appends, never evict acknowledged history.
	return nil
}

// Readiness verifies exposed stream settings and a live majority. An API
// failure or absent majority fails closed. The server-side fsync setting and
// physical failure-domain placement remain separately attested by deployment.
func (n *NATS) Readiness(ctx context.Context) (Readiness, error) {
	i, err := n.info(ctx)
	if err != nil {
		return Readiness{}, fmt.Errorf("%w: %w", ErrNotReady, err)
	}
	if err := n.validateConfig(i.Config); err != nil {
		return Readiness{}, err
	}
	r := Readiness{Replicas: 3, SyncAlwaysAttested: n.cfg.SyncAlwaysAttested}
	if i.Cluster == nil || i.Cluster.Leader == "" || len(i.Cluster.Replicas) != 2 {
		return r, fmt.Errorf("%w: three distinct journal peers required", ErrNotReady)
	}
	r.Leader = i.Cluster.Leader
	r.AvailableReplicas = 1
	names := map[string]bool{r.Leader: true}
	for _, peer := range i.Cluster.Replicas {
		if peer == nil || peer.Name == "" || names[peer.Name] {
			return r, fmt.Errorf("%w: distinct peer identities required", ErrUnsafeConfig)
		}
		names[peer.Name] = true
		if peer.Current && !peer.Offline {
			r.AvailableReplicas++
		}
	}
	if r.AvailableReplicas < 2 {
		return r, ErrNotReady
	}
	return r, nil
}

// span returns the first and last retained sequence of the journal stream. The
// journal may have had its *prefix* trimmed after a verified checkpoint
// (FirstSeq > 1) — the retained span must then still be contiguous and
// hole-free, and every retained message keeps its original absolute sequence,
// which is what makes Receipt.Sequence authoritative after a trim. Internal
// holes or any deletion inside the retained span stay a corruption error.
func (n *NATS) span(ctx context.Context) (first, last uint64, err error) {
	i, err := n.info(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("%w: %w", ErrNotReady, err)
	}
	if err := n.validateConfig(i.Config); err != nil {
		return 0, 0, err
	}
	st := i.State
	if st.Msgs == 0 || st.LastSeq == 0 || st.FirstSeq == 0 {
		return 0, 0, nil
	}
	if st.FirstSeq > st.LastSeq {
		return 0, 0, fmt.Errorf("%w: journal state has inverted sequences", ErrCorrupt)
	}
	// Contiguity is the whole guarantee: Msgs must equal exactly the retained
	// span [FirstSeq, LastSeq] and no message inside it may be deleted. An
	// untrimmed journal therefore keeps the historical requirement Msgs==LastSeq.
	if st.Msgs != st.LastSeq-st.FirstSeq+1 || st.NumDeleted != 0 {
		return 0, 0, fmt.Errorf("%w: journal history has gaps", ErrCorrupt)
	}
	return st.FirstSeq, st.LastSeq, nil
}

func (n *NATS) subject(commandID string) string {
	h := sha256.Sum256([]byte(commandID))
	return n.cfg.SubjectPrefix + ".command." + hex.EncodeToString(h[:])
}

func (n *NATS) Append(ctx context.Context, r Record) (Receipt, error) {
	r, data, digest, err := CanonicalRecord(r)
	if err != nil {
		return Receipt{}, err
	}
	if _, err := n.Readiness(ctx); err != nil {
		return Receipt{}, err
	}
	if existing, err := n.Resolve(ctx, r.CommandID); err == nil {
		return matchCommand(existing, digest)
	} else if !errors.Is(err, ErrNotFound) {
		return Receipt{}, err
	}
	h, err := n.Head(ctx)
	if err != nil {
		return Receipt{}, err
	}
	if err := checkAppend(h, r); err != nil {
		return Receipt{}, err
	}
	// Both predicates are checked atomically by the stream leader. The first
	// orders every transition against takeover. The second forbids reusing a
	// command ID even when concurrent callers supply different expected heads.
	ack, err := n.publish(ctx, n.subject(r.CommandID), data,
		jetstream.WithExpectStream(n.cfg.Stream),
		jetstream.WithExpectLastSequence(r.ExpectedSequence),
		jetstream.WithExpectLastSequencePerSubject(0))
	if err == nil {
		if ack.Stream != n.cfg.Stream || ack.Sequence != r.ExpectedSequence+1 || ack.Duplicate {
			return Receipt{}, fmt.Errorf("%w: unexpected publish receipt", ErrCorrupt)
		}
		return receipt(r, ack.Sequence, digest), nil
	}
	// A timeout may mean the write committed. Resolve while the caller's
	// context permits, otherwise return an explicit ambiguous outcome. Never
	// advance ExpectedSequence or issue a new command ID here.
	if existing, resolveErr := n.Resolve(ctx, r.CommandID); resolveErr == nil {
		return matchCommand(existing, digest)
	}
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence {
		return Receipt{}, fmt.Errorf("%w: %w", ErrConflict, err)
	}
	return Receipt{}, fmt.Errorf("%w: command %q: %w", ErrAmbiguous, r.CommandID, err)
}

func matchCommand(e Entry, digest string) (Receipt, error) {
	if e.Receipt.Digest != digest {
		return Receipt{}, ErrCommandConflict
	}
	return e.Receipt, nil
}

func (n *NATS) decode(msg *jetstream.RawStreamMsg) (Entry, error) {
	var r Record
	if err := json.Unmarshal(msg.Data, &r); err != nil {
		return Entry{}, fmt.Errorf("%w: sequence %d: %v", ErrCorrupt, msg.Sequence, err)
	}
	r, canonical, digest, err := CanonicalRecord(r)
	if err != nil || !bytes.Equal(canonical, msg.Data) || r.ExpectedSequence+1 != msg.Sequence || msg.Subject != n.subject(r.CommandID) {
		return Entry{}, fmt.Errorf("%w: invalid record at sequence %d", ErrCorrupt, msg.Sequence)
	}
	return Entry{Record: r, Receipt: receipt(r, msg.Sequence, digest)}, nil
}

func (n *NATS) Resolve(ctx context.Context, commandID string) (Entry, error) {
	msg, err := n.stream.GetLastMsgForSubject(ctx, n.subject(commandID))
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return Entry{}, ErrNotFound
	}
	if err != nil {
		return Entry{}, err
	}
	e, err := n.decode(msg)
	if err == nil && e.Record.CommandID != commandID {
		return Entry{}, ErrCorrupt
	}
	return e, err
}

func (n *NATS) Head(ctx context.Context) (Head, error) {
	_, last, err := n.span(ctx)
	if err != nil {
		return Head{}, err
	}
	if last == 0 {
		return Head{}, nil
	}
	msg, err := n.getMsg(ctx, last)
	if err != nil {
		return Head{}, err
	}
	e, err := n.decode(msg)
	if err != nil {
		return Head{}, err
	}
	return Head{Sequence: e.Receipt.Sequence, Term: e.Receipt.Term}, nil
}

// Read returns retained entries with absolute sequence >= from, up to limit.
// Entries keep the journal sequence they were published with, so after a
// verified prefix trim an exact read that starts before the retained window
// fails with ErrJournalTrimmed instead of silently clamping: the requested
// sequences no longer exist, and the caller (the SQLite replay, which checks
// that the first returned receipt matches its expected next sequence) must
// learn about the trim rather than skip committed-looking work. A read from
// 0 — "from the beginning" — means "as much history as is retained" and
// returns the retained span starting at FirstSeq.
func (n *NATS) Read(ctx context.Context, from uint64, limit int) ([]Entry, error) {
	if err := checkLimit(limit); err != nil {
		return nil, err
	}
	first, last, err := n.span(ctx)
	if err != nil {
		return nil, err
	}
	if last == 0 {
		return nil, nil
	}
	if from == 0 {
		from = first
	} else if from < first {
		return nil, fmt.Errorf("%w: requested sequence %d predates retained prefix %d", ErrJournalTrimmed, from, first)
	}
	var out []Entry
	for seq := from; seq <= last && len(out) < limit; seq++ {
		msg, err := n.getMsg(ctx, seq)
		if err != nil {
			return nil, fmt.Errorf("reading sequence %d: %w", seq, err)
		}
		e, err := n.decode(msg)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, nil
}
