// Package bus is BLUEPRINT §9.1: the one interface every transport must
// satisfy. v0 ships bus/inproc; bus/nats is phase 2 and Zenoh is phase 8, and
// the table in §9 maps each method onto both.
//
// This is the one interface in the repo with a single implementation today,
// and it is here because §9.1 names it: the point of writing it down now is
// that NATS cannot quietly become the model (Invariant VII — local execution
// is always available, same API).
package bus

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

// ErrNoResponders is what Request answers when nothing is subscribed to the
// subject. It is the transport fact behind §4.2's NO_WORKER: NATS reports it in
// one round trip instead of waiting out the timeout, and so does inproc.
var ErrNoResponders = errors.New("fabric/bus: no responders")

// ErrNoReply is the other half of that distinction: something was subscribed,
// it ran, and it answered nothing. That is a broken provider, not a slow one,
// and returning a timeout for it made a bug that is instant look like a
// network problem worth retrying (Invariant VIII).
//
// ponytail: inproc-only, and no caller may branch on it. Over NATS a responder
// that answers nothing is indistinguishable from a slow one, so it surfaces as
// a deadline (bus/nats ceiling note, §21). Code that treated ErrNoReply as a
// separate outcome would behave differently on the two transports, which is the
// divergence §9.1's single interface exists to prevent; the root package folds
// it into TIMEOUT for exactly that reason.
var ErrNoReply = errors.New("fabric/bus: handler sent no reply")

// ErrFull is a DurablePublish refused because the durable lane is at the bound
// LimitStream set for it. It is the transport half of Invariant V: a producer
// that outruns its consumer has to be told to wait, because the alternative is
// a queue that grows until the process dies. Callers block and retry; they do
// not drop, because the lane it can happen on is the Reliable one.
var ErrFull = errors.New("fabric/bus: durable lane is full")

// Limits is the optional half of Bus that a transport with a real durable
// queue implements: it declares an upper bound on how far ahead of its
// consumer a durable subject may run.
//
// Optional rather than a Bus method because it is only meaningful where the
// durable lane is a separate store with a depth of its own. bus/inproc
// delivers a DurablePublish straight into the subscriber, so its bound is the
// subscriber's own buffer and there is nothing here to set — and a method
// every transport had to declare but only one could honour would be a promise
// the interface cannot keep (Invariant VII).
type Limits interface {
	// LimitStream bounds subject at maxMsgs undelivered messages. Publishing
	// past the bound returns ErrFull rather than growing the queue. It is the
	// *producer's* declaration: the bound is how far ahead of its consumer the
	// producer may run, so a second producer that names a different depth is
	// ErrStreamBound, never a silent reconfiguration of somebody else's lane.
	// A lane a receiver opened with BindStream carries no bound yet and takes
	// this one.
	LimitStream(ctx context.Context, subject string, maxMsgs int) error
	// BindStream is the read end's half: it makes sure the durable lane exists
	// — a durable consumer on a subject with no lane would create an unbounded
	// one beside it — without claiming a depth. A receiver's own buffer is a
	// local channel and needs no agreement with the server, so a caller that
	// named a different StreamPolicy.Buffer must not be refused (§4.1) and must
	// not silently rewrite the producer's bound either.
	BindStream(ctx context.Context, subject string) error
	// RemoveStream drops the durable lane for subject, with whatever it still
	// holds. It is how a per-call stream (§12: one flow per streaming task)
	// stops being a permanent object on the server once its call is over;
	// removing one that is not there is not an error.
	RemoveStream(ctx context.Context, subject string) error
}

// ErrStreamBound is a LimitStream that disagrees with the bound the durable
// lane already has. Invariant V's bound is what decides when a producer blocks,
// so two producers that name different depths have not agreed on the flow — and
// the one that lost the race would otherwise be silently given the other's
// number.
var ErrStreamBound = errors.New("fabric/bus: the durable lane already has a different bound")

// ErrTooLarge is a message the transport will not carry at any speed: NATS
// refuses a payload over the server's max_payload outright. It is separated
// from every other publish failure because it is *permanent* — §4.2's Retryable
// is what a caller loops on, and a cast that re-offered a frame the wire can
// never take would loop forever on one access unit.
var ErrTooLarge = errors.New("fabric/bus: message is larger than the transport can carry")

// Readers answers how many receivers a stream subject currently has.
//
// It exists because §12's Reliable lane is interest-retained: a frame published
// while nothing is subscribed is dropped, on both transports. The public
// sequence §4 gives a caller is Submit then Stream[O](StreamOf(cap, id)), and
// Submit returns before the worker is even assigned — so without this a
// streaming handler races its own caller and the loser is the whole transcript.
//
// Optional, and separate from Limits, because it is a question about the read
// end and bus/inproc can answer it (its subscriber list) while having no
// durable lane to bound.
type Readers interface {
	StreamReaders(ctx context.Context, subject string) (int, error)
}

// Msg is one delivery. Reply is nil unless the message came from Request.
//
// Seq is the transport's own position for this message on a durable lane, and
// 0 on a transport that has none (bus/inproc) or on a non-durable delivery. It
// exists because a durable lane redelivers: JetStream re-offers a message whose
// ack did not land inside AckWait, and a receiver with no way to recognise the
// repeat hands its caller a token twice.
type Msg struct {
	Subject string
	Data    []byte
	Seq     uint64
	Reply   func([]byte)
}

// Sub is a subscription; Unsubscribe is idempotent.
type Sub interface {
	Unsubscribe() error
}

// Bus is BLUEPRINT §9.1 verbatim.
type Bus interface {
	Request(ctx context.Context, subject string, data []byte, timeout time.Duration) ([]byte, error)
	Publish(ctx context.Context, subject string, data []byte) error
	Subscribe(subject, queueGroup string, h func(Msg)) (Sub, error)
	DurablePublish(ctx context.Context, subject string, data []byte) error
	DurableSubscribe(subject, consumer string, h func(Msg) error) (Sub, error)
	Announce(ctx context.Context, key string, val []byte, ttl time.Duration) error
	Watch(prefix string, h func(key string, val []byte, gone bool)) (Sub, error)
	PutObject(ctx context.Context, name string, r io.Reader) error
	GetObject(ctx context.Context, name string) (io.ReadCloser, error)
}

// The §9.2 subject layout. They are functions rather than a table because the
// worker id is in the subject for assign and cancel — that is Invariant XIV's
// hook (§9.4: a worker subscribes only to its own assignments), and it is the
// one thing a permission file has to be able to name.
//
// The worker-originated task ops (START/RENEW/PROGRESS/COMPLETE/RUNAPPEND/
// RUNREAD/BLOCK/DELEGATE) are per-worker for the same reason (§9.4, §21:1118): the
// coordinator is a NATS client and never learns another client's authenticated
// identity, so the only way the server itself can refuse a forged Complete —
// a body claiming another worker's id, whose task_id and epoch are visible on
// the assign subject — is to make the subject the identity. A worker
// publishes only to its own lanes; the coordinator subscribes each op with a
// ">" wildcard in the worker token and parses the worker out of the delivery
// subject, where a permission file can name it. The wildcard never covers
// assign/cancel (the coordinator-originated lanes), so it cannot loop the
// coordinator's own Requests back to it.
func SubjAssign(cell, worker string) string { return "fabric." + cell + ".task.assign." + worker }
func SubjCancel(cell, worker string) string { return "fabric." + cell + ".task.cancel." + worker }

// SubjTaskOp is one worker-originated task op subject: the seven ops below are
// all "fabric.<cell>.task.<op>.<worker>". worker ">" is the coordinator's
// per-op wildcard subscription over every worker; "" yields the subject
// prefix TaskOpWorker strips.
func SubjTaskOp(cell, op, worker string) string {
	return "fabric." + cell + ".task." + op + "." + worker
}

// SubjStart and friends are §5.3's fenced worker→coordinator statements. The
// worker id is a parameter, not part of the body, so the publish permission a
// §9.4 enroll mints can be "this worker's lanes" and nothing else; the
// coordinator derives the worker from the delivery subject.
func SubjStart(cell, worker string) string    { return SubjTaskOp(cell, "start", worker) }
func SubjRenew(cell, worker string) string    { return SubjTaskOp(cell, "renew", worker) }
func SubjProgress(cell, worker string) string { return SubjTaskOp(cell, "progress", worker) }
func SubjComplete(cell, worker string) string { return SubjTaskOp(cell, "complete", worker) }
func SubjRunAppend(cell, worker string) string {
	return SubjTaskOp(cell, "runappend", worker)
}
func SubjRunRead(cell, worker string) string  { return SubjTaskOp(cell, "runread", worker) }
func SubjDelegate(cell, worker string) string { return SubjTaskOp(cell, "delegate", worker) }

// SubjBlock is §14's handler-level approval gate: the lease holder parking its
// own task. It is a task op like the rest — same per-worker subject shape, so
// an enrolled worker can park its own task and no other.
func SubjBlock(cell, worker string) string { return SubjTaskOp(cell, "block", worker) }

// TaskOpWorker is SubjTaskOp's inverse: it strips the fixed prefix from a
// per-worker task-op delivery subject and returns the worker token it names.
// The concatenation is invertible even when the worker id itself contains
// dots, because the subject was built by appending the id to a known prefix.
// ok is false when subject is not "fabric.<cell>.task.<op>.<worker>" — the
// coordinator should never see such a delivery on its own subscription, and a
// handler treats it as an unparseable identity rather than trusting it.
func TaskOpWorker(cell, op, subject string) (worker string, ok bool) {
	prefix := SubjTaskOp(cell, op, "")
	if !strings.HasPrefix(subject, prefix) {
		return "", false
	}
	w := strings.TrimPrefix(subject, prefix)
	if w == "" {
		return "", false
	}
	return w, true
}

// SubjStream is §9.2's stream lane: one subject per named flow. A stream is
// not per worker id — a Broadcast has one publisher and any number of
// receivers, and which node runs the publisher is not part of the name.
func SubjStream(cell, name string) string { return "fabric." + cell + ".stream." + name }

// SubjCmd is §9.2's Command lane: request/reply with queue group
// "<capability>", so one Do reaches exactly one provider. It is a different
// subject from the task lane because §4 gives a Command no queue and no lease —
// nothing about it is per worker id, and nothing about it is durable.
func SubjCmd(cell, capability string) string { return "fabric." + cell + ".cmd." + capability }

// SubjCmdAt is the same lane addressed to one node: fabric.Prefer on a Do.
// Every provider subscribes to it as well as to SubjCmd, under the same queue
// group "<capability>": the subject already names the machine, so the group has
// nowhere else to send the request, and it is what keeps two worker processes
// on one node from both running the handler for one at-most-once Command
// (Invariant XII).
//
// The node goes before the capability, with the fixed `cmd` token between
// them, so the two variable names cannot run into each other: appending the
// node instead would make `cmd.probe.echo` on node `pi` and a capability
// literally called `probe.echo.pi` the same subject, with nothing in between.
// Both names may contain dots (`probe.echo`; `Depths-Mac-Studio.local`), and
// what makes that safe is not that either is one token — it is that both ends
// of this subject build the identical literal by concatenation, so an extra
// token matches an extra token. CheckToken (below) refuses the names that
// break that: a wildcard, whitespace, an empty token. fabric.ProvideAll runs
// it over the capability name for exactly this reason.
//
// This does not put a host in a capability's identity (Invariant VI): the
// identity is still the name, and the node is a property of the instance —
// exactly as §9.2's task.assign.<worker_id> addresses a machine without
// renaming the work. Without it, Prefer had no meaning at all on this lane
// (§21), so the only way to ask *this* machine a question was to submit a task
// and wait for a placement cycle.
func SubjCmdAt(cell, node, capability string) string {
	return "fabric." + cell + ".at." + node + ".cmd." + capability
}

// CheckToken refuses a node or cell name that is not one usable subject token.
// It lives here because every subject above is built by concatenation and this
// is the premise they all reason from; the callers that mint the two names —
// fabric.Open for Config.Node and Config.Cell, cmd/fabricd for -cell — get the
// same answer rather than each having its own idea of a legal name.
//
// What it rejects is exactly what changes subscription semantics, and nothing
// else. A wildcard (`*`, `>`) in the node token subscribes every *other* node's
// pinned Do (SubjCmdAt), which is the fan-out fabric.Prefer exists to prevent
// and is silent because the caller still gets a plausible reply; in the cell
// token it is strictly worse, since §13's cell is the isolation boundary and
// `-cell '*'` answers every cell's commands. Whitespace and an empty token are
// not subjects NATS will accept at all, and it refuses those at Subscribe —
// loudly, but a long way from the flag that caused it.
//
// A dot is NOT rejected. It adds a subject token, and both sides of every
// subject that carries these names build the identical literal by
// concatenation, so an extra token matches an extra token; `os.Hostname` on
// this fleet's Mac is "Depths-Mac-Studio.local", and refusing it would make the
// -node default a startup error on a real node to guard a hazard that is not
// there. Only an *empty* token (a leading, trailing or doubled dot) is refused.
func CheckToken(what, v string) error {
	switch {
	case v == "":
		return fmt.Errorf("%s is empty; it is one token of a bus subject like "+
			"fabric.<cell>.at.<node>.cmd.<capability>", what)
	case strings.ContainsAny(v, "*> \t\r\n"):
		return fmt.Errorf("%s %q contains a wildcard or whitespace; a wildcard there subscribes "+
			"every other name's subjects — for a node, every other node's pinned commands", what, v)
	case strings.HasPrefix(v, "."), strings.HasSuffix(v, "."), strings.Contains(v, ".."):
		return fmt.Errorf("%s %q has an empty subject token; NATS refuses the subscription and the "+
			"failure surfaces nowhere near the name that caused it", what, v)
	}
	return nil
}

// WorkerTTL is §9.2's FABRIC_WORKERS TTL and §6's "a worker that stops
// heartbeating disappears from placement in <=15 s". It lives here, beside the
// key helpers, because three places need it and they must not disagree: the
// bucket's MaxAge (bus/nats), the ttl a worker Announces with, and the
// last_heartbeat_at window placement filters on (sched.WorkerDeadAfter). It was
// written out as a literal in the worker and named twice elsewhere, which is
// two ways for "dead" to mean two different things.
const WorkerTTL = 15 * time.Second

// KeyWorkers is the FABRIC_WORKERS KV prefix: workers Announce their advert
// under it with a TTL and the coordinator Watches it (§9.2).
func KeyWorkers(cell string) string        { return "fabric." + cell + ".worker." }
func KeyWorker(cell, worker string) string { return KeyWorkers(cell) + worker }

// SubjCell is §9.2's Cell mailbox: request/reply with exactly one subscriber,
// which is the epoch holder. No queue group — a second subscriber would be a
// second writer, which is the whole thing Invariant IV forbids.
func SubjCell(cell, name string) string { return "fabric." + cell + ".cell." + name }

// KeyCells is the FABRIC_CELLS KV prefix and KeyCell one lease in it (§9.2:
// {owner, epoch, until}, CAS on revision). KeyCoord is §13.1's own key: the
// coordinator is a Cell, so its authority lease lives in the same bucket under
// the reserved name "coord.<cell>".
func KeyCells(cell string) string      { return "fabric." + cell + ".cell." }
func KeyCell(cell, name string) string { return KeyCells(cell) + name }
func KeyCoord(cell string) string      { return KeyCell(cell, "coord."+cell) }

// CellRecord is §9.2's FABRIC_CELLS value: {owner, epoch, until}, JSON so
// `nats kv get FABRIC_CELLS coord.home` prints something legible (§21).
//
// It lives beside the key helpers because it has two readers that cannot import
// each other: cell writes it, and a worker reads coord.<cell> out of it to seed
// Invariant XV's high-water mark before it has been sent anything.
type CellRecord struct {
	Owner string    `json:"owner"`
	Epoch uint64    `json:"epoch"`
	Until time.Time `json:"until"`
}

// Entry is one KV read: the bytes and the revision a CAS writes against.
type Entry struct {
	Value    []byte
	Revision uint64
}

// KV is the compare-and-swap half of the bus that Announce/Watch do not cover.
//
// It is a second interface rather than four more methods on Bus because the
// two have different users and different failure modes: Announce is liveness,
// last-writer-wins and expiring, and every worker does it; KV is §13's
// single-writer election, where losing the CAS is the *point* and a
// last-writer-wins Put would elect two owners. A transport that cannot do CAS
// can still carry tasks (Invariant VII) — it just cannot host a Cell.
type KV interface {
	Get(ctx context.Context, key string) (Entry, error)
	// Create writes a key that does not exist. ErrConflict when it does.
	Create(ctx context.Context, key string, val []byte) (uint64, error)
	// Update writes a key at an exact revision. ErrConflict when it moved.
	Update(ctx context.Context, key string, val []byte, rev uint64) (uint64, error)
}

// ErrKeyNotFound is a Get on a key nothing has written.
var ErrKeyNotFound = errors.New("fabric/bus: key not found")

// ErrKeyDeleted is a Get on a key that was written and then deleted. It is not
// ErrKeyNotFound because the two mean different things to §13's election: a key
// nothing ever wrote can be Created at epoch 1, while a deleted one had an
// epoch that is now unreadable, and starting over at 1 would hand a fenced
// worker a number it has already seen (Invariant XV).
//
// Only transports whose store keeps tombstones return it; bus/inproc deletes
// nothing and never does.
var ErrKeyDeleted = errors.New("fabric/bus: key deleted")

// ErrConflict is a lost CAS: the key already existed, or its revision moved
// under the writer. For a Cell that means somebody else is the owner, which is
// an answer, not a failure.
var ErrConflict = errors.New("fabric/bus: revision conflict")
