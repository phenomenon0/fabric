// control.go is the fabric's answer to "what is here, and what would happen if
// I asked for it" — the read half of the control surface (§22).
//
// Everything below is a function over an opened ledger, not a method on
// Fabric, for one reason: Open with a Config.Store calls leadCell, so a second
// process that opened the coordinator's DB to *look* would contend for cell
// leadership. The CLI, fabricd's HTTP handlers and the MCP server therefore all
// call these directly, and — the load-bearing part — none of them may decide
// anything themselves. A rendering marshals and prints; every verb is defined
// once, here. §17's adapter table drifted from the code precisely because it
// was a second, hand-maintained copy of a fact, and three surfaces maintaining
// three copies of a filter would drift the same way, only silently.
package fabric

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/phenomenon0/fabric/internal/capcontract"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
)

// Snapshot is the whole cell in one read: who is up, what they offer, what the
// queues are spending, and what is waiting for a human. It exists because
// answering that question used to take seven different probes — NATS, HTTP,
// ss, pgrep, sqlite — and an agent that has to assemble the state of the world
// from seven partial views will eventually assemble a wrong one.
type Snapshot struct {
	Durability store.Durability
	Now        time.Time
	Workers    []WorkerSummary
	Caps       []CapSummary
	Queues     []QueueSummary
	Blocked    []BlockedTask
	// Next is the commands this snapshot implies — an approve line per blocked
	// task, a describe line per capability. The surface teaches itself rather
	// than requiring a second document that can go stale.
	Next []string
}

type WorkerSummary struct {
	ID            string
	Node          string
	Alive         bool
	Draining      bool
	LastHeartbeat time.Time
	Total         map[string]int64
	// Free is Total minus what placement has already reserved on this worker.
	// Reserved, not running: a leased task holds its resources before it starts
	// (Invariant II), and headroom that ignored the lease would over-promise.
	Free map[string]int64
	Caps []string
}

// CapSummary is one capability name as the fleet currently offers it.
type CapSummary struct {
	Name string
	// Providers is every live worker advertising the name, sorted. More than
	// one is normal; more than one *contract* is a SCHEMA_MISMATCH the caller
	// only discovers at Submit, which is why Describe reports it and this does
	// not.
	Providers  []string
	Gated      bool
	Risk       string
	SideEffect string
	Idempotent bool
	Requires   map[string]int64
	// Attrs is the distinct attribute sets advertised under this name — the
	// models loaded, the endpoints reachable. It is the difference between
	// "llm.generate exists" and "llm.generate exists for the model I want".
	Attrs []map[string]string
}

type QueueSummary struct {
	ID         string
	Weight     float64
	Quota      map[string]int64
	MaxRunning *int64
	Active     int64
	Eligible   int64
	Pending    int64
}

type BlockedTask struct {
	ID         string
	Capability string
	Reason     string
	Since      time.Time
}

// Description is one capability answered in full: the contract a task would be
// frozen against, §14's verdict, and — because "it exists" and "it would run"
// are different questions — where it would actually go.
type Description struct {
	CapSummary
	RequestType string
	ReplyType   string
	RequestFP   string
	ReplyFP     string
	TimeoutMS   uint32
	// The §8.5 price, as the provider published it. A caller that has a budget
	// needs it before committing, not in the refusal afterwards.
	CostPerCallMicro int64
	CostPerUnitMicro int64
	CostUnit         string
	Placement        sched.Placement
	// Call is the exact command line that invokes this. An agent that has just
	// read a description should not have to reconstruct the invocation from it.
	Call string
}

// Overview is `fabric status`.
func Overview(st *store.Store, now time.Time) (Snapshot, error) {
	ws, err := st.Workers()
	if err != nil {
		return Snapshot{}, err
	}
	reserved, err := st.ReservedByWorker()
	if err != nil {
		return Snapshot{}, err
	}
	durability, err := st.Durability()
	if err != nil {
		return Snapshot{}, err
	}
	snap := Snapshot{Now: now, Durability: durability}
	byName := map[string]*CapSummary{}
	for _, w := range ws {
		alive := !w.Draining && now.Sub(w.LastHeartbeat) <= sched.WorkerDeadAfter
		sum := WorkerSummary{
			ID: w.ID, Node: w.Node, Alive: alive, Draining: w.Draining,
			LastHeartbeat: w.LastHeartbeat, Total: w.Total,
			Free: sub(w.Total, reserved[w.ID]),
		}
		for _, c := range w.Advert.GetCaps() {
			sum.Caps = append(sum.Caps, c.GetName())
			if !alive {
				// A dead worker's adverts are still in the table — §5.2 keeps
				// the row so residency survives a missed heartbeat — but
				// listing them as available capabilities would offer work
				// nothing can take.
				continue
			}
			cs := byName[c.GetName()]
			if cs == nil {
				cs = &CapSummary{
					Name: c.GetName(), Risk: c.GetRisk(), SideEffect: c.GetSideEffect(),
					Idempotent: c.GetIdempotent(), Requires: c.GetRequires().GetUnits(),
				}
				byName[c.GetName()] = cs
			}
			cs.Gated = cs.Gated || needsApproval(Risk(c.GetRisk()), SideEffect(c.GetSideEffect()))
			cs.Providers = appendUnique(cs.Providers, w.ID)
			cs.Attrs = appendAttrs(cs.Attrs, c.GetAttrs())
		}
		sort.Strings(sum.Caps)
		snap.Workers = append(snap.Workers, sum)
	}
	sort.Slice(snap.Workers, func(i, j int) bool { return snap.Workers[i].ID < snap.Workers[j].ID })
	for _, cs := range byName {
		sort.Strings(cs.Providers)
		snap.Caps = append(snap.Caps, *cs)
	}
	sort.Slice(snap.Caps, func(i, j int) bool { return snap.Caps[i].Name < snap.Caps[j].Name })

	qs, err := st.Queues()
	if err != nil {
		return Snapshot{}, err
	}
	for _, q := range qs {
		active, eligible, pending, err := st.Counts(q.ID)
		if err != nil {
			return Snapshot{}, err
		}
		snap.Queues = append(snap.Queues, QueueSummary{
			ID: q.ID, Weight: q.Weight, Quota: q.Quota, MaxRunning: q.MaxRunning,
			Active: active, Eligible: eligible, Pending: pending,
		})
	}

	bs, err := st.Blocked(200)
	if err != nil {
		return Snapshot{}, err
	}
	for _, t := range bs {
		snap.Blocked = append(snap.Blocked, BlockedTask{
			ID: t.ID, Capability: t.Capability, Reason: t.BlockReason, Since: t.UpdatedAt,
		})
		snap.Next = append(snap.Next, "fabric approve "+t.ID)
	}
	for _, c := range snap.Caps {
		snap.Next = append(snap.Next, "fabric describe "+c.Name)
	}
	return snap, nil
}

// List is `fabric ls`: Overview's capability half, without the fleet and queue
// reads a caller who only asked what is callable does not need.
func List(st *store.Store, now time.Time) ([]CapSummary, error) {
	ws, err := st.Workers()
	if err != nil {
		return nil, err
	}
	byName := map[string]*CapSummary{}
	for _, w := range ws {
		if w.Draining || now.Sub(w.LastHeartbeat) > sched.WorkerDeadAfter {
			continue
		}
		for _, c := range w.Advert.GetCaps() {
			cs := byName[c.GetName()]
			if cs == nil {
				cs = &CapSummary{
					Name: c.GetName(), Risk: c.GetRisk(), SideEffect: c.GetSideEffect(),
					Idempotent: c.GetIdempotent(), Requires: c.GetRequires().GetUnits(),
				}
				byName[c.GetName()] = cs
			}
			cs.Gated = cs.Gated || needsApproval(Risk(c.GetRisk()), SideEffect(c.GetSideEffect()))
			cs.Providers = appendUnique(cs.Providers, w.ID)
			cs.Attrs = appendAttrs(cs.Attrs, c.GetAttrs())
		}
	}
	out := make([]CapSummary, 0, len(byName))
	for _, cs := range byName {
		sort.Strings(cs.Providers)
		out = append(out, *cs)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// Describe is `fabric describe <name>`: resolve exactly as Submit resolves,
// then say where it would go. It is generated from the live advert, never
// written down, so it cannot describe a capability the fleet no longer has.
func Describe(st *store.Store, now time.Time, name string, attrs map[string]string, queue string) (Description, error) {
	c, gated, err := resolve(st, now, name, attrs)
	if err != nil {
		return Description{}, err
	}
	d := Description{
		CapSummary: CapSummary{
			Name: name, Gated: gated, Risk: c.GetRisk(), SideEffect: c.GetSideEffect(),
			Idempotent: c.GetIdempotent(), Requires: c.GetRequires().GetUnits(),
			Attrs: appendAttrs(nil, c.GetAttrs()),
		},
		RequestType: c.GetRequestType(), ReplyType: c.GetReplyType(),
		RequestFP:        fmt.Sprintf("%x", c.GetRequestFp()),
		ReplyFP:          fmt.Sprintf("%x", c.GetReplyFp()),
		TimeoutMS:        c.GetTimeoutMs(),
		CostPerCallMicro: c.GetCost().GetPerCallMicro(),
		CostPerUnitMicro: c.GetCost().GetPerUnitMicro(),
		CostUnit:         c.GetCost().GetUnit(),
		Call:             "fabric call " + name + attrFlags(attrs) + " '{}'",
	}
	ws, err := st.Workers()
	if err != nil {
		return Description{}, err
	}
	for _, w := range ws {
		if w.Draining || now.Sub(w.LastHeartbeat) > sched.WorkerDeadAfter {
			continue
		}
		if sched.CapOf(w.Advert, name, attrs, nil) != nil {
			d.Providers = append(d.Providers, w.ID)
		}
	}
	sort.Strings(d.Providers)
	d.Placement, err = Explain(st, now, name, attrs, queue)
	if err != nil {
		return Description{}, err
	}
	return d, nil
}

// Explain is `fabric explain <name>`: where this capability would run right
// now, and for every live worker that would not take it, which filter said no.
//
// It builds the same task row Submit would freeze — the contract columns come
// off the resolved advert exactly as fabric.go's Submit copies them — and hands
// it to placement's own ranking. A dry run assembled from a second, hand-rolled
// filter would be a confident lie about work that then goes somewhere else.
func Explain(st *store.Store, now time.Time, name string, attrs map[string]string, queue string) (sched.Placement, error) {
	if queue == "" {
		// §7's highest-weight queue, and the one `call` submits to: an
		// explanation must be scored against the quota the caller will
		// actually be charged, or it answers a question nobody asked.
		queue = "interactive"
	}
	c, _, err := resolve(st, now, name, attrs)
	if err != nil {
		return sched.Placement{}, err
	}
	return sched.Explain(st, now, &store.Task{
		Queue:               queue,
		Capability:          name,
		Attrs:               attrs,
		Requires:            c.GetRequires().GetUnits(),
		RequestFP:           c.GetRequestFp(),
		RequestType:         c.GetRequestType(),
		ReplyFP:             c.GetReplyFp(),
		ReplyType:           c.GetReplyType(),
		ContractFP:          capcontract.Fingerprint(c),
		CapabilityTimeoutMS: c.GetTimeoutMs(),
		MaxAttempts:         1,
	})
}

func sub(total, used map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(total))
	for k, v := range total {
		out[k] = v - used[k]
	}
	return out
}

func appendUnique(xs []string, x string) []string {
	for _, s := range xs {
		if s == x {
			return xs
		}
	}
	return append(xs, x)
}

// appendAttrs collects the distinct attribute sets seen under one capability
// name. Distinct, because two workers with the same model loaded is one answer
// to "which models can I ask for", not two.
func appendAttrs(sets []map[string]string, a map[string]string) []map[string]string {
	if len(a) == 0 {
		return sets
	}
	for _, s := range sets {
		if sched.AttrsMatch(s, a) && len(s) == len(a) {
			return sets
		}
	}
	return append(sets, a)
}

func attrFlags(attrs map[string]string) string {
	keys := make([]string, 0, len(attrs))
	for k := range attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(" -attr " + strconv.Quote(k+"="+attrs[k]))
	}
	return b.String()
}

// CallResult is what one invocation produced: a reply, or a parked task and
// the line that releases it.
type CallResult struct {
	TaskID TaskID
	// Blocked is §14's gate. The task is written, durably, in blocked — it was
	// never sent to a worker — and Approve is the command that releases it.
	Blocked bool
	Approve string
	// Reply is the worker's reply as JSON, decoded through the reply type's
	// own descriptor. Empty when Blocked.
	Reply json.RawMessage
}

// Call is the one verb that acts: JSON in, JSON out, over the task lane.
//
// There is no request schema on the wire — only fingerprints — but the
// capability names its request and reply proto types, so the descriptor IS the
// schema: a caller supplies JSON, protoregistry finds the message, protojson
// parses it, and a field that does not exist is refused here rather than
// becoming a silent zero at the far end. Nothing about the shape is
// hand-written anywhere.
//
// It is a Task and never a Command, even for a capability that would fit one.
// A Command leaves no row, so it can be neither approved nor recorded, and §14
// and §22's tape both need one. One lane, one story.
//
// Its ceiling: a request type not linked into this binary cannot be built from
// JSON, and Call says so by name rather than guessing. Every in-repo proto and
// structpb.Struct — which is what the halgw and probe adapters take — are.
func Call(ctx context.Context, f *Fabric, name string, attrs map[string]string,
	req json.RawMessage, opts ...TaskOption) (CallResult, error) {

	spec := TaskSpec{}
	for _, o := range opts {
		o(&spec)
	}
	c, gated, err := resolve(f.st, f.cfg.Now(), name, attrs)
	if err != nil {
		return CallResult{}, err
	}
	in, err := encode(c.GetRequestType(), req)
	if err != nil {
		return CallResult{}, err
	}
	queue := spec.Queue
	if queue == "" {
		queue = "interactive"
	}
	// Attrs ride as an option so the resolution above and the one inside
	// submitRaw pick the same provider; without it a two-provider capability
	// could be described here and placed there.
	pre := make([]TaskOption, 0, len(attrs))
	for k, v := range attrs {
		pre = append(pre, Attr(k, v))
	}
	opts = append(pre, opts...)
	id, err := submitRaw(ctx, f, name, queue, in, c.GetRequestFp(), c.GetRequestType(), opts...)
	if err != nil {
		return CallResult{}, err
	}
	if gated {
		// Deliberately not awaiting. §14's whole point is that the human
		// decides on their own clock, and a call that blocked here would turn
		// an approval queue into a hung terminal.
		return CallResult{TaskID: id, Blocked: true, Approve: "fabric approve " + string(id)}, nil
	}
	out, err := AwaitBytes(ctx, f, id)
	if err != nil {
		return CallResult{TaskID: id}, err
	}
	reply, err := decode(c.GetReplyType(), out)
	if err != nil {
		return CallResult{TaskID: id}, err
	}
	return CallResult{TaskID: id, Reply: reply}, nil
}

// encode turns the caller's JSON into the wire bytes the capability declared.
func encode(typ string, req json.RawMessage) ([]byte, error) {
	if typ == "" {
		// A capability that published no request type is a relay: it forwards
		// bytes it never decodes (see submitRaw's requestType note). Passing
		// the JSON through unchanged is the only honest thing to do with it.
		return req, nil
	}
	mt, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(typ))
	if err != nil {
		return nil, &Error{Code: ErrSchemaMismatch.Code, Message: "fabric: " + typ +
			" is not linked into this binary, so a request cannot be built from JSON; call it from Go"}
	}
	m := mt.New().Interface()
	if err := protojson.Unmarshal(req, m); err != nil {
		return nil, &Error{Code: ErrSchemaMismatch.Code, Message: "fabric: request is not a valid " + typ + ": " + err.Error()}
	}
	return proto.Marshal(m)
}

func decode(typ string, out []byte) (json.RawMessage, error) {
	if typ == "" {
		return out, nil
	}
	mt, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(typ))
	if err != nil {
		return out, nil
	}
	m := mt.New().Interface()
	if err := proto.Unmarshal(out, m); err != nil {
		return nil, &Error{Code: ErrSchemaMismatch.Code, Message: "fabric: reply is not a valid " + typ + ": " + err.Error()}
	}
	return protojson.Marshal(m)
}
