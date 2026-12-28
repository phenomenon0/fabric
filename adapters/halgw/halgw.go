// Package halgw puts the iPad fleet, the Pi and the CC3000e camera on the
// fabric through host/halgw — the HAL that ipad-lab already fields.
//
// It is deliberately not a second fleet client. halgw owns the three
// transports (nodehald :7473 framed JSON, noderender :7474 with its hello
// door, vizvim over a unix socket), the connection pool, the at-most-once
// delivery rule and the error taxonomy; re-deriving any of that here would be
// a second answer to "did that verb run", which is the one question a physical
// device cannot be asked twice.
//
// # Three capabilities, not forty
//
// §14's gate is evaluated per capability NAME, and the Command lane dispatches
// on the name alone (worker.onCmd: "any instance of the name that needs a
// human gates the name"). One `device.call` would therefore put `time.now`
// behind the same human as `system.reboot`; one capability per verb would put
// ~60 names on every heartbeat for a fleet of five endpoints. So the split is
// by what §14 actually reads — risk and side effect:
//
//	device.query    read-only, idempotent          time.now, *.status, apps.list, ping
//	device.command  reversible external effect     display.setBrightness, media.play, ptz
//	device.admin    destructive or lease-touching  system.reboot, apps.kill, lease.steal
//
// device.admin is gated by §14, which is not the same as unusable. On the task
// lane the human-in-the-loop path is already complete: Submit returns `blocked`
// with APPROVAL_REQUIRED and dispatches nothing, fabric.Resume releases it, and
// Idempotent:false means an interrupted attempt re-parks rather than re-running.
// So system.reboot IS runnable today, with a human between the plan and the
// hardware, which is exactly what §14 is for.
//
// The Command lane (Do) is the half that has no approval path and answers
// BLOCKED. A caller that wants an admin verb uses Submit + Resume.
//
// A verb this package does not know lands on device.admin, and every handler
// refuses a method that is not on its own lane — otherwise naming
// `system.reboot` in a device.query request would walk straight around the gate.
//
// # Identity is the name, the node is an attribute (Invariant VI)
//
// ipad-lab routes by hostname: `ipad-b` IS the address. The fabric does not
// have hostnames in capability identity, so everything that made a particular
// pad the right one survives as advert attrs — `node`, `endpoint`, `kind`,
// `service`, plus whatever Config.Attrs carries (`role=reference`,
// `bias.media=-430ms`, `orientation=portrait_upside_down`). A caller still
// pins one pad; it pins the property, through §8's own filter, and a pad that
// is swapped for another with the same property keeps working.
//
// # The epoch fence (research/08 §4)
//
// The renderer has a per-process boot_id and the host has a lease_epoch, but
// the device carries no epoch on the wire: a verb planned before a reboot will
// happily execute after it, against a process that has forgotten every asset,
// lease and scene it was promised. The fabric sends an `expected_boot_id` on
// the one /call request. halgw validates it and writes the device frame while
// holding that endpoint's generation lock, so there is no describe/call gap to
// race a reboot. Every /call reply carries the boot_id captured by that atomic
// section, so callers fence the next call without a second loopback request.
package halgw

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/registry"
	"google.golang.org/protobuf/types/known/structpb"
)

// The three lanes. Exported because a caller has to name one in Do/Submit and
// a typo is otherwise a NO_WORKER with nothing to read.
const (
	CapQuery   = "device.query"
	CapCommand = "device.command"
	CapAdmin   = "device.admin"
	CapStream  = "device.stream"
)

const (
	// defaultURL is halgw's own bind: loopback only, never 0.0.0.0.
	defaultURL = "http://127.0.0.1:7476"
	// refreshEvery re-probes the roster. A pad that joins a mesh cell drops off
	// the network for the length of the session (Invariant XIII), so an advert
	// that is never re-published routes work to a device that is provably not
	// there.
	refreshEvery = 30 * time.Second
	// callTimeout is the advertised ceiling on one verb. halgw computes its own
	// per-method timeout and clamps ours; this bounds the HTTP hop around it,
	// with room for media.stage's base64 upload.
	callTimeout = 3 * time.Minute
	// cpuMilli is nominal. The real exclusion is per-endpoint and halgw already
	// holds it (one pooled socket under a lock per endpoint), so a reservation
	// here would be a second, weaker copy of a serialization that already
	// works. It is not zero so that a wedged fleet still consumes something
	// visible in §8.3's ledger.
	cpuMilli = 50
)

// Config is what Register needs that it cannot read off the fabric.
type Config struct {
	URL   string // halgw base URL; default defaultURL
	Token string // X-Fleet-Token; default: ~/.config/fleethub.token
	HTTP  *http.Client
	Log   *slog.Logger
	// Attrs adds advert attributes per endpoint or per node — the Invariant VI
	// seam. Keys are matched against both the node id ("ipad-e") and the full
	// endpoint ("hal://fleet/ipad-e/render"), node first, so a fact about the
	// hardware ("bias.media") is stated once and reaches both its doors.
	Attrs map[string]map[string]string
	// Refresh overrides refreshEvery. Tests set it; nothing else should.
	Refresh time.Duration
	// Withdraw is the narrow seam for Fabric's future atomic capability
	// replacement API. It is called with each lane when the reachable roster is
	// empty; nil preserves current compatibility but leaves the advert layer's
	// withdrawal to the parent integration.
	Withdraw func(capability string) error

	// ---- Phase-5 send-boundary mediation (grand-plan §5 Phase 5) ----
	//
	// Every effectful send (device.command / device.admin) must pass the
	// checked seam before it reaches the wire: prove a scoped grant from the
	// coordinator-controlled authority, persist the action identity/digest in
	// the durable send ledger, and honour surface quarantine (G1–G3/G5).
	//
	// Authority is that scoped-grant source. nil fails effects closed: without
	// a verifiable grant no effect leaves this process. A caller-supplied
	// `approval` object is never authority.
	Authority GrantAuthority
	// EnforcerID names this gateway in each grant's audience_enforcer_ids.
	// Empty defaults to "enforcer-halgw".
	EnforcerID string
	// Ledger is the directory for the durable send ledger (CT08/CT28). Effect
	// sends are refused when it is empty (fail closed) or when the ledger
	// cannot be opened (host/state loss quarantines unresolved effects; an
	// empty new ledger never authorizes blind replay).
	Ledger string
	// LedgerIdentity pins the expected ledger installation identity. When set
	// and the on-disk ledger carries a different identity, effects are refused
	// until an operator reconciles (a restored ledger from another host must
	// not authorize sends under this host's authority).
	LedgerIdentity string
	// QuarantineWindow is G3's hold window from a stop/revocation receipt. It
	// is floored at MinQuarantineWindow (5000 ms); zero uses the floor.
	QuarantineWindow time.Duration
	// ObservedStopped reports an independent observation of stopped/released
	// state for an endpoint surface (G4, FNDW6-04). The second result says
	// whether an observation exists at all; admission runs ValidStopEvidence
	// on the returned record (source/provenance + freshness), so a bare bool
	// or an unvalidated source can never admit. nil means a quarantined
	// surface can never be admitted by observation and stays refused.
	ObservedStopped func(endpoint string) (StopEvidence, bool)
	// Now overrides the clock. Tests set it; nothing else should.
	Now func() time.Time

	// ---- registry identity/route binding (Phase 5, wave 7) ----
	//
	// The raw /list probe is only the transport observation source. When
	// Roster is set, the adapter syncs the registry projection from it on
	// every roster tick and resolves every endpoint through the registry:
	// offers include only Available objects, withdrawn objects are refused
	// immediately (even while the probe answers), and mediation hands the
	// registry-observed generation — never a caller-supplied one — to the
	// grant checks. nil keeps the legacy probe-only behaviour.
	Roster registry.Source
	// Registry is the projection Store to sync Roster into (and to read for
	// offers/verification). nil lets the adapter own an in-memory store. A
	// composition may inject a store shared with placement so both read one
	// projection.
	Registry *registry.Store

	// Sessions installs the Phase-6 camera/stream session manager on this
	// adapter. nil keeps the legacy behaviour exactly: pooled device verbs
	// unchanged and no session routing. When set, requests that declare a
	// `session_op` are routed through the session layer; the manager must be
	// constructed with the same authority/registry/enforcer the composition
	// installs (single-projection discipline is validated at construction).
	Sessions *SessionManager
}

// Register advertises the three lanes for every endpoint halgw can currently
// reach, and keeps that set honest on a ticker.
//
// ctx is the lifetime of the ticker, following adapters/llamaswap: an adapter
// still probing a fleet after its fabric is closed is a goroutine leak in every
// test that registers one.
//
// An unreachable fleet is a warning, not a refusal — the pads are mobile by
// design and the ticker corrects the advert within Refresh of one coming back.
func Register(ctx context.Context, f *fabric.Fabric, cfg Config) error {
	a, err := newAdapter(f, cfg)
	if err != nil {
		return err
	}
	if _, err := a.refresh(ctx); err != nil {
		a.log.Warn("fabric/halgw: fleet unknown at register", "url", a.cfg.URL, "err", err)
	}
	if _, err := a.syncRoster(ctx); err != nil {
		a.log.Warn("fabric/halgw: registry unknown at register", "url", a.cfg.URL, "err", err)
	}
	if err := a.provide(); err != nil {
		return err
	}
	go a.poll(ctx)
	return nil
}

type endpoint struct {
	Name    string `json:"endpoint"`
	Kind    string `json:"kind"`
	Node    string `json:"node"`
	Service string `json:"service"`
	// Reachable is halgw's own liveness probe, not ours: it is the one place
	// allowed to send a verb twice, and duplicating it here would be a second
	// probe of the same door on a different schedule.
	Reachable bool `json:"reachable"`
}

type adapter struct {
	f   *fabric.Fabric
	cfg Config
	log *slog.Logger

	// mu guards eps and fails: poll writes them on the ticker while every
	// placed handler reads the roster.
	mu sync.Mutex
	// eps is the last reachable roster, sorted by name so refresh can compare
	// it with slices.Equal — an unsorted list makes "changed" true on every
	// tick and republishes the whole advert for a fleet that never moved.
	eps []endpoint
	// fails counts consecutive /list failures. See probeGiveUp.
	fails int

	// auth is the send-boundary grant authority (Phase 5). enforcer is this
	// gateway's audience name. guard holds surface quarantine state (G1–G4).
	// ledger is the durable send ledger, opened lazily on the first effect
	// send; nil when Config.Ledger is empty (effects refused, fail closed).
	auth     GrantAuthority
	enforcer string
	now      func() time.Time
	guard    *surfaceGuard
	ledger   *sendLedger

	// reg is the registry projection this adapter verifies sends against;
	// roster is the feed that populates it; regState carries the last sync
	// outcome (a regressed/wedged feed is loud, never silent).
	reg      *registry.Store
	roster   registry.Source
	regState regState

	// sessions is the installed Phase-6 session manager (nil = legacy).
	sessions *SessionManager
}

// probeGiveUp is how many consecutive failed roster reads make this adapter
// stop believing its own last answer, matching adapters/llamaswap. Three at
// refreshEvery is 90 s. Keeping the roster across a restart of halgw is worth
// it — it is a loopback process and comes back fast — but keeping it forever
// means a fleet that has been off the network all afternoon still looks placed.
const probeGiveUp = 3

// onRoster reports whether ep is somewhere this adapter currently believes it
// can reach. False for every endpoint once the roster has been given up on.
func (a *adapter) onRoster(ep string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.ContainsFunc(a.eps, func(e endpoint) bool { return e.Name == ep })
}

func (a *adapter) kindOf(ep string) (string, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, e := range a.eps {
		if e.Name == ep {
			return e.Kind, true
		}
	}
	return "", false
}

func newAdapter(f *fabric.Fabric, cfg Config) (*adapter, error) {
	if cfg.URL == "" {
		cfg.URL = defaultURL
	}
	cfg.URL = strings.TrimSuffix(cfg.URL, "/")
	if cfg.Token == "" {
		b, err := os.ReadFile(filepath.Join(os.Getenv("HOME"), ".config", "fleethub.token"))
		if err != nil {
			return nil, &fabric.Error{Code: fabric.ErrUnauthorized.Code,
				Message: "fabric/halgw: no token: " + err.Error(),
				Hint:    "set Config.Token, or run host/hub/fleethub.py once to mint ~/.config/fleethub.token"}
		}
		cfg.Token = strings.TrimSpace(string(b))
	}
	if cfg.HTTP == nil {
		// Not http.DefaultClient: a wedged pad behind a wedged halgw would
		// otherwise hold a fabric worker slot with no deadline of its own.
		cfg.HTTP = &http.Client{Timeout: callTimeout}
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	if cfg.Refresh <= 0 {
		cfg.Refresh = refreshEvery
	}
	if cfg.EnforcerID == "" {
		cfg.EnforcerID = "enforcer-halgw"
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	a := &adapter{f: f, cfg: cfg, log: cfg.Log,
		auth: cfg.Authority, enforcer: cfg.EnforcerID, now: now}
	a.guard = newSurfaceGuard(cfg.QuarantineWindow, now, cfg.ObservedStopped)
	if cfg.Ledger != "" {
		a.ledger = newSendLedger(cfg.Ledger, cfg.LedgerIdentity, now, cfg.Log)
	}
	if cfg.Registry != nil {
		a.reg = cfg.Registry
	} else {
		reg, err := registry.Open("")
		if err != nil {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
				Message: "fabric/halgw: registry store: " + err.Error()}
		}
		a.reg = reg
	}
	a.roster = cfg.Roster
	if cfg.Sessions != nil {
		// The session manager must recheck the same projection the adapter
		// gates on; a manager built over a different store would read a
		// different generation world (single-projection discipline).
		if sm := cfg.Sessions.Registry(); sm != nil && a.reg != nil && sm != a.reg {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
				Message: "fabric/halgw: session manager registry differs from the adapter's projection"}
		}
		a.sessions = cfg.Sessions
	}
	if a.registryEnabled() {
		// FNDW7-02: when the adapter gates on a registry projection, an
		// authority that declares a projection must read the same store —
		// mismatched generation sources would refuse sends transiently and
		// spuriously. Authorities without a declared projection are
		// document-closed (see RequireSingleProjection).
		if err := RequireSingleProjection(a.reg, cfg.Authority); err != nil {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
				Message: err.Error()}
		}
	}
	return a, nil
}

// ---- roster --------------------------------------------------------------

// refresh re-reads GET /list and reports whether the reachable set moved.
func (a *adapter) refresh(ctx context.Context) (bool, error) {
	var out struct {
		Endpoints []endpoint `json:"endpoints"`
	}
	if err := a.get(ctx, "/list", &out); err != nil {
		return false, err
	}
	eps := make([]endpoint, 0, len(out.Endpoints))
	for _, e := range out.Endpoints {
		if e.Reachable && e.Name != "" {
			eps = append(eps, e)
		}
	}
	slices.SortFunc(eps, func(x, y endpoint) int { return strings.Compare(x.Name, y.Name) })
	a.mu.Lock()
	defer a.mu.Unlock()
	a.fails = 0
	if slices.Equal(eps, a.eps) {
		return false, nil
	}
	a.eps = eps
	return true, nil
}

// probeFailed records one failed roster read and reports whether the advert has
// to be republished because of it. fabric has no retract and ProvideAll refuses
// an empty set, so dropping the roster cannot take the advert off the wire —
// what it does is make onRoster refuse, which is the half that actually keeps a
// task off a fleet that is not there.
func (a *adapter) probeFailed() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.fails++
	if a.fails < probeGiveUp || len(a.eps) == 0 {
		return false
	}
	a.eps = nil
	return true
}

func (a *adapter) poll(ctx context.Context) {
	t := time.NewTicker(a.cfg.Refresh)
	defer t.Stop()
	pending := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			changed := false
			if a.registryEnabled() {
				// A regressed/wedged feed is refused loudly inside syncRoster
				// and changes nothing; a moved offer set owes a republish.
				if rc, rerr := a.syncRoster(ctx); rerr == nil {
					changed = rc
				}
			}
			c2, err := a.refresh(ctx)
			if err != nil {
				a.log.Warn("fabric/halgw: roster", "url", a.cfg.URL, "err", err)
				changed = a.probeFailed() || changed
			}
			changed = changed || c2
			if !changed && !pending {
				continue
			}
			// A failed publish leaves the previous roster claim on the wire, so
			// the republish is owed until it lands.
			pending = a.provide() != nil
		}
	}
}

// attrs is one advert instance: what §8 filters and scores on.
func (a *adapter) attrs(e endpoint) map[string]string {
	m := map[string]string{"endpoint": e.Name, "kind": e.Kind}
	if e.Node != "" {
		m["node"] = e.Node
	}
	if e.Service != "" {
		m["service"] = e.Service
	}
	// Node first, endpoint second: a fact about the hardware reaches both of
	// that pad's doors, and a fact about one door still wins on that door.
	maps.Copy(m, a.cfg.Attrs[e.Node])
	maps.Copy(m, a.cfg.Attrs[e.Name])
	return m
}

// provide publishes all three lanes. Every lane advertises every endpoint:
// which verbs a given door actually has is hal_describe's answer and changes
// with firmware, so encoding it in the advert would be a promise this package
// cannot keep across a reboot. A verb the device does not have comes back
// NOT_FOUND from the device itself, which is the honest source.
func (a *adapter) provide() error {
	a.mu.Lock()
	eps := slices.Clone(a.eps)
	a.mu.Unlock()
	// The raw probe roster is the transport observation; when the adapter is
	// registry-bound, only endpoints the projection currently offers are
	// advertised (withdrawal reaches the advert immediately, even while the
	// probe still answers).
	offered := a.filterOffered(eps)
	// Not fatal: the pads are mobile by design and poll corrects this within
	// Refresh of one coming back. But it is the one state where this adapter is
	// registered, healthy and advertising nothing at all, and saying so is the
	// whole difference between that and a worker that heartbeats forever and is
	// never placed on. cmd/fabric-worker's pick refuses exactly this shape at
	// the flag and cannot catch it here: the flag resolved fine, and what is
	// empty is the fleet.
	if len(offered) == 0 {
		if a.registryEnabled() {
			a.log.Warn("fabric/halgw: registry offers no endpoint; advertising nothing",
				"url", a.cfg.URL, "probe_endpoints", len(eps),
				"hint", "every probed endpoint is unknown or withdrawn in the registry projection")
		} else {
			a.log.Warn("fabric/halgw: no endpoint is reachable; advertising nothing",
				"url", a.cfg.URL, "hint", "the worker is healthy and serves none of the three device lanes")
		}
		if a.cfg.Withdraw != nil {
			for _, lane := range []string{CapQuery, CapCommand, CapAdmin} {
				if err := a.cfg.Withdraw(lane); err != nil {
					return err
				}
			}
		}
	}
	for _, lane := range []struct {
		name       string
		risk       fabric.Risk
		side       fabric.SideEffect
		idempotent bool
	}{
		// Idempotent only on the read lane. Invariant XII: a lost lease may
		// re-run a query, and must never re-run apps.launch or ptz.
		{CapQuery, fabric.RiskReadOnly, fabric.SideEffectNone, true},
		{CapCommand, fabric.RiskMediumWrite, fabric.SideEffectExternal, false},
		{CapAdmin, fabric.RiskDangerous, fabric.SideEffectDestructive, false},
	} {
		caps := make([]fabric.Capability, 0, len(offered))
		for _, e := range offered {
			caps = append(caps, fabric.Capability{
				Name:       lane.name,
				Attrs:      a.attrs(e),
				Requires:   fabric.Resources{"cpu_milli": cpuMilli},
				Idempotent: lane.idempotent,
				Risk:       lane.risk,
				SideEffect: lane.side,
				Timeout:    callTimeout,
			})
		}
		if len(caps) == 0 {
			// ProvideAll refuses an empty set, and it is right to: an advert
			// with no instance is not "nothing reachable", it is a capability
			// nobody can be placed on. With no fleet there is nothing to say.
			continue
		}
		if err := fabric.ProvideAll(a.f, caps, a.handler(lane.name)); err != nil {
			return err
		}
	}
	return nil
}

// ---- the handler ---------------------------------------------------------

func (a *adapter) handler(lane string) func(context.Context, *structpb.Struct) (*structpb.Struct, error) {
	return func(ctx context.Context, in *structpb.Struct) (*structpb.Struct, error) {
		fields := in.GetFields()
		// Session intents (session-shaped requests) never ride pooled device
		// verbs: when a session manager is installed and the request declares
		// a session_op, route it to the session layer before any lane/verb
		// classification.
		if a.sessions != nil && fields["session_op"] != nil &&
			fields["session_op"].GetStringValue() != "" {
			return a.sessionRequest(ctx, fields)
		}
		method := fields["method"].GetStringValue()
		if method == "" {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code, Field: "method",
				Message: "fabric/halgw: " + lane + " needs a method"}
		}
		// The lane check is the gate, not decoration. §14 classifies a NAME, so
		// a request that could name system.reboot on device.query would be a
		// hole straight through the approval gate.
		if got := LaneOf(method); got != lane {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code, Field: "method",
				Message: "fabric/halgw: " + method + " is not on " + lane +
					" (dedicated lane " + got + ")",
				Hint: "it is classified " + got}
		}
		// Placed is §8's chosen instance on the task lane and nil on the
		// Command lane, where nothing was reserved and the caller must address
		// the endpoint itself.
		//
		// If both name an endpoint and they disagree, refuse. Preferring either
		// one silently is worse than failing: §8 booked the resources on the
		// placed pad, the caller wrote the request against its own, and media.play
		// landing on the wrong glass is not a thing that reports itself.
		ep, asked := fabric.Placed(ctx)["endpoint"], fields["endpoint"].GetStringValue()
		if ep != "" && asked != "" && ep != asked {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code, Field: "endpoint",
				Message: "fabric/halgw: placed on " + ep + " but the request names " + asked,
				Hint:    "drop the endpoint field and pin with fabric.Attr(\"node\", …), or Do it on the Command lane"}
		}
		if ep == "" {
			ep = asked
		}
		if ep == "" {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code, Field: "endpoint",
				Message: "fabric/halgw: no endpoint",
				Hint:    "name one in the request, or place with fabric.Attr(\"node\", …)"}
		}

		// actionID and kind are needed by the send ledger and the surface
		// guard on the effect lanes; on the query lane they stay unused.
		actionID := fields["action_id"].GetStringValue()
		kind := "hal"
		if k, ok := a.kindOf(ep); ok {
			kind = k
		}

		// A roster this adapter no longer believes in is a refusal, not a
		// three-minute HTTP timeout. fabric has no retract, so a dead halgw
		// leaves the last advert on the wire until this process exits; this is
		// where that advert stops being taken at its word.
		if !a.onRoster(ep) {
			return nil, &fabric.Error{Code: fabric.ErrWorkerLost.Code, Retryable: true,
				Message: "fabric/halgw: " + ep + " is not on the reachable roster",
				Hint:    "halgw's /list no longer reports it; the advert is stale until the next refresh"}
		}
		// The registry gate: even when the raw probe still answers, an object
		// that is unknown or withdrawn in the registry projection is refused —
		// offer nothing, send nothing.
		if err := a.registryGate(ctx, ep); err != nil {
			return nil, err
		}
		contract := ContractOf(method)
		if !contract.Supported {
			return nil, &fabric.Error{Code: fabric.ErrNotFound.Code, Field: "method",
				Message: "fabric/halgw: " + method + " is not a reviewed gateway method",
				Hint:    "refresh the method contract before dispatching firmware extensions"}
		}
		if contract.Mode == ModeStream {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code, Field: "method",
				Message: "fabric/halgw: " + method + " is a stream",
				Hint:    "use the dedicated stream adapter; pooled device.command never carries subscriptions"}
		}
		if kind, ok := a.kindOf(ep); ok && contract.Door != kind {
			return nil, &fabric.Error{Code: fabric.ErrSchemaMismatch.Code, Field: "endpoint",
				Message: "fabric/halgw: " + method + " belongs to the " + contract.Door +
					" door, but " + ep + " is " + kind,
				Hint: "place against an endpoint with the matching kind attribute"}
		}

		// ---- the checked seam (Phase 5; G5) -------------------------------
		// Every non-query actuation funnels through mediate before the wire:
		// scoped-grant + digest/expiry verification, the durable send ledger,
		// and the renderer-surface guard. This is the one mediation point; the
		// code below it is reached only when mediation says ready. A
		// caller-supplied approval object is never consulted as authority.
		if lane != CapQuery {
			ready, dup, err := a.mediate(ctx, lane, ep, method, kind, fields)
			if err != nil {
				return nil, err
			}
			if !ready {
				// A duplicate same-ID request: the recorded status is the
				// answer; nothing is newly sent (CT08).
				return structpb.NewStruct(dup)
			}
		}

		body := map[string]any{"endpoint": ep, "method": method}
		if want := fields["boot_id"].GetStringValue(); want != "" {
			// This must travel with dispatch.  Asking /describe here and /call
			// below created a reboot window in which a stale scene was accepted.
			body["expected_boot_id"] = want
		}
		if args := fields["args"].GetStructValue(); args != nil {
			body["args"] = args.AsMap()
		}
		if ms := fields["timeout_ms"].GetNumberValue(); ms > 0 {
			body["timeout_ms"] = int64(ms)
		}
		for _, name := range []string{"action_id", "expires_at_ms"} {
			if v := fields[name]; v != nil {
				if name == "action_id" && v.GetStringValue() != "" {
					body[name] = v.GetStringValue()
				} else if name == "expires_at_ms" && v.GetNumberValue() > 0 {
					body[name] = int64(v.GetNumberValue())
				}
			}
		}
		if digest := fields["request_digest"].GetStringValue(); digest != "" {
			body["request_digest"] = digest
		}
		if p := fields["preconditions"].GetStructValue(); p != nil {
			body["preconditions"] = p.AsMap()
		}
		if approval := fields["approval"].GetStructValue(); approval != nil {
			body["approval"] = approval.AsMap()
		}
		var res struct {
			OK       bool           `json:"ok"`
			MS       float64        `json:"ms"`
			BootID   string         `json:"boot_id"`
			ActionID string         `json:"action_id"`
			Digest   string         `json:"request_digest"`
			Receipt  map[string]any `json:"receipt"`
			Fence    bool           `json:"fence"`
			Result   map[string]any `json:"result"`
			Error    halErr         `json:"error"`
		}
		if err := a.post(ctx, "/call", body, &res); err != nil {
			if lane != CapQuery {
				// Dispatch may already have happened; record the uncertainty
				// durably (and quarantine renderer surfaces, G3) before the
				// at-most-once answer leaves.
				a.settleOutcome(actionID, StatusUncertain, nil, ep, method, kind)
			}
			return nil, callTransportError(lane, ep+" "+method, err)
		}
		if !res.OK {
			if lane != CapQuery {
				a.settleOutcome(actionID, StatusRejected, res.Error.Receipt, ep, method, kind)
			}
			if res.Fence {
				// A busy answer for a fenced /call is halgw's pre-dispatch boot
				// fence refusal, not a presentation lease conflict.  Keep both
				// identities in the message the gateway supplied.
				return nil, &fabric.Error{Code: fabric.ErrLeaseLost.Code, Field: "boot_id",
					Message: "fabric/halgw: " + ep + " rebooted: " + res.Error.Message,
					Hint:    "re-stage assets and re-acquire the scene; the reply's boot_id is the new fence"}
			}
			return nil, res.Error.toFabric(lane, ep+" "+method)
		}
		if lane != CapQuery {
			a.settleOutcome(actionID, StatusSent, res.Receipt, ep, method, kind)
		}
		out := map[string]any{"endpoint": ep, "method": method, "ms": res.MS}
		if res.ActionID != "" {
			out["action_id"] = res.ActionID
		}
		if res.Digest != "" {
			out["request_digest"] = res.Digest
		}
		if res.Receipt != nil {
			out["receipt"] = res.Receipt
		}
		if res.Result != nil {
			out["result"] = res.Result
		}
		if res.BootID != "" {
			out["boot_id"] = res.BootID
		}
		return structpb.NewStruct(out)
	}
}

// callTransportError handles the one ambiguity the HTTP client cannot answer:
// after a POST /call returns a transport error, the gateway may already have
// written the frame to hardware.  Queries remain retryable.  Commands and
// admin calls are at-most-once and therefore must not be reported as a generic
// retryable worker loss, which would invite a duplicate external effect.
func callTransportError(lane, what string, err error) error {
	if lane == CapQuery {
		return err
	}
	fe, ok := err.(*fabric.Error)
	if !ok || fe.Code != fabric.ErrWorkerLost.Code {
		return err
	}
	return &fabric.Error{Code: fabric.ErrInterruptedNonIdempotent.Code,
		Message: "fabric/halgw: " + what + ": gateway transport interrupted; dispatch may have happened",
		Hint:    "at-most-once: do not re-send; inspect device state before recovery"}
}

// ---- errors --------------------------------------------------------------

// halErr is host/halgw/halgw.py's classify() shape, the one error form every
// transport in that fleet is folded into.
type halErr struct {
	Category  string         `json:"category"`
	Message   string         `json:"message"`
	Retryable bool           `json:"retryable"`
	Holder    string         `json:"holder"`
	Source    string         `json:"source"`
	Code      int            `json:"code"`
	Receipt   map[string]any `json:"receipt"`
}

// toFabric maps halgw's five categories onto §4.2's thirteen codes. Invariant
// VIII: a device failure is never a bare string, it says which of the thirteen
// it is.
//
// The lane is an argument because of the one row that depends on it. A
// transient failure of a READ may be retried; a transient failure of a COMMAND
// may not, because at-most-once means a timeout is indistinguishable from a
// slow success and the retry would run apps.launch twice (Invariant XII). That
// is INTERRUPTED_NON_IDEMPOTENT, which is exactly what §5.3 calls it.
func (e halErr) toFabric(lane, what string) error {
	msg := "fabric/halgw: " + what + ": " + e.Message
	receiptHint := ""
	if e.Receipt != nil {
		if b, err := json.Marshal(e.Receipt); err == nil {
			receiptHint = " receipt=" + string(b)
		}
	}
	switch e.Category {
	case "unsupported", "not_found":
		return &fabric.Error{Code: fabric.ErrNotFound.Code, Message: msg,
			Hint: "hal_describe lists what this firmware actually has"}
	case "denied":
		return &fabric.Error{Code: fabric.ErrUnauthorized.Code, Message: msg}
	case "busy":
		// halgw holds no leases on purpose: fleethub owns the presentation
		// lease on every pad and renews it. "lease held by fleethub" is the
		// intended answer, not a fault, so it maps to the lease code with the
		// holder named rather than to a generic failure.
		h := e.Holder
		if h == "" {
			h = "an unnamed controller"
		}
		return &fabric.Error{Code: fabric.ErrLeaseLost.Code, Message: msg,
			Hint: "held by " + h + "; halgw never steals a lease"}
	case "transient":
		if lane == CapQuery {
			return &fabric.Error{Code: fabric.ErrTimeout.Code, Retryable: true, Message: msg + receiptHint}
		}
		return &fabric.Error{Code: fabric.ErrInterruptedNonIdempotent.Code, Message: msg + receiptHint,
			Hint: "at-most-once: a timeout cannot be told from a slow success, so this is not re-sent"}
	default:
		// §4.2 names SCHEMA_MISMATCH as what a failure outside the thirteen
		// decodes to. A device that rejected its arguments is literally that;
		// one that failed for its own reason keeps its own words in Message.
		return &fabric.Error{Code: fabric.ErrSchemaMismatch.Code, Message: msg,
			Hint: "device category " + e.Category}
	}
}

// ---- transport -----------------------------------------------------------

func (a *adapter) get(ctx context.Context, path string, out any) error {
	// allow502 is false here on purpose. 502 is how halgw returns a classify()
	// result for ONE endpoint; on /list it means the gateway itself is broken,
	// and decoding that body would turn a broken gateway into "fleet empty" —
	// a silent, total, plausible-looking outage.
	return a.do(ctx, http.MethodGet, path, nil, out, false)
}

func (a *adapter) post(ctx context.Context, path string, body, out any) error {
	b, err := json.Marshal(body)
	if err != nil {
		return &fabric.Error{Code: fabric.ErrSchemaMismatch.Code, Message: "fabric/halgw: " + err.Error()}
	}
	return a.do(ctx, http.MethodPost, path, b, out, true)
}

// do treats halgw's own 502 as a normal answer: it is how classify() reaches
// the caller, and the body is the error taxonomy this package exists to map.
func (a *adapter) do(ctx context.Context, method, path string, body []byte, out any, allow502 bool) error {
	// A nil body must stay a nil io.Reader: a typed-nil *bytes.Reader in the
	// interface makes net/http send Content-Length: 0 on the GET.
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	rc, err := http.NewRequestWithContext(ctx, method, a.cfg.URL+path, r)
	if err != nil {
		return &fabric.Error{Code: fabric.ErrSchemaMismatch.Code, Message: "fabric/halgw: " + err.Error()}
	}
	if body != nil {
		rc.Header.Set("Content-Type", "application/json")
	}
	rc.Header.Set("X-Fleet-Token", a.cfg.Token)
	resp, err := a.cfg.HTTP.Do(rc)
	if err != nil {
		// halgw is not up. Retryable: it is a loopback systemd-ish process, not
		// the fleet, so nothing on hardware was touched by this failure.
		return &fabric.Error{Code: fabric.ErrWorkerLost.Code, Retryable: true,
			Message: "fabric/halgw: " + method + " " + path + ": " + err.Error(),
			Hint:    "is host/halgw/halgw.py listening on " + a.cfg.URL + "?"}
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized {
		return &fabric.Error{Code: fabric.ErrUnauthorized.Code,
			Message: "fabric/halgw: " + resp.Status, Hint: "X-Fleet-Token does not match halgw's"}
	}
	if resp.StatusCode != http.StatusOK && !(allow502 && resp.StatusCode == http.StatusBadGateway) {
		return &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
			Message: "fabric/halgw: " + method + " " + path + ": " + resp.Status}
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return &fabric.Error{Code: fabric.ErrSchemaMismatch.Code,
			Message: "fabric/halgw: undecodable reply from " + path + ": " + err.Error()}
	}
	return nil
}
