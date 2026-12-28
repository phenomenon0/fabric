package halgw

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"google.golang.org/protobuf/types/known/structpb"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (fn roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func quiet() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// fake is host/halgw/halgw.py's three routes, recorded. The pads are on
// 10.0.40.0/24 behind a routing gap that has been open since the island
// restore, so the real gateway cannot be reached from here; what can be
// pinned without it is every decision this package makes ABOUT a reply, which
// is all of them.
type fake struct {
	*httptest.Server
	bootID string
	// calls is every method that passed /call's atomic fence, in order.
	calls []string
	// expectedBootIDs records the wire-level fence.  There must be no separate
	// /describe read between this check and the simulated dispatch.
	expectedBootIDs []string
	actionIDs       []string
	digests         []string
	expires         []int64
	describes       int
	reply           map[string]any   // /call's body; nil means a plain ok
	eps             []map[string]any // the roster /list returns; mutable
	listStatus      int              // non-zero overrides /list's status
}

func newFake(t *testing.T, endpoints ...map[string]any) *fake {
	t.Helper()
	f := &fake{bootID: "boot-1"}
	mux := http.NewServeMux()
	f.eps = endpoints
	mux.HandleFunc("/list", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Fleet-Token") != "tok" {
			w.WriteHeader(401)
			json.NewEncoder(w).Encode(map[string]any{"ok": false})
			return
		}
		if f.listStatus != 0 {
			w.WriteHeader(f.listStatus)
		}
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "endpoints": f.eps})
	})
	mux.HandleFunc("/describe", func(w http.ResponseWriter, r *http.Request) {
		f.describes++
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "boot_id": f.bootID, "build": "0.1-6"})
	})
	mux.HandleFunc("/call", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Method         string `json:"method"`
			ExpectedBootID string `json:"expected_boot_id"`
			ActionID       string `json:"action_id"`
			Digest         string `json:"request_digest"`
			Expires        int64  `json:"expires_at_ms"`
		}
		json.NewDecoder(r.Body).Decode(&body)
		f.expectedBootIDs = append(f.expectedBootIDs, body.ExpectedBootID)
		f.actionIDs = append(f.actionIDs, body.ActionID)
		f.digests = append(f.digests, body.Digest)
		f.expires = append(f.expires, body.Expires)
		if body.ExpectedBootID != "" && body.ExpectedBootID != f.bootID {
			w.WriteHeader(http.StatusBadGateway)
			json.NewEncoder(w).Encode(map[string]any{"ok": false, "fence": true, "boot_id": f.bootID,
				"error": map[string]any{"category": "busy", "message": "boot_id " + f.bootID + ", not " + body.ExpectedBootID}})
			return
		}
		f.calls = append(f.calls, body.Method)
		out := map[string]any{}
		if f.reply == nil {
			out = map[string]any{"ok": true, "ms": 12.0, "result": map[string]any{"unix_ms": 1.0}}
		} else {
			for k, v := range f.reply {
				out[k] = v
			}
		}
		out["boot_id"] = f.bootID
		if ok, _ := out["ok"].(bool); !ok {
			w.WriteHeader(502)
		}
		json.NewEncoder(w).Encode(out)
	})
	f.Server = httptest.NewServer(mux)
	t.Cleanup(f.Close)
	return f
}

func pad(node, kind string) map[string]any {
	return map[string]any{
		"endpoint": "hal://fleet/" + node + "/" + kind, "kind": kind,
		"node": node, "service": "nodehald", "reachable": true,
	}
}

func openFabric(t *testing.T) *fabric.Fabric {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	dir := t.TempDir()
	f, err := fabric.Open(ctx, fabric.Config{
		Node: "omen", Objects: dir, Store: filepath.Join(dir, "fabric.db"), Log: quiet(),
		Resources: fabric.Resources{"cpu_milli": 8000},
	})
	if err != nil {
		cancel()
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close(); cancel() })
	return f
}

func register(t *testing.T, f *fabric.Fabric, s *fake, cfg Config) *adapter {
	t.Helper()
	cfg.URL, cfg.Token = s.URL, "tok"
	if cfg.Log == nil {
		cfg.Log = quiet()
	}
	if cfg.Authority == nil {
		// The Phase-5 checked seam refuses effects without a grant authority.
		// These transport/roster/lane tests are not about authority, so the
		// test double stands in for a coordinator that already vetted the
		// task; authority semantics have their own strict fixtures.
		cfg.Authority = permissiveAuthority{}
	}
	if cfg.Ledger == "" {
		cfg.Ledger = filepath.Join(t.TempDir(), "sendledger")
	}
	if cfg.Now == nil {
		// Deterministic adapter clock: effect mediation (expiry, ledger,
		// quarantine) must not depend on wall time in tests. The fixture
		// grant windows (grants.json) sit around this instant.
		cfg.Now = func() time.Time { return time.UnixMilli(1757000500000) }
	}
	a, err := newAdapter(f, cfg)
	if err != nil {
		t.Fatalf("newAdapter: %v", err)
	}
	if _, err := a.refresh(context.Background()); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if err := a.provide(); err != nil {
		t.Fatalf("provide: %v", err)
	}
	return a
}

// permissiveAuthority is the test double for a coordinator that has already
// vetted the task: every grant resolves to a wildcard grant (see
// ScopedGrant.wildcard — unexported, test-only, JSON-invisible), so effect
// sends still exercise proof identity, the durable ledger and the surface
// guard without making transport tests into authority tests.
type permissiveAuthority struct{}

func (permissiveAuthority) Grant(_ context.Context, id string) (*ScopedGrant, error) {
	return &ScopedGrant{GrantID: id, wildcard: true}, nil
}
func (permissiveAuthority) ObservedGeneration(context.Context, string) (string, bool, error) {
	return "", true, nil
}
func (permissiveAuthority) RevocationEpoch(context.Context, string) (uint64, error) { return 0, nil }
func (permissiveAuthority) Lease(context.Context, string) (uint64, uint64, bool, error) {
	return 0, 0, true, nil
}

// effectProofs is the identity an effectful send needs at the checked seam:
// durable action identity + canonical digest + expiry + a grant claim. A
// distinct action id per call keeps the send ledger from treating two calls in
// one test as one logical action.
func effectProofs(actionID string) map[string]any {
	return map[string]any{
		"action_id":      actionID,
		"request_digest": "sha256:" + strings.Repeat("a", 64),
		"expires_at_ms":  time.Now().Add(2 * time.Minute).UnixMilli(),
		"grant_id":       "grant-" + actionID,
	}
}

// mergeMaps overlays extra fields onto a base request map.
func mergeMaps(base, extra map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range base {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

func call(t *testing.T, a *adapter, lane string, req map[string]any) (*structpb.Struct, error) {
	t.Helper()
	in, err := structpb.NewStruct(req)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	return a.handler(lane)(context.Background(), in)
}

// ---- the classification --------------------------------------------------

// An unknown verb is the case this table exists for. Firmware on this fleet is
// mixed by default (halgw's own comment says so), so a pad that grows a verb
// nobody here has heard of is the NORMAL state, not an edge case — and the
// wrong answer to it is a reboot that no human approved.
func TestAnUnknownVerbIsGatedNotRun(t *testing.T) {
	for _, m := range []string{"system.wipe", "flash.firmware", "totally.new", "x"} {
		if got := LaneOf(m); got != CapAdmin {
			t.Errorf("LaneOf(%q) = %s, want %s: an unrecognised verb must fail closed", m, got, CapAdmin)
		}
	}
}

func TestMethodContractsKeepStreamsAndPrivacyOnExplicitPaths(t *testing.T) {
	if got := LaneOf("input.subscribe"); got != CapStream {
		t.Fatalf("input.subscribe lane = %s, want %s", got, CapStream)
	}
	if c := ContractOf("input.subscribe"); c.Mode != ModeStream || c.Door != "render" {
		t.Fatalf("stream contract = %+v", c)
	}
	if c := ContractOf("record"); c.Mode != ModeAdmin || !c.ApprovalRequired || c.Door != "cam" {
		t.Fatalf("record contract = %+v", c)
	}
	if c := ContractOf("wallconfig"); c.Lease != "presentation" || c.Door != "render" {
		t.Fatalf("wallconfig contract = %+v", c)
	}
}

func TestAStreamCannotRideThePooledCommandHandler(t *testing.T) {
	f := openFabric(t)
	s := newFake(t, pad("ipad-b", "render"))
	a := register(t, f, s, Config{})
	_, err := call(t, a, CapCommand, map[string]any{
		"endpoint": "hal://fleet/ipad-b/render", "method": "input.subscribe"})
	if err == nil || !strings.Contains(err.Error(), CapStream) {
		t.Fatalf("stream command err = %v, want dedicated stream lane", err)
	}
	if len(s.calls) != 0 {
		t.Fatalf("stream command reached gateway: %v", s.calls)
	}
}

func TestAnUnreviewedVerbCannotRideTheAdminHandler(t *testing.T) {
	f := openFabric(t)
	s := newFake(t, pad("ipad-b", "hal"))
	a := register(t, f, s, Config{})
	_, err := call(t, a, CapAdmin, map[string]any{
		"endpoint": "hal://fleet/ipad-b/hal", "method": "firmware.erase"})
	if err == nil || !strings.Contains(err.Error(), "not a reviewed gateway method") {
		t.Fatalf("unreviewed admin err = %v, want unsupported method", err)
	}
	if len(s.calls) != 0 {
		t.Fatalf("unreviewed method reached gateway: %v", s.calls)
	}
}

func TestActionProofFieldsReachGateway(t *testing.T) {
	f := openFabric(t)
	s := newFake(t, pad("ipad-b", "hal"))
	a := register(t, f, s, Config{})
	expiry := time.Now().Add(time.Minute).UnixMilli()
	req := mergeMaps(effectProofs("brightness-1"), map[string]any{
		"endpoint":      "hal://fleet/ipad-b/hal",
		"method":        "display.setBrightness",
		"preconditions": map[string]any{},
		"approval":      map[string]any{"grant": "test"},
		"expires_at_ms": expiry,
	})
	_, err := call(t, a, CapCommand, req)
	if err != nil {
		t.Fatalf("proof-bearing call: %v", err)
	}
	if got := s.actionIDs[len(s.actionIDs)-1]; got != "brightness-1" {
		t.Fatalf("action_id = %q, want brightness-1", got)
	}
	if got := s.digests[len(s.digests)-1]; got != "sha256:"+strings.Repeat("a", 64) {
		t.Fatalf("request_digest = %q, want caller proof", got)
	}
	if got := s.expires[len(s.expires)-1]; got != expiry {
		t.Fatalf("expires_at_ms = %d, want %d", got, expiry)
	}
}

// The three lanes are exclusive because §14 gates a capability NAME. A verb on
// two lanes is a verb that can be run through whichever one is not gated.
func TestNoVerbSitsOnTwoLanes(t *testing.T) {
	for m := range query {
		if admin[m] || known[m] {
			t.Errorf("%q is on the read lane and also on a write lane", m)
		}
		if LaneOf(m) != CapQuery {
			t.Errorf("LaneOf(%q) = %s, want %s", m, LaneOf(m), CapQuery)
		}
	}
	for m := range admin {
		if known[m] {
			t.Errorf("%q is classified dangerous and also runnable", m)
		}
		if LaneOf(m) != CapAdmin {
			t.Errorf("LaneOf(%q) = %s, want %s", m, LaneOf(m), CapAdmin)
		}
	}
	for m := range known {
		if LaneOf(m) != CapCommand {
			t.Errorf("LaneOf(%q) = %s, want %s", m, LaneOf(m), CapCommand)
		}
	}
}

// Invariant XII's own example, and the four verbs whose misclassification is
// the expensive one.
func TestTheDangerousVerbsAreOnTheGatedLane(t *testing.T) {
	// viz.invoke, eval and stream.touch are here because each is an escape
	// hatch, not a verb: an arbitrary selector against SpringBoard, arbitrary JS
	// in the app page, and a SpringBoard-wide touch tap respectively. Every one
	// of them can express every other verb in the table, so none can be safer
	// than the most dangerous thing it can carry — the same argument mesh.relay
	// is gated on.
	for _, m := range []string{"system.reboot", "apps.kill", "mesh.relay", "lease.steal",
		"asset.evict", "viz.invoke", "eval", "stream.touch", "schedule"} {
		if LaneOf(m) != CapAdmin {
			t.Errorf("LaneOf(%q) = %s, want %s", m, LaneOf(m), CapAdmin)
		}
	}
	// And §14 must actually gate that classification, or the lane is a label.
	f := openFabric(t)
	s := newFake(t, pad("ipad-b", "hal"))
	register(t, f, s, Config{})
	for _, c := range f.Advert().GetCaps() {
		if c.GetName() != CapAdmin {
			continue
		}
		if !needsApproval(c) {
			t.Fatalf("%s advertises risk=%q side_effect=%q, which §14 lets through",
				CapAdmin, c.GetRisk(), c.GetSideEffect())
		}
	}
	// The other two lanes must NOT be gated, or the whole fleet is unreachable
	// until the approval lane lands.
	for _, c := range f.Advert().GetCaps() {
		if c.GetName() == CapAdmin {
			continue
		}
		if needsApproval(c) {
			t.Errorf("%s is gated by §14; only %s should be", c.GetName(), CapAdmin)
		}
	}
}

// needsApproval is worker.NeedsApproval's rule, restated: risk at or above
// high_write, or a side effect that cannot be undone. Restated rather than
// imported because worker is not this package's dependency and the point of
// the check is that the ADVERT says the right thing, whoever reads it.
func needsApproval(c *fabricv0.Capability) bool {
	switch c.GetSideEffect() {
	case "destructive", "security_sensitive":
		return true
	}
	switch c.GetRisk() {
	case "high_write", "sensitive", "dangerous":
		return true
	}
	return false
}

// The lane check inside the handler is the gate, not decoration: without it a
// caller names system.reboot in a device.query request and the §14
// classification never runs, because dispatch happened on the name.
func TestTheGateCannotBeWalkedAroundByNamingAVerb(t *testing.T) {
	f := openFabric(t)
	s := newFake(t, pad("ipad-b", "hal"))
	a := register(t, f, s, Config{})

	_, err := call(t, a, CapQuery, map[string]any{
		"endpoint": "hal://fleet/ipad-b/hal", "method": "system.reboot"})
	if err == nil {
		t.Fatal("device.query ran system.reboot")
	}
	if len(s.calls) != 0 {
		t.Fatalf("the device was sent %v; a refused verb must never reach it", s.calls)
	}
	var fe *fabric.Error
	if !asFabric(err, &fe) || fe.Code != fabric.ErrSchemaMismatch.Code {
		t.Fatalf("err = %v, want SCHEMA_MISMATCH", err)
	}
	if !strings.Contains(fe.Hint, CapAdmin) {
		t.Errorf("hint = %q, want it to name the lane the verb belongs on", fe.Hint)
	}
}

// ---- the epoch fence -----------------------------------------------------

// research/08 §4: the device carries no epoch on the wire, so a verb planned
// before a reboot executes after it against a process that has forgotten every
// asset and scene it was promised. The gateway checks the fence and dispatches
// under one endpoint lock; the property that matters is that the refusal
// happens BEFORE dispatch.
func TestAFencedCallIsRefusedBeforeItReachesTheDevice(t *testing.T) {
	f := openFabric(t)
	s := newFake(t, pad("ipad-b", "render"))
	a := register(t, f, s, Config{})
	ep := "hal://fleet/ipad-b/render"

	// The pad reboots between the caller reading boot_id and using it.
	s.bootID = "boot-2"
	_, err := call(t, a, CapCommand, mergeMaps(effectProofs("scene-fence-1"), map[string]any{
		"endpoint": ep, "method": "scene.present", "boot_id": "boot-1"}))
	if err == nil {
		t.Fatal("a call fenced on a stale boot_id succeeded")
	}
	if len(s.calls) != 0 {
		t.Fatalf("the device was sent %v; the fence must refuse before dispatch", s.calls)
	}
	var fe *fabric.Error
	if !asFabric(err, &fe) || fe.Code != fabric.ErrLeaseLost.Code {
		t.Fatalf("err = %v, want LEASE_LOST", err)
	}
	if !strings.Contains(fe.Message, "boot-2") || !strings.Contains(fe.Message, "boot-1") {
		t.Errorf("message = %q, want both the expected and the found boot_id", fe.Message)
	}

	// Matching, it runs, and the reply hands back the fence for the next call.
	out, err := call(t, a, CapCommand, mergeMaps(effectProofs("scene-fence-2"), map[string]any{
		"endpoint": ep, "method": "scene.present", "boot_id": "boot-2"}))
	if err != nil {
		t.Fatalf("a call fenced on the current boot_id: %v", err)
	}
	if got := out.GetFields()["boot_id"].GetStringValue(); got != "boot-2" {
		t.Errorf("reply boot_id = %q, want boot-2 so the caller can fence the next one", got)
	}
	if len(s.calls) != 1 {
		t.Fatalf("device calls = %v, want exactly the one that passed the fence", s.calls)
	}
}

// /call now returns the identity captured by its atomic check-and-dispatch
// section.  No adapter-side /describe is allowed: it would reintroduce the
// exact TOCTOU this protocol closes.
func TestTheFenceHasNoSeparateDescribeTOCTOU(t *testing.T) {
	f := openFabric(t)
	s := newFake(t, pad("ipad-b", "hal"))
	a := register(t, f, s, Config{})
	ep := "hal://fleet/ipad-b/hal"
	s.bootID = "boot-9"

	out, err := call(t, a, CapQuery, map[string]any{"endpoint": ep, "method": "time.now"})
	if err != nil {
		t.Fatalf("time.now: %v", err)
	}
	if s.describes != 0 {
		t.Errorf("an unfenced call cost %d describes, want 0: /call returns its captured fence", s.describes)
	}
	if got := out.GetFields()["boot_id"].GetStringValue(); got != "boot-9" {
		t.Errorf("reply boot_id = %q, want boot-9", got)
	}
	if out.GetFields()["result"].GetStructValue().GetFields()["unix_ms"].GetNumberValue() != 1 {
		t.Errorf("the device's own result did not survive: %v", out.AsMap())
	}

	if _, err := call(t, a, CapQuery, map[string]any{
		"endpoint": ep, "method": "time.now", "boot_id": "boot-9"}); err != nil {
		t.Fatalf("fenced time.now: %v", err)
	}
	if s.describes != 0 {
		t.Errorf("a fenced call cost %d describes, want 0: fence and dispatch share /call", s.describes)
	}
	if got := s.expectedBootIDs; len(got) != 2 || got[0] != "" || got[1] != "boot-9" {
		t.Errorf("expected_boot_id wire values = %v, want [ boot-9]", got)
	}
	if len(s.calls) != 2 {
		t.Fatalf("device calls = %v, want two", s.calls)
	}
}

// §8 reserved the resources on the pad it placed; the request was written
// against whichever one the caller had in mind. Preferring either silently is
// how media.play lands on the wrong glass — a failure that does not report
// itself, because both pads answer ok.
func TestAPlacedTaskCannotBeRedirectedByTheRequest(t *testing.T) {
	f := openFabric(t)
	s := newFake(t, pad("ipad-b", "hal"), pad("ipad-e", "hal"))
	a := register(t, f, s, Config{})

	_ = a
	ctx := context.Background()

	// Placed is only set by a real placement, so this goes through §8: pinned to
	// ipad-b by attr, addressed to ipad-e in the body.
	_, err := await(t, ctx, f, CapCommand, map[string]any{
		"endpoint": "hal://fleet/ipad-e/hal", "method": "media.play"},
		fabric.Attr("node", "ipad-b"))
	if err == nil {
		t.Fatal("a request redirected a placed task to another pad")
	}
	if len(s.calls) != 0 {
		t.Fatalf("the device was sent %v; the disagreement must be refused", s.calls)
	}
	if !strings.Contains(err.Error(), "ipad-b") || !strings.Contains(err.Error(), "ipad-e") {
		t.Errorf("err = %v, want both endpoints named", err)
	}

	// Agreeing is not a disagreement, and neither is saying nothing.
	for i, body := range []map[string]any{
		{"endpoint": "hal://fleet/ipad-b/hal", "method": "media.play"},
		{"method": "media.play"},
	} {
		full := mergeMaps(effectProofs(fmt.Sprintf("placed-agree-%d", i+1)), body)
		if _, err := await(t, ctx, f, CapCommand, full, fabric.Attr("node", "ipad-b")); err != nil {
			t.Fatalf("%v: %v", body, err)
		}
	}
	if len(s.calls) != 2 {
		t.Fatalf("device calls = %v, want the two that agreed with their placement", s.calls)
	}
}

// await submits on the task lane — the only path that sets Placed — and blocks
// for the answer.
func await(t *testing.T, ctx context.Context, f *fabric.Fabric, lane string,
	body map[string]any, opts ...fabric.TaskOption) (*structpb.Struct, error) {
	t.Helper()
	in, err := structpb.NewStruct(body)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	id, err := fabric.Submit(ctx, f, lane, in, opts...)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	return fabric.Await[*structpb.Struct](ctx, f, id)
}

// ---- the error taxonomy --------------------------------------------------

// The one row of the table that depends on which lane the verb was on, and the
// reason the lane is an argument at all. At-most-once (halgw's own guarantee)
// means a timeout cannot be told from a slow success, so marking a timed-out
// apps.launch retryable is how a pad ends up launching twice — or rebooting
// twice, which is Invariant XII's own example.
func TestATimedOutCommandIsNotRetryableButATimedOutReadIs(t *testing.T) {
	e := halErr{Category: "transient", Message: "apps.launch timed out after 8.0s", Retryable: true}

	var fe *fabric.Error
	if !asFabric(e.toFabric(CapQuery, "x"), &fe) {
		t.Fatal("not a fabric error")
	}
	if fe.Code != fabric.ErrTimeout.Code || !fe.Retryable {
		t.Errorf("read lane: %s retryable=%v, want TIMEOUT retryable", fe.Code, fe.Retryable)
	}

	for _, lane := range []string{CapCommand, CapAdmin} {
		if !asFabric(e.toFabric(lane, "x"), &fe) {
			t.Fatal("not a fabric error")
		}
		if fe.Code != fabric.ErrInterruptedNonIdempotent.Code {
			t.Errorf("%s: code = %s, want INTERRUPTED_NON_IDEMPOTENT", lane, fe.Code)
		}
		if fe.Retryable {
			t.Errorf("%s: a timed-out at-most-once verb is retryable; it would run twice", lane)
		}
	}
}

// Once POST /call is handed to net/http, a connection loss cannot prove that
// halgw did not already write the endpoint frame.  This is distinct from a
// regular worker outage: the command/admin answer must carry the at-most-once
// ambiguity, while a query keeps its retryable worker-loss behaviour.
func TestGatewayTransportLossAfterCallIsNotRetryableForWrites(t *testing.T) {
	f := openFabric(t)
	s := newFake(t, pad("ipad-b", "hal"))
	a := register(t, f, s, Config{})
	a.cfg.HTTP = &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("connection reset after request write")
	})}

	for i, lane := range []string{CapCommand, CapAdmin} {
		method := "media.play"
		if lane == CapAdmin {
			method = "system.reboot"
		}
		_, err := call(t, a, lane, mergeMaps(effectProofs(fmt.Sprintf("transport-%d", i+1)), map[string]any{
			"endpoint": "hal://fleet/ipad-b/hal", "method": method}))
		var fe *fabric.Error
		if !asFabric(err, &fe) || fe.Code != fabric.ErrInterruptedNonIdempotent.Code {
			t.Fatalf("%s: err = %v, want INTERRUPTED_NON_IDEMPOTENT", lane, err)
		}
		if fe.Retryable {
			t.Fatalf("%s transport ambiguity is retryable", lane)
		}
	}

	_, err := call(t, a, CapQuery, map[string]any{
		"endpoint": "hal://fleet/ipad-b/hal", "method": "time.now"})
	var fe *fabric.Error
	if !asFabric(err, &fe) || fe.Code != fabric.ErrWorkerLost.Code || !fe.Retryable {
		t.Fatalf("query err = %v, want retryable WORKER_LOST", err)
	}
}

// halgw holds no leases on purpose — fleethub owns the presentation lease on
// every pad and renews it every ~30s — so "busy" is the expected answer from a
// working fleet, not a fault. It has to arrive as the lease code with the
// holder named, or an operator reads a generic failure and goes looking for a
// broken pad.
func TestBusyIsALeaseAnswerAndNamesTheHolder(t *testing.T) {
	e := halErr{Category: "busy", Message: "lease held by fleethub", Holder: "fleethub"}
	var fe *fabric.Error
	if !asFabric(e.toFabric(CapCommand, "x"), &fe) {
		t.Fatal("not a fabric error")
	}
	if fe.Code != fabric.ErrLeaseLost.Code {
		t.Errorf("code = %s, want LEASE_LOST", fe.Code)
	}
	if !strings.Contains(fe.Hint, "fleethub") {
		t.Errorf("hint = %q, want the holder named", fe.Hint)
	}
}

// Invariant VIII: every category arrives as one of §4.2's thirteen codes, never
// as a bare string. The default arm is the one that would silently rot as
// halgw's taxonomy grows.
func TestEveryCategoryGetsACode(t *testing.T) {
	codes := map[string]string{
		"unsupported": fabric.ErrNotFound.Code,
		"not_found":   fabric.ErrNotFound.Code,
		"denied":      fabric.ErrUnauthorized.Code,
		"busy":        fabric.ErrLeaseLost.Code,
		"transient":   fabric.ErrTimeout.Code,
		"failed":      fabric.ErrSchemaMismatch.Code,
		"":            fabric.ErrSchemaMismatch.Code,
	}
	for cat, want := range codes {
		var fe *fabric.Error
		if !asFabric(halErr{Category: cat, Message: "m"}.toFabric(CapQuery, "x"), &fe) {
			t.Fatalf("%q: not a fabric error", cat)
		}
		if fe.Code != want {
			t.Errorf("%q -> %s, want %s", cat, fe.Code, want)
		}
		if !strings.Contains(fe.Message, "m") {
			t.Errorf("%q lost the device's own words: %q", cat, fe.Message)
		}
	}
}

// The device's refusal has to reach the caller through the handler, not just
// through the mapper: a 502 body from halgw is a normal answer on this wire.
func TestADeviceRefusalReachesTheCaller(t *testing.T) {
	f := openFabric(t)
	s := newFake(t, pad("ipad-b", "hal"))
	a := register(t, f, s, Config{})
	s.reply = map[string]any{"ok": false, "error": map[string]any{
		"category": "unsupported", "message": "no method media.play", "retryable": false}}

	_, err := call(t, a, CapCommand, mergeMaps(effectProofs("device-refusal-1"), map[string]any{
		"endpoint": "hal://fleet/ipad-b/hal", "method": "media.play"}))
	var fe *fabric.Error
	if !asFabric(err, &fe) || fe.Code != fabric.ErrNotFound.Code {
		t.Fatalf("err = %v, want NOT_FOUND", err)
	}
}

// ---- the advert ----------------------------------------------------------

// Invariant VI, which is the whole reason this adapter is not a port of
// ipad-lab's router: identity is the capability name, and everything that made
// one particular pad the right one is an ATTRIBUTE of the instance. A caller
// still pins ipad-e — through §8's filter, on the property, so a pad swapped
// for another with the same bias keeps working.
func TestTheAdvertCarriesTheFleetsFactsAsAttributes(t *testing.T) {
	f := openFabric(t)
	s := newFake(t,
		pad("ipad-b", "hal"), pad("ipad-b", "render"), pad("ipad-e", "render"),
		map[string]any{"endpoint": "hal://fleet/ipad-d/hal", "kind": "hal",
			"node": "ipad-d", "reachable": false})
	register(t, f, s, Config{Attrs: map[string]map[string]string{
		"ipad-b":                    {"role": "reference"},
		"ipad-e":                    {"bias.media": "-430ms", "clock.drift": "high"},
		"hal://fleet/ipad-e/render": {"orientation": "portrait_upside_down"},
	}})

	byLane := map[string][]*fabricv0.Capability{}
	for _, c := range f.Advert().GetCaps() {
		byLane[c.GetName()] = append(byLane[c.GetName()], c)
	}
	for _, lane := range []string{CapQuery, CapCommand, CapAdmin} {
		if got := len(byLane[lane]); got != 3 {
			t.Errorf("%s has %d instances, want one per REACHABLE endpoint (3 of 4)", lane, got)
		}
	}
	// No capability name contains a hostname: that is the invariant, stated as
	// a check rather than a comment.
	for _, c := range f.Advert().GetCaps() {
		if strings.Contains(c.GetName(), "ipad") {
			t.Errorf("capability name %q contains a host", c.GetName())
		}
	}
	var eRender *fabricv0.Capability
	for _, c := range byLane[CapCommand] {
		if c.GetAttrs()["endpoint"] == "hal://fleet/ipad-e/render" {
			eRender = c
		}
	}
	if eRender == nil {
		t.Fatal("no advert instance for ipad-e's renderer")
	}
	for k, want := range map[string]string{
		"node": "ipad-e", "kind": "render",
		// The per-node fact reached this door...
		"bias.media": "-430ms", "clock.drift": "high",
		// ...and the per-door fact is on it too.
		"orientation": "portrait_upside_down",
	} {
		if got := eRender.GetAttrs()[k]; got != want {
			t.Errorf("attrs[%q] = %q, want %q", k, got, want)
		}
	}
}

// A pad that joined a mesh cell is off the network for the length of the
// session (Invariant XIII). An advert that is never re-published keeps routing
// work to it, and every one of those tasks fails on a device that was never
// there.
func TestTheRosterFollowsTheFleet(t *testing.T) {
	f := openFabric(t)
	s := newFake(t, pad("ipad-b", "hal"), pad("ipad-c", "hal"))
	a := register(t, f, s, Config{})
	ctx := context.Background()
	if len(a.eps) != 2 {
		t.Fatalf("roster = %d, want 2", len(a.eps))
	}
	changed, err := a.refresh(ctx)
	if err != nil || changed {
		t.Errorf("an unchanged fleet reported changed=%v err=%v; it would republish "+
			"the whole advert on every tick", changed, err)
	}

	// ipad-c joins a mesh cell and leaves the network for the session.
	s.eps = s.eps[:1]
	if changed, err := a.refresh(ctx); err != nil || !changed {
		t.Fatalf("a shrinking fleet reported changed=%v err=%v", changed, err)
	}
	if a.onRoster("hal://fleet/ipad-c/hal") {
		t.Error("a pad that left /list is still on the roster")
	}
	_, err = call(t, a, CapQuery, map[string]any{
		"endpoint": "hal://fleet/ipad-c/hal", "method": "time.now"})
	var fe *fabric.Error
	if !asFabric(err, &fe) || fe.Code != fabric.ErrWorkerLost.Code {
		t.Fatalf("err = %v, want WORKER_LOST for a pad that is not there", err)
	}
	if len(s.calls) != 0 {
		t.Fatalf("the gateway was asked for %v on a pad it no longer lists", s.calls)
	}
}

// fabric has no retract and ProvideAll refuses an empty set, so a dead gateway
// leaves its last advert on the wire until this process exits. What must NOT
// survive is this adapter believing that advert: after probeGiveUp the roster
// is dropped, and every placed task is refused at the door instead of paying a
// three-minute HTTP timeout on a fleet nobody can reach.
func TestADeadGatewayStopsBeingBelieved(t *testing.T) {
	f := openFabric(t)
	s := newFake(t, pad("ipad-b", "hal"))
	a := register(t, f, s, Config{})
	ep := "hal://fleet/ipad-b/hal"
	s.Close() // the gateway dies

	for i := 1; i <= probeGiveUp; i++ {
		if _, err := a.refresh(context.Background()); err == nil {
			t.Fatalf("probe %d succeeded against a closed gateway", i)
		}
		dropped := a.probeFailed()
		if i < probeGiveUp && dropped {
			t.Fatalf("the roster was dropped after %d failures, want %d: halgw is a "+
				"loopback process and a restart must not cost the fleet its advert", i, probeGiveUp)
		}
		if i == probeGiveUp && !dropped {
			t.Fatalf("the roster survived %d consecutive failures", i)
		}
	}
	if a.onRoster(ep) {
		t.Fatal("a given-up roster still claims a pad")
	}
	_, err := call(t, a, CapQuery, map[string]any{"endpoint": ep, "method": "time.now"})
	var fe *fabric.Error
	if !asFabric(err, &fe) || fe.Code != fabric.ErrWorkerLost.Code {
		t.Fatalf("err = %v, want WORKER_LOST", err)
	}
	if !fe.Retryable {
		t.Error("a dead loopback gateway is not retryable; nothing on hardware was touched")
	}
}

// 502 is how halgw returns a classify() result for ONE endpoint, which is why
// /call and /describe accept it as a normal body. On /list it means the gateway
// itself is broken, and decoding that body turns a broken gateway into "fleet
// empty" — total, silent, and entirely plausible-looking.
func TestABrokenGatewayIsNotAnEmptyFleet(t *testing.T) {
	f := openFabric(t)
	s := newFake(t, pad("ipad-b", "hal"))
	a := register(t, f, s, Config{})
	s.listStatus, s.eps = 502, nil

	if _, err := a.refresh(context.Background()); err == nil {
		t.Fatal("a 502 from /list was read as a fleet with no pads in it")
	}
	if !a.onRoster("hal://fleet/ipad-b/hal") {
		t.Error("a failed probe threw away the last good roster; that is probeGiveUp's job")
	}
}

func asFabric(err error, out **fabric.Error) bool {
	fe, ok := err.(*fabric.Error)
	if ok {
		*out = fe
	}
	return ok
}

// A gateway that answers 200 with a fleet where nothing is reachable is the
// quiet failure: refresh succeeds, so nothing warns, and provide skips every
// lane because ProvideAll refuses an empty set. The worker comes up, logs
// "serving", heartbeats, advertises no capability and is never placed on.
// `fabric workers` shows `caps=` and the operator has to notice the empty
// string. pick guards the same shape one layer up and cannot see this one,
// because -adapters halgw resolved perfectly well.
func TestAnUnreachableFleetIsSaidOutLoud(t *testing.T) {
	var buf bytes.Buffer
	var withdrawn []string
	f := openFabric(t)
	s := newFake(t)
	for _, e := range []map[string]any{pad("ipad-b", "hal"), pad("ipad-e", "render")} {
		e["reachable"] = false
		s.eps = append(s.eps, e)
	}
	cfg := Config{Log: slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))}
	cfg.Withdraw = func(name string) error {
		withdrawn = append(withdrawn, name)
		return nil
	}
	cfg.URL, cfg.Token = s.URL, "tok"
	a, err := newAdapter(f, cfg)
	if err != nil {
		t.Fatalf("newAdapter: %v", err)
	}
	if _, err := a.refresh(context.Background()); err != nil {
		t.Fatalf("a gateway that answers is not an error: %v", err)
	}
	if err := a.provide(); err != nil {
		t.Fatalf("an empty fleet must not fail registration: %v", err)
	}
	if len(a.eps) != 0 {
		t.Fatalf("roster = %d, want 0: an unreachable pad is not on it", len(a.eps))
	}
	if !strings.Contains(buf.String(), "advertising nothing") {
		t.Fatalf("registered with no reachable endpoint and said nothing; log = %q", buf.String())
	}
	if got := strings.Join(withdrawn, ","); got != CapQuery+","+CapCommand+","+CapAdmin {
		t.Fatalf("withdraw callback = %q, want all three lanes", got)
	}
}
