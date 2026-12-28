package main

// Gateway composition for the worker binary (wave-9 packet B, item 3): the
// same F10 composition the daemon installs at boot — a grant authority, a
// durable send-ledger directory and the registry roster feed — mirrored here
// so a running fabric-worker enforces the effect path. fabricd's
// cmd/fabricd/gateway.go is read-only for this packet and is package main, so
// the worker hosts its own copy of the same Validate discipline; dev mode is
// the only implemented authority mode and store-backed is refused precisely
// until the store-backed GrantAuthority adapter lands (wave-9c).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/phenomenon0/fabric/adapters/halgw"
	"github.com/phenomenon0/fabric/registry"
	"github.com/phenomenon0/fabric/store"
)

// workerGatewayConfig is the worker's -gateway.* flag surface. Empty means no
// gateway composition (behaviour identical to a pre-composition worker).
type workerGatewayConfig struct {
	AuthorityMode  string
	GrantsDir      string
	LedgerDir      string
	LedgerIdentity string
	EnforcerID     string
	RosterFile     string
	RegistryDir    string
	Now            func() time.Time
}

// Enabled reports whether a gateway composition was requested at all.
func (c workerGatewayConfig) Enabled() bool {
	return c.AuthorityMode != "" || c.GrantsDir != "" || c.LedgerDir != "" ||
		c.LedgerIdentity != "" || c.EnforcerID != "" || c.RosterFile != "" || c.RegistryDir != ""
}

// Validate fails closed on an incoherent or unimplemented composition before
// any component is opened. It mirrors cmd/fabricd/gateway.go's GatewayConfig
// rules: any gateway option requires -gateway-authority dev; dev requires
// grants + ledger; store-backed and unknown modes are refused until the
// store-backed authority lands (wave-9c); roster/registry dir are optional
// and orthogonal; -gateway-enforcer defaults.
func (c workerGatewayConfig) Validate() error {
	if !c.Enabled() {
		return nil
	}
	if c.AuthorityMode == "" {
		var set []string
		for _, opt := range []struct {
			set  bool
			name string
		}{
			{c.GrantsDir != "", "-gateway-grants-dir"},
			{c.LedgerDir != "", "-gateway-ledger-dir"},
			{c.LedgerIdentity != "", "-gateway-ledger-identity"},
			{c.EnforcerID != "", "-gateway-enforcer"},
			{c.RosterFile != "", "-gateway-roster-file"},
			{c.RegistryDir != "", "-gateway-registry-dir"},
		} {
			if opt.set {
				set = append(set, opt.name)
			}
		}
		return fmt.Errorf("%s set without -gateway-authority: a gateway composition requires an authority mode "+
			"(-gateway-authority dev; store-backed runs on the coordinator, where the protected store lives)",
			strings.Join(set, ", "))
	}
	switch c.AuthorityMode {
	case "dev":
		if c.GrantsDir == "" {
			return errors.New("-gateway-authority dev requires -gateway-grants-dir (operator/coordinator grant documents)")
		}
		if c.LedgerDir == "" {
			return errors.New("-gateway-authority dev requires -gateway-ledger-dir (effects fail closed without a durable send ledger)")
		}
	case "store-backed":
		return errors.New("-gateway-authority store-backed is refused on the worker: store-backed resolves grants from the " +
			"coordinator's journaled store, which this worker cannot reach; run the gateway composition on the coordinator " +
			"(fabricd -gateway-authority store-backed) or use -gateway-authority dev")
	default:
		return fmt.Errorf("unknown -gateway-authority %q (dev; store-backed runs on the coordinator)", c.AuthorityMode)
	}
	return nil
}

// workerGateway is one installed composition whose pieces the halgw adapter is
// constructed with.
type workerGateway struct {
	Authority      halgw.GrantAuthority
	Registry       *registry.Store
	Roster         registry.Source
	EnforcerID     string
	LedgerDir      string
	LedgerIdentity string
	// Sessions is the Phase-6 session manager (authority + registry + enforcer
	// from this composition, receipts recorded under the ledger directory).
	Sessions *halgw.SessionManager
}

// composeWorkerGateway installs the composition from cfg (nil,nil when no
// gateway composition requested). Dev mode: grants directory must resolve each
// grant document at open, the ledger directory is prepared, and the registry
// projection is seeded/synced from the roster file. It mirrors
// cmd/fabricd/gateway.go ComposeGateway.
func composeWorkerGateway(ctx context.Context, cfg workerGatewayConfig, log *slog.Logger) (*workerGateway, error) {
	if !cfg.Enabled() {
		return nil, nil
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	enforcer := cfg.EnforcerID
	if enforcer == "" {
		enforcer = "enforcer-halgw"
	}
	reg, err := registry.Open(cfg.RegistryDir)
	if err != nil {
		return nil, fmt.Errorf("worker gateway registry projection: %w", err)
	}
	roster := registry.NewSliceSource()
	if cfg.RosterFile != "" {
		obs, err := readWorkerObservations(cfg.RosterFile)
		if err != nil {
			return nil, err
		}
		roster.Set(obs...)
		if _, err := reg.Sync(ctx, roster); err != nil {
			return nil, fmt.Errorf("worker gateway roster sync: %w", err)
		}
	}
	var auth halgw.GrantAuthority
	if cfg.AuthorityMode == "dev" {
		da, err := newWorkerDevAuthority(cfg.GrantsDir, reg, cfg.Now)
		if err != nil {
			return nil, err
		}
		auth = da
	}
	if err := halgw.RequireSingleProjection(reg, auth); err != nil {
		return nil, fmt.Errorf("worker gateway composition: %w", err)
	}
	if err := os.MkdirAll(cfg.LedgerDir, 0o700); err != nil {
		return nil, fmt.Errorf("worker gateway ledger dir: %w", err)
	}
	record, err := halgw.NewCleanupReceiptRecorder(filepath.Join(cfg.LedgerDir, "sessions"))
	if err != nil {
		return nil, fmt.Errorf("worker gateway session receipt recorder: %w", err)
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	sessions := halgw.NewSessionManager(halgw.SessionManagerConfig{
		Now: now, Reg: reg, Auth: auth, Record: record, Enforcer: enforcer,
	})
	if log != nil {
		log.Info("fabric-worker: gateway composition installed",
			"authority", cfg.AuthorityMode, "grants", cfg.GrantsDir,
			"ledger", cfg.LedgerDir, "enforcer", enforcer, "roster", cfg.RosterFile,
			"sessions", true)
	}
	return &workerGateway{
		Authority: auth, Registry: reg, Roster: roster,
		EnforcerID: enforcer, LedgerDir: cfg.LedgerDir, LedgerIdentity: cfg.LedgerIdentity,
		Sessions: sessions,
	}, nil
}

// readWorkerObservations loads a validated static roster file (JSON array of
// registry.Observation) — the DEV feed mirror of fabricd's readObservations.
func readWorkerObservations(path string) ([]registry.Observation, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var obs []registry.Observation
	if err := json.Unmarshal(b, &obs); err != nil {
		return nil, fmt.Errorf("roster file %s: %w", path, err)
	}
	return obs, nil
}

// workerDevAuthority is the dev GrantAuthority over an operator grants
// directory plus the live registry projection (mirror of fabricd's
// DevAuthority): grant documents live in <dir>/grants/<grantID>.json and
// enforced revocation epochs in <dir>/revocations/<id>; generations come from
// the registry projection. Unknown grants and stale generations fail closed.
type workerDevAuthority struct {
	dir string
	reg *registry.Store
	now func() time.Time
}

func newWorkerDevAuthority(dir string, reg *registry.Store, now func() time.Time) (*workerDevAuthority, error) {
	if dir == "" {
		return nil, errors.New("fabric-worker: dev grant authority requires a grants directory")
	}
	if reg == nil {
		return nil, errors.New("fabric-worker: dev grant authority requires the registry projection (generation source)")
	}
	if now == nil {
		now = time.Now
	}
	return &workerDevAuthority{dir: dir, reg: reg, now: now}, nil
}

func (a *workerDevAuthority) grantPath(grantID string) string {
	return filepath.Join(a.dir, "grants", grantID+".json")
}

func (a *workerDevAuthority) grant(grantID string) (*halgw.ScopedGrant, error) {
	if strings.ContainsAny(grantID, "/\\") {
		return nil, fmt.Errorf("invalid grant id %q", grantID)
	}
	b, err := os.ReadFile(a.grantPath(grantID))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("no recorded grant %q", grantID)
		}
		return nil, err
	}
	var g halgw.ScopedGrant
	if err := json.Unmarshal(b, &g); err != nil {
		return nil, fmt.Errorf("grant %q is corrupt: %w", grantID, err)
	}
	return &g, nil
}

// writeWorkerGrantDoc records one grant document for the dev authority (used
// by operators and by tests).
func writeWorkerGrantDoc(dir, grantID string, g *halgw.ScopedGrant) error {
	if err := os.MkdirAll(filepath.Join(dir, "grants"), 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(g, "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "grants", grantID+".json"), b, 0o600)
}

// writeWorkerObservationFile records the roster feed file used in dev mode.
func writeWorkerObservationFile(path string, obs []registry.Observation) error {
	b, err := json.Marshal(obs)
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o600)
}

// Grant resolves the recorded grant document for id; unknown ids fail closed.
func (a *workerDevAuthority) Grant(_ context.Context, grantID string) (*halgw.ScopedGrant, error) {
	return a.grant(grantID)
}

// ObservedGeneration reports the registry projection's current generation of
// the object entity; ok=false when the object is unknown or withdrawn.
func (a *workerDevAuthority) ObservedGeneration(ctx context.Context, entityID string) (string, bool, error) {
	v, err := a.reg.Object(ctx, registry.ObjectID(entityID))
	if err != nil {
		return "", false, nil
	}
	if !v.Available {
		return "", false, nil
	}
	return v.Generation, true, nil
}

// RevocationEpoch reports the enforced revocation epoch of a grant (the
// operator/coordinator revocation file when present, else 0).
func (a *workerDevAuthority) RevocationEpoch(_ context.Context, grantID string) (uint64, error) {
	b, err := os.ReadFile(filepath.Join(a.dir, "revocations", grantID))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	epoch, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("grant %q revocation file corrupt: %w", grantID, err)
	}
	return epoch, nil
}

// Lease fails closed: the dev authority holds no lease state (F10 lease
// authority OPEN), so a lease-scoped claim can never be verified here.
func (a *workerDevAuthority) Lease(_ context.Context, leaseID string) (uint64, uint64, bool, error) {
	return 0, 0, false, fmt.Errorf("fabric-worker: dev grant authority holds no lease state for %q (F10 lease authority OPEN)", leaseID)
}

// RegistryStore implements halgw.ProjectionBacked: this authority reads its
// observed generations from exactly one registry projection.
func (a *workerDevAuthority) RegistryStore() *registry.Store { return a.reg }

// scopedFromStoreGrant is the ResolveGrant → halgw-compatible view: the
// field-for-field mapping from a durable store grant row to the ScopedGrant
// document the adapter's send boundary verifies claims against. It is the
// mapping the wave-9c store-backed GrantAuthority adapter will consume; the
// store-backed authority mode itself is refused until that adapter lands.
func scopedFromStoreGrant(g *store.Grant) *halgw.ScopedGrant {
	if g == nil {
		return nil
	}
	var parent *halgw.ParentScope
	if g.ParentScope != nil {
		parent = &halgw.ParentScope{
			Operations:   g.ParentScope.Operations,
			Destinations: g.ParentScope.Destinations,
			DataClasses:  g.ParentScope.DataClasses,
			ExpiresAtMS:  g.ParentScope.ExpiresAtMS,
		}
	}
	return &halgw.ScopedGrant{
		SchemaVersion:   "fabric.contracts/v0.1",
		GrantID:         g.GrantID,
		IssuerID:        g.IssuerID,
		IssuerKind:      "coordinator-key",
		Subject:         g.Subject,
		Audience:        g.Audience,
		ParentGrantID:   g.ParentGrantID,
		ParentScope:     parent,
		EntityID:        g.EntityID,
		CapabilityID:    g.CapabilityID,
		Generation:      g.Generation,
		Operations:      g.Operations,
		SessionID:       g.SessionID,
		ActionDigest:    g.ActionDigest,
		Destinations:    g.Destinations,
		DataClasses:     g.DataClasses,
		NotBeforeMS:     g.NotBeforeMS,
		ExpiresAtMS:     g.ExpiresAtMS,
		RevocationEpoch: g.RevocationEpoch,
		Revoked:         g.Revoked,
		ProofRef:        g.ProofRef,
	}
}
