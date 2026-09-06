// gateway.go is the F10 composition install (grand-plan §5 Phase 5): the
// pieces the running binaries need to make the gateway adapter's effect path
// real — a GrantAuthority, a durable send-ledger directory, and a registry
// roster feed — composed in one place and wired into fabricd's serve path via
// -gateway.* flags.
//
// What is REAL here vs. DEV (audited against the store, 2026-09-05):
//
//   - The durable send ledger is real: adapters/halgw/ledger.go owns it, keyed
//     by action identity, marker-protected, and effects are refused without it.
//     This composition only supplies the directory (and an optional pinned
//     identity) the adapter opens.
//
//   - The registry roster feed is real at the mechanic level: the adapter
//     syncs a registry.Source into a registry.Store projection, and dispatch
//     refuses unknown/withdrawn objects and stale generations. The composition
//     supplies the Store (real, optionally durable at a directory) and the
//     feed source (DEV for now: a validated static roster file; a live
//     fleethub-registry snapshot consumer is the registry agent's item).
//
//   - The grant authority is DEV and labeled as such. The store has NO durable
//     grant rows: the schema is queues/schema_meta/workers/tasks/task_events/
//     run_secrets/task_dependencies only; approvals exist only as BLOCKED
//     task_events rows ("approval-req:<task>:<attempt>") that name a task, not
//     a scoped grant (no audience/operation/object/generation vocabulary), and
//     registry/doc.go records "No issuer, no grant/lease rows, no revocation
//     distribution (F10 OPEN)"; authority.go says the issuer mechanics "remain
//     OPEN F10". Per the F10 packet rule this composition therefore does NOT
//     invent a store schema: DevAuthority resolves ScopedGrant documents an
//     operator or coordinator writes into a grants directory (the exact
//     fixture format the enforcer contract is defined against) and reads
//     enforced revocation epochs from the same directory. The REQUIRED store
//     change is precisely: durable grant/revocation rows plus a coordinator
//     issuance API ("store-backed" mode is refused at boot until they exist).
//
// The authority's object-generation source is the real registry projection
// (observed generations + withdrawal), so "stale generation" and "withdrawn
// object" refusals are live even in dev mode.

package main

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

// GatewayConfig is the flag surface of the gateway composition. Empty means
// "no gateway composition installed" (fabricd behaves exactly as before).
type GatewayConfig struct {
	// AuthorityMode selects the grant authority source: "dev" (operator grant
	// directory) or "store-backed" (journaled grant/lease records in the
	// protected store, store/authority.go).
	AuthorityMode string
	// GrantsDir is the operator/coordinator grant directory for dev mode:
	// grants/<grantID>.json holds ScopedGrant documents and revocations/<id>
	// holds enforced revocation epochs.
	GrantsDir string
	// LedgerDir is where the durable send ledger is installed (required once
	// a gateway composition is enabled).
	LedgerDir string
	// LedgerIdentity pins the expected ledger installation identity ("" =
	// self-minted on first open).
	LedgerIdentity string
	// EnforcerID names this gateway in each grant's audience_enforcer_ids.
	// Empty uses the adapter default "enforcer-halgw".
	EnforcerID string
	// RosterFile, when set, seeds a DEV registry feed from a JSON array of
	// registry.Observation (validated static roster). Empty means the roster
	// projection starts empty (nothing offered until a feed exists).
	RosterFile string
	// RegistryDir, when set, persists the registry projection to dir
	// (registry.Open(dir)). Empty keeps it in memory.
	RegistryDir string
	// Now overrides the clock for authority checks. Tests set it; nil means
	// time.Now.
	Now func() time.Time
}

// Gateway is one installed composition: the authority, the roster feed, and
// the shared registry projection an adapter should be constructed with.
type Gateway struct {
	// Authority is the halgw.GrantAuthority the effect path verifies claims
	// against. It is never nil when Gateway is non-nil.
	Authority halgw.GrantAuthority
	// Registry is the shared projection Store (fed from Roster and read for
	// offers/verification). Adapters should pass it as Config.Registry.
	Registry *registry.Store
	// Roster is the registry feed Source to hand the adapter as Config.Roster
	// (the adapter syncs it on its roster ticker). DEV feed today.
	Roster registry.Source
	// LedgerDir and EnforcerID are the adapter Config values this composition
	// installs.
	LedgerDir     string
	EnforcerID    string
	AuthorityMode string
	// Sessions is the Phase-6 session manager installed for adapters on this
	// composition: same authority + registry projection + enforcer, with a
	// durable cleanup-receipt recorder under the ledger directory.
	Sessions *halgw.SessionManager
}

// Enabled reports whether a gateway composition was requested at all.
func (c GatewayConfig) Enabled() bool {
	return c.AuthorityMode != "" || c.GrantsDir != "" || c.LedgerDir != "" ||
		c.LedgerIdentity != "" || c.EnforcerID != "" || c.RosterFile != "" || c.RegistryDir != ""
}

// Validate fails closed on an incoherent or unimplemented composition BEFORE
// any component is opened or any side effect is possible. It is the single
// gate every -gateway.* boot combination passes through — ComposeGateway and
// serve() call it first, and nothing else interprets the config, so a stray
// option (e.g. -gateway-grants-dir alone) is refused with a precise reason
// instead of degrading into a raw mkdir or an "inert" no-op. Requirements
// (dev mode, the only implemented one):
//
//   - any gateway option requires -gateway-authority (dev or store-backed);
//     unknown modes are refused; store-backed refuses the dev-only grants-dir;
//   - dev requires -gateway-grants-dir and -gateway-ledger-dir; store-backed
//     requires -gateway-ledger-dir and a protected (journaled) store handle at
//     compose time (a -gateway-ledger-identity only ever rides an installed
//     ledger);
//   - -gateway-roster-file and -gateway-registry-dir are optional and
//     orthogonal (a roster feeds the projection, which is in-memory unless a
//     registry dir persists it); -gateway-enforcer defaults.
func (c GatewayConfig) Validate() error {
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
			"(-gateway-authority dev; store-backed is refused until durable grant rows exist) — nothing is installed otherwise",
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
		if c.GrantsDir != "" {
			return errors.New("-gateway-grants-dir is dev-mode only: store-backed resolves grants from the protected " +
				"store's journaled grant/lease records (store/authority.go), not from grant files")
		}
		if c.LedgerDir == "" {
			return errors.New("-gateway-authority store-backed requires -gateway-ledger-dir (effects fail closed without a durable send ledger)")
		}
	default:
		return fmt.Errorf("unknown -gateway-authority %q (dev; store-backed resolves journaled grant records)", c.AuthorityMode)
	}
	// -gateway-ledger-identity is a property of the installed ledger; the dev
	// gate above already required -gateway-ledger-dir, so no separate check is
	// reachable — an identity without a ledger is caught by the authority-mode
	// rules first.
	return nil
}

// ComposeGateway installs the F10 composition from cfg. It returns (nil, nil)
// when no gateway composition is requested. st is the coordinator's store
// handle: store-backed mode requires it (nil is refused there); dev mode
// ignores it. Dev mode prepares the ledger directory and returns a Gateway
// whose pieces an adapter is constructed with. In dev mode the authority reads
// operator grant files; in store-backed mode StoreAuthority resolves the
// journaled grant/lease records the coordinator's issuance surface wrote.
// Unknown or incoherent modes fail closed with the reason.
func ComposeGateway(ctx context.Context, st *store.Store, cfg GatewayConfig, log *slog.Logger) (*Gateway, error) {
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
		return nil, fmt.Errorf("gateway registry projection: %w", err)
	}
	roster := registry.NewSliceSource()
	if cfg.RosterFile != "" {
		obs, err := readObservations(cfg.RosterFile)
		if err != nil {
			return nil, err
		}
		roster.Set(obs...)
		if _, err := reg.Sync(ctx, roster); err != nil {
			return nil, fmt.Errorf("gateway roster sync: %w", err)
		}
	}
	var auth halgw.GrantAuthority
	switch cfg.AuthorityMode {
	case "dev":
		da, err := NewDevAuthority(cfg.GrantsDir, reg, cfg.Now)
		if err != nil {
			return nil, err
		}
		auth = da
	case "store-backed":
		da, err := NewStoreAuthority(st, reg, cfg.Now)
		if err != nil {
			return nil, err
		}
		auth = da
	}
	// FNDW8-02: prove the single-projection rule (FNDW7-02) on the
	// composition's own wiring — the authority declares the registry store it
	// reads observed generations from (DevAuthority implements
	// ProjectionBacked), and that store must BE the projection the adapter
	// syncs and gates on. A future worker-adapter install that hands the
	// adapter a different store fails here, loudly, instead of producing
	// spurious stale-generation refusals.
	if err := halgw.RequireSingleProjection(reg, auth); err != nil {
		return nil, fmt.Errorf("gateway composition: %w", err)
	}
	// The ledger directory is prepared here so a boot with the flag set but an
	// unusable directory fails before any effect could be attempted. The
	// adapter still performs its own marker-protected initialization.
	if err := os.MkdirAll(cfg.LedgerDir, 0o700); err != nil {
		return nil, fmt.Errorf("gateway ledger dir: %w", err)
	}
	// Phase-6 session layer: cleanup receipts are durably recorded under the
	// ledger directory and the manager reads the same authority/registry/
	// enforcer the adapter installs (single projection + enforcer context).
	record, err := halgw.NewCleanupReceiptRecorder(filepath.Join(cfg.LedgerDir, "sessions"))
	if err != nil {
		return nil, fmt.Errorf("gateway session receipt recorder: %w", err)
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	sessions := halgw.NewSessionManager(halgw.SessionManagerConfig{
		Now: now, Reg: reg, Auth: auth, Record: record, Enforcer: enforcer,
	})
	if log != nil {
		log.Info("fabricd: gateway composition installed",
			"authority", cfg.AuthorityMode, "grants", cfg.GrantsDir,
			"ledger", cfg.LedgerDir, "enforcer", enforcer, "roster", cfg.RosterFile,
			"sessions", true)
	}
	return &Gateway{
		Authority: auth, Registry: reg, Roster: roster,
		LedgerDir: cfg.LedgerDir, EnforcerID: enforcer, AuthorityMode: cfg.AuthorityMode,
		Sessions: sessions,
	}, nil
}

// readObservations decodes the static dev roster file: a JSON array of
// registry.Observation.
func readObservations(path string) ([]registry.Observation, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("gateway roster file: %w", err)
	}
	var obs []registry.Observation
	if err := json.Unmarshal(b, &obs); err != nil {
		return nil, fmt.Errorf("gateway roster file %s: %w", path, err)
	}
	return obs, nil
}

// WriteObservationsFile writes one static dev roster file.
func WriteObservationsFile(path string, obs []registry.Observation) error {
	b, err := json.MarshalIndent(obs, "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o600)
}

// ---------------------------------------------------------------------------
// DevAuthority — the DEV (but durable and fail-closed) grant authority.
//
// Grant documents live in <dir>/grants/<grantID>.json as ScopedGrant JSON
// (the grants.json fixture encoding the enforcer contract is defined
// against). The authority re-reads the document on every Grant() call, so an
// operator or (future) coordinator writing a document or a revocation makes
// the next verification see it — nothing is cached past a boot. Object
// generations and withdrawal come live from the registry projection. A grant
// id with no document is unknown and fails closed; a revocation file with a
// higher epoch than the grant's own revokes it. There is deliberately no
// worker-side minting path: only files this composition's operator wrote.
// ---------------------------------------------------------------------------

// DevAuthority is the dev GrantAuthority over an operator grants directory
// plus the live registry projection.
type DevAuthority struct {
	dir string
	reg *registry.Store
	now func() time.Time
}

// NewDevAuthority opens the dev authority over dir. The directory layout is
// created on first use.
func NewDevAuthority(dir string, reg *registry.Store, now func() time.Time) (*DevAuthority, error) {
	if dir == "" {
		return nil, errors.New("fabricd: dev grant authority requires a grants directory")
	}
	if reg == nil {
		return nil, errors.New("fabricd: dev grant authority requires the registry projection (generation source)")
	}
	if now == nil {
		now = time.Now
	}
	return &DevAuthority{dir: dir, reg: reg, now: now}, nil
}

// grantPath returns where grant grantID is recorded.
func (a *DevAuthority) grantPath(grantID string) string {
	return filepath.Join(a.dir, "grants", grantID+".json")
}

// Revoke durably marks grantID revoked by writing an enforced revocation
// epoch of the grant's own epoch + 1 (or 1 when the grant is unknown).
func (a *DevAuthority) Revoke(grantID string) error {
	epoch := uint64(1)
	if g, err := a.grant(grantID); err == nil && g != nil {
		epoch = g.RevocationEpoch + 1
	}
	return a.writeRevocation(grantID, epoch)
}

func (a *DevAuthority) writeRevocation(grantID string, epoch uint64) error {
	if err := os.MkdirAll(filepath.Join(a.dir, "revocations"), 0o700); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(a.dir, "revocations", grantID), []byte(strconv.FormatUint(epoch, 10)), 0o600)
}

func (a *DevAuthority) grant(grantID string) (*halgw.ScopedGrant, error) {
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

// WriteGrantFile records one grant document for the dev authority.
func WriteGrantFile(dir, grantID string, g *halgw.ScopedGrant) error {
	if err := os.MkdirAll(filepath.Join(dir, "grants"), 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(g, "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "grants", grantID+".json"), b, 0o600)
}

// Grant resolves the recorded grant document for id. Unknown ids fail closed.
func (a *DevAuthority) Grant(_ context.Context, grantID string) (*halgw.ScopedGrant, error) {
	return a.grant(grantID)
}

// ObservedGeneration reports the registry projection's current generation of
// the object entity: ok=false when the object is unknown or withdrawn (the
// grant is then stale and the effect refused).
func (a *DevAuthority) ObservedGeneration(ctx context.Context, entityID string) (string, bool, error) {
	v, err := a.reg.Object(ctx, registry.ObjectID(entityID))
	if err != nil {
		return "", false, nil // never observed → not live → withdrawn, fail closed
	}
	if !v.Available {
		return "", false, nil
	}
	return v.Generation, true, nil
}

// RevocationEpoch reports the enforced revocation epoch of a grant: the
// operator/coordinator revocation file when present, else 0.
func (a *DevAuthority) RevocationEpoch(_ context.Context, grantID string) (uint64, error) {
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

// Lease fails closed: the dev authority holds no lease state, so any effect
// claim that names a lease cannot be verified. Claims that name no lease skip
// this call entirely (halgw.VerifyEffect only consults Lease for a claimed
// lease id).
func (a *DevAuthority) Lease(_ context.Context, leaseID string) (uint64, uint64, bool, error) {
	return 0, 0, false, fmt.Errorf("fabricd: dev grant authority holds no lease state for %q (F10 lease authority OPEN)", leaseID)
}

// RegistryStore implements halgw.ProjectionBacked (FNDW8-02): it declares the
// registry projection this authority reads observed generations from, so
// halgw.RequireSingleProjection can prove the composition's authority and the
// adapter gate on one store. A DevAuthority is always constructed over exactly
// one registry store.
func (a *DevAuthority) RegistryStore() *registry.Store { return a.reg }

var _ halgw.GrantAuthority = (*DevAuthority)(nil)
var _ halgw.ProjectionBacked = (*DevAuthority)(nil)
