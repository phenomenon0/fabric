package store

// Durable grants and lease records (schema rev 3, store-backed authority).
//
// Every row in `grants` / `leases` is a journaled row image through the same
// protected path as tasks/run_secrets: no unprotected writes exist (every
// method refuses on a local, journal-less store), grant/lease rows ride
// checkpoints and StateDigest like the other operational tables, and
// revocation bumps are durable journal transitions that replay.
//
// The columns carry the frozen ScopedGrant / ResourceLease semantics
// (scoped-grants-v1.md §2, contracts-v0.1.md §4, operator decision D9) and the
// shapes match the halgw.ScopedGrant consumer contract so a store-backed
// GrantAuthority can resolve them without re-mapping. Workers never issue:
// these methods are the coordinator issuance surface (grand-plan §5 Phase 5).

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// grantOperations is the frozen grant operation vocabulary
// (scoped-grants-v1.md §5). Holding one operation never implies another; the
// vocabulary mirrors adapters/halgw.GrantOperation so issued rows verify at
// the send boundary.
var grantOperations = []string{
	"query", "capture", "consume", "raw_export", "derived_export",
	"render", "relay", "layout", "contribute", "execute", "persist",
	"control", "stop",
}

// dataClassVocabulary is the frozen data-class vocabulary a grant may bind.
var dataClassVocabulary = []string{
	"raw_audio", "raw_video", "derived_result", "display_content",
}

// Lease states stored on a lease record. released/revoked are permanent
// terminal states: a stale epoch can never be revived and expiry is temporal
// (a lease is held only while active and before expires_at_ms).
const (
	LeaseActive   = "active"
	LeaseReleased = "released"
	LeaseRevoked  = "revoked"
)

var (
	// ErrAuthorityLocal refuses authority writes on a local (journal-less)
	// store: grant/lease records exist only as journaled rows.
	ErrAuthorityLocal = errors.New("fabric/store: authority records require a journal-backed projection")
	// ErrGrantNotFound / ErrGrantConflict / ErrGrantRevoked / ErrGrantInvalid.
	ErrGrantNotFound = errors.New("fabric/store: grant not found")
	ErrGrantConflict = errors.New("fabric/store: grant id conflicts with an existing grant")
	ErrGrantRevoked  = errors.New("fabric/store: grant is revoked")
	ErrGrantInvalid  = errors.New("fabric/store: invalid grant")
	// ErrLeaseNotFound / ErrLeaseConflict / ErrLeaseState / ErrLeaseInvalid.
	ErrLeaseNotFound = errors.New("fabric/store: lease not found")
	ErrLeaseConflict = errors.New("fabric/store: lease id conflicts with an existing lease")
	ErrLeaseState    = errors.New("fabric/store: invalid lease state transition")
	ErrLeaseInvalid  = errors.New("fabric/store: invalid lease")
)

// GrantParentScope is the narrowing summary of the parent grant a child
// delegates from (halgw.ParentScope shape): a child grant may only narrow
// operations, destinations, data classes and lifetime.
type GrantParentScope struct {
	Operations   []string `json:"operations"`
	Destinations []string `json:"destination_entity_ids"`
	DataClasses  []string `json:"data_classes"`
	ExpiresAtMS  int64    `json:"expires_at_ms"`
}

// Grant is one durable, journaled scoped grant. Field semantics follow
// halgw.ScopedGrant (the consumer contract): issuer/subject/audience pin the
// principal, entity/capability/generation pin the object incarnation, and the
// Operations list is the only authority the grant confers.
type Grant struct {
	GrantID       string
	IssuerID      string
	Subject       string
	Audience      []string
	ParentGrantID string
	ParentScope   *GrantParentScope
	EntityID      string
	CapabilityID  string
	Generation    string
	Operations    []string
	SessionID     string
	ActionDigest  string
	Destinations  []string
	DataClasses   []string
	NotBeforeMS   int64
	ExpiresAtMS   int64
	// Lease scope: when LeaseID is set the grant is bound to one fenced lease
	// at the pinned authority term / resource epoch.
	LeaseID    string
	LeaseTerm  uint64
	LeaseEpoch uint64
	ProofRef   string
	// RevocationEpoch is the current durably recorded epoch; Revoked is
	// derived (revoked_at_ms present) at resolution.
	RevocationEpoch  uint64
	Revoked          bool
	RevocationReason string
	CreatedAtMS      int64
}

// Lease is one durable, journaled fenced lease record (ResourceLease subset
// for lease-scoped renderer verbs).
type Lease struct {
	LeaseID           string
	EntityID          string
	CapabilityID      string
	HolderPrincipalID string
	GrantIDs          []string
	AuthorityTerm     uint64
	ResourceEpoch     uint64
	ExpiresAtMS       int64
	State             string
	RevocationEpoch   uint64
	CreatedAtMS       int64
	RenewedAtMS       int64
	ReleasedAtMS      int64
	RevocationReason  string
}

func requireAuthorityJournal(s *Store) error {
	if s.journal == nil {
		return ErrAuthorityLocal
	}
	return nil
}

func validGrantOperations(ops []string) error {
	if len(ops) == 0 {
		return errors.New("grant operations must not be empty")
	}
	seen := map[string]bool{}
	for _, op := range ops {
		if !slices.Contains(grantOperations, op) {
			return fmt.Errorf("unknown grant operation %q", op)
		}
		if seen[op] {
			return fmt.Errorf("duplicate grant operation %q", op)
		}
		seen[op] = true
	}
	return nil
}

func validDataClasses(classes []string) error {
	for _, c := range classes {
		if !slices.Contains(dataClassVocabulary, c) {
			return fmt.Errorf("unknown grant data class %q", c)
		}
	}
	return nil
}

func validStringList(values []string, what string) error {
	for _, v := range values {
		if v == "" || strings.ContainsAny(v, "*> \t\r\n") {
			return fmt.Errorf("%s contains an unsafe empty/wildcard entry", what)
		}
	}
	return nil
}

// IssueGrant records one scoped grant as a single journaled transition. It
// validates the issuer (non-empty; the caller is the coordinator issuance
// surface — workers cannot reach this path), the audience/object/operation
// pins, and — for a delegated grant — that the child narrows the stored parent
// grant's scope and lifetime and is issued by the same issuer. A duplicate
// grant id conflicts instead of being silently deduplicated.
func (s *Store) IssueGrant(now time.Time, g Grant) error {
	if err := requireAuthorityJournal(s); err != nil {
		return err
	}
	if err := validateGrant(s, now, &g); err != nil {
		return err
	}
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var existing string
	err = tx.QueryRow(`SELECT grant_id FROM grants WHERE grant_id=?`, g.GrantID).Scan(&existing)
	if err == nil {
		return ErrGrantConflict
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	// Re-confirm delegation and lease references inside the serialized
	// transaction: a parent revoked or a lease released between the pre-tx
	// validation read and this insert must not slip through.
	if g.ParentGrantID != "" {
		var parentIssuer string
		var parentRevoked sql.NullInt64
		err = tx.QueryRow(`SELECT issuer_id, revoked_at_ms FROM grants WHERE grant_id=?`, g.ParentGrantID).Scan(&parentIssuer, &parentRevoked)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: parent grant %s: %v", ErrGrantInvalid, g.ParentGrantID, ErrGrantNotFound)
		}
		if err != nil {
			return err
		}
		if parentRevoked.Valid {
			return fmt.Errorf("%w: cannot delegate from revoked parent grant %s", ErrGrantRevoked, g.ParentGrantID)
		}
		if parentIssuer != g.IssuerID {
			return fmt.Errorf("%w: child grant %s issuer differs from parent issuer", ErrGrantInvalid, g.GrantID)
		}
	}
	if g.LeaseID != "" {
		var state string
		var term, epoch, expires int64
		err = tx.QueryRow(`SELECT state, authority_term, resource_epoch, expires_at_ms FROM leases WHERE lease_id=?`, g.LeaseID).
			Scan(&state, &term, &epoch, &expires)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: lease-scoped grant references missing lease %s", ErrGrantInvalid, g.LeaseID)
		}
		if err != nil {
			return err
		}
		if state != LeaseActive || ms(now) >= expires || uint64(term) != g.LeaseTerm || uint64(epoch) != g.LeaseEpoch {
			return fmt.Errorf("%w: lease-scoped grant pins lease %s at term %d/epoch %d but it is fenced at %d/%d (%s)",
				ErrGrantInvalid, g.LeaseID, g.LeaseTerm, g.LeaseEpoch, term, epoch, state)
		}
	}
	if _, err := tx.Exec(`INSERT INTO grants (
		grant_id, issuer_id, subject_principal_id, audience_json,
		parent_grant_id, parent_scope_json, entity_id, capability_id, generation,
		operations_json, session_id, action_digest, destination_entity_ids_json,
		data_classes_json, not_before_ms, expires_at_ms, revocation_epoch,
		revoked_at_ms, revocation_reason, lease_id, lease_term, lease_epoch,
		proof_ref, created_at_ms)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,0,NULL,NULL,?,?,?,?,?)`,
		g.GrantID, g.IssuerID, g.Subject, mustJSON(g.Audience),
		strOrNil(g.ParentGrantID), strOrNil(mustJSON(g.ParentScope)),
		g.EntityID, g.CapabilityID, g.Generation,
		mustJSON(g.Operations), strOrNil(g.SessionID), strOrNil(g.ActionDigest),
		mustJSON(g.Destinations), mustJSON(g.DataClasses),
		g.NotBeforeMS, g.ExpiresAtMS,
		strOrNil(g.LeaseID), int64(g.LeaseTerm), int64(g.LeaseEpoch),
		strOrNil(g.ProofRef), ms(now)); err != nil {
		return err
	}
	return tx.Commit()
}

// validateGrant performs all issuer/object/scope/parent-narrowing checks and
// fills the parent-scope snapshot for delegated grants. Runs before the row is
// written; lease references are validated against the stored lease record.
func validateGrant(s *Store, now time.Time, g *Grant) error {
	if g.GrantID == "" || g.IssuerID == "" || g.Subject == "" {
		return fmt.Errorf("%w: grant requires id, issuer and subject", ErrGrantInvalid)
	}
	if len(g.Audience) == 0 {
		return fmt.Errorf("%w: grant requires a non-empty audience", ErrGrantInvalid)
	}
	if err := validStringList(g.Audience, "audience"); err != nil {
		return fmt.Errorf("%w: %v", ErrGrantInvalid, err)
	}
	if g.EntityID == "" || g.CapabilityID == "" || g.Generation == "" {
		return fmt.Errorf("%w: grant requires entity, capability and generation", ErrGrantInvalid)
	}
	if err := validGrantOperations(g.Operations); err != nil {
		return fmt.Errorf("%w: %v", ErrGrantInvalid, err)
	}
	if err := validDataClasses(g.DataClasses); err != nil {
		return fmt.Errorf("%w: %v", ErrGrantInvalid, err)
	}
	if err := validStringList(g.Destinations, "destinations"); err != nil {
		return fmt.Errorf("%w: %v", ErrGrantInvalid, err)
	}
	if g.ExpiresAtMS <= 0 {
		return fmt.Errorf("%w: grant requires expires_at_ms > 0", ErrGrantInvalid)
	}
	// Lease-scoped grants bind to a fenced lease at a pinned term/epoch.
	if g.LeaseID != "" {
		if g.LeaseTerm == 0 || g.LeaseEpoch == 0 {
			return fmt.Errorf("%w: lease-scoped grant requires term and epoch", ErrGrantInvalid)
		}
		rl, err := s.resolveLease(now, g.LeaseID)
		if err != nil {
			return fmt.Errorf("%w: lease-scoped grant references lease %s: %v", ErrGrantInvalid, g.LeaseID, err)
		}
		if !rl.held || rl.term != g.LeaseTerm || rl.epoch != g.LeaseEpoch {
			return fmt.Errorf("%w: lease-scoped grant pins lease %s at term %d/epoch %d but it is fenced at %d/%d",
				ErrGrantInvalid, g.LeaseID, g.LeaseTerm, g.LeaseEpoch, rl.term, rl.epoch)
		}
	}
	if g.ParentGrantID == "" {
		return nil
	}
	parent, err := s.ResolveGrant(g.ParentGrantID)
	if err != nil {
		return fmt.Errorf("%w: parent grant %s: %v", ErrGrantInvalid, g.ParentGrantID, err)
	}
	if parent.Revoked {
		return fmt.Errorf("%w: cannot delegate from revoked parent grant %s", ErrGrantRevoked, g.ParentGrantID)
	}
	if parent.IssuerID != g.IssuerID {
		return fmt.Errorf("%w: child grant %s issuer %s differs from parent issuer %s", ErrGrantInvalid, g.GrantID, g.IssuerID, parent.IssuerID)
	}
	// Narrow-only delegation: same object incarnation, child ⊆ parent on
	// operations/destinations/data classes and lifetime.
	if g.EntityID != parent.EntityID || g.CapabilityID != parent.CapabilityID || g.Generation != parent.Generation {
		return fmt.Errorf("%w: child grant %s widens the object beyond parent %s", ErrGrantInvalid, g.GrantID, g.ParentGrantID)
	}
	if !containsAll(parent.Operations, g.Operations) {
		return fmt.Errorf("%w: child grant %s widens operations beyond parent %s", ErrGrantInvalid, g.GrantID, g.ParentGrantID)
	}
	if !containsAll(parent.Destinations, g.Destinations) {
		return fmt.Errorf("%w: child grant %s widens destinations beyond parent %s", ErrGrantInvalid, g.GrantID, g.ParentGrantID)
	}
	if !containsAll(parent.DataClasses, g.DataClasses) {
		return fmt.Errorf("%w: child grant %s widens data classes beyond parent %s", ErrGrantInvalid, g.GrantID, g.ParentGrantID)
	}
	if g.ExpiresAtMS > parent.ExpiresAtMS {
		return fmt.Errorf("%w: child grant %s outlives parent %s", ErrGrantInvalid, g.GrantID, g.ParentGrantID)
	}
	g.ParentScope = &GrantParentScope{
		Operations:   parent.Operations,
		Destinations: parent.Destinations,
		DataClasses:  parent.DataClasses,
		ExpiresAtMS:  parent.ExpiresAtMS,
	}
	return nil
}

func containsAll(have, want []string) bool {
	for _, w := range want {
		if !slices.Contains(have, w) {
			return false
		}
	}
	return true
}

// RevokeGrant durably revokes one grant: the revocation epoch is bumped (0→1
// on the first revoke), journaled, with reason and time. Revoking twice is
// refused; ResolveGrant then reports the bumped epoch and Revoked=true.
func (s *Store) RevokeGrant(now time.Time, grantID, reason string) error {
	if err := requireAuthorityJournal(s); err != nil {
		return err
	}
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var epoch int64
	var revoked sql.NullInt64
	err = tx.QueryRow(`SELECT revocation_epoch, revoked_at_ms FROM grants WHERE grant_id=?`, grantID).Scan(&epoch, &revoked)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrGrantNotFound
	}
	if err != nil {
		return err
	}
	if revoked.Valid {
		return ErrGrantRevoked
	}
	if _, err := tx.Exec(`UPDATE grants SET revocation_epoch=?, revoked_at_ms=?, revocation_reason=? WHERE grant_id=?`,
		epoch+1, ms(now), reason, grantID); err != nil {
		return err
	}
	return tx.Commit()
}

// ResolveGrant returns the recorded grant with its current revocation epoch
// and derived revoked state.
func (s *Store) ResolveGrant(grantID string) (Grant, error) {
	var g Grant
	var audience, ops, dests, classes, scope, parent sql.NullString
	var session, digest, leaseID, proof, reason sql.NullString
	var notBefore, expires, createdAt, leaseTerm, leaseEpoch int64
	var revokedAt sql.NullInt64
	var epoch int64
	err := s.r.QueryRow(`SELECT grant_id, issuer_id, subject_principal_id, audience_json,
		parent_grant_id, parent_scope_json, entity_id, capability_id, generation,
		operations_json, session_id, action_digest, destination_entity_ids_json,
		data_classes_json, not_before_ms, expires_at_ms, revocation_epoch,
		revoked_at_ms, revocation_reason, lease_id, lease_term, lease_epoch,
		proof_ref, created_at_ms FROM grants WHERE grant_id=?`, grantID).
		Scan(&g.GrantID, &g.IssuerID, &g.Subject, &audience,
			&parent, &scope, &g.EntityID, &g.CapabilityID, &g.Generation,
			&ops, &session, &digest, &dests, &classes, &notBefore, &expires,
			&epoch, &revokedAt, &reason, &leaseID, &leaseTerm, &leaseEpoch,
			&proof, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Grant{}, ErrGrantNotFound
	}
	if err != nil {
		return Grant{}, err
	}
	g.Audience = strList(audience)
	g.ParentGrantID = parent.String
	g.Operations = strList(ops)
	g.Destinations = strList(dests)
	g.DataClasses = strList(classes)
	g.SessionID, g.ActionDigest, g.ProofRef = session.String, digest.String, proof.String
	g.LeaseID, g.RevocationReason = leaseID.String, reason.String
	g.LeaseTerm, g.LeaseEpoch = uint64(leaseTerm), uint64(leaseEpoch)
	g.NotBeforeMS, g.ExpiresAtMS, g.CreatedAtMS = notBefore, expires, createdAt
	g.RevocationEpoch = uint64(epoch)
	g.Revoked = revokedAt.Valid
	if scope.Valid && scope.String != "" {
		var ps GrantParentScope
		if err := json.Unmarshal([]byte(scope.String), &ps); err != nil {
			return Grant{}, fmt.Errorf("fabric/store: corrupt parent scope on grant %s: %w", grantID, err)
		}
		g.ParentScope = &ps
	}
	return g, nil
}

// IssueLease records one fenced lease as a single journaled transition.
// authority_term and resource_epoch must be positive; referenced grant ids
// must exist and be live. A duplicate lease id conflicts.
func (s *Store) IssueLease(now time.Time, l Lease) error {
	if err := requireAuthorityJournal(s); err != nil {
		return err
	}
	if l.LeaseID == "" || l.EntityID == "" || l.CapabilityID == "" || l.HolderPrincipalID == "" {
		return fmt.Errorf("%w: lease requires id, entity, capability and holder", ErrLeaseInvalid)
	}
	if l.AuthorityTerm == 0 || l.ResourceEpoch == 0 {
		return fmt.Errorf("%w: lease requires a positive authority term and resource epoch", ErrLeaseInvalid)
	}
	if l.ExpiresAtMS <= ms(now) {
		return fmt.Errorf("%w: lease expiry must be in the future", ErrLeaseInvalid)
	}
	for _, id := range l.GrantIDs {
		g, err := s.ResolveGrant(id)
		if err != nil {
			return fmt.Errorf("%w: lease references grant %s: %v", ErrLeaseInvalid, id, err)
		}
		if g.Revoked {
			return fmt.Errorf("%w: lease references revoked grant %s", ErrLeaseInvalid, id)
		}
	}
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var existing string
	err = tx.QueryRow(`SELECT lease_id FROM leases WHERE lease_id=?`, l.LeaseID).Scan(&existing)
	if err == nil {
		return ErrLeaseConflict
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	// Re-confirm referenced grants are still live inside the serialized tx.
	for _, id := range l.GrantIDs {
		var revoked sql.NullInt64
		err = tx.QueryRow(`SELECT revoked_at_ms FROM grants WHERE grant_id=?`, id).Scan(&revoked)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: lease references missing grant %s", ErrLeaseInvalid, id)
		}
		if err != nil {
			return err
		}
		if revoked.Valid {
			return fmt.Errorf("%w: lease references revoked grant %s", ErrLeaseInvalid, id)
		}
	}
	if _, err := tx.Exec(`INSERT INTO leases (
		lease_id, entity_id, capability_id, holder_principal_id, grant_ids_json,
		authority_term, resource_epoch, expires_at_ms, state, revocation_epoch,
		created_at_ms, renewed_at_ms, released_at_ms, revocation_reason)
		VALUES (?,?,?,?,?,?,?,?,'active',0,?,NULL,NULL,NULL)`,
		l.LeaseID, l.EntityID, l.CapabilityID, l.HolderPrincipalID, mustJSON(l.GrantIDs),
		int64(l.AuthorityTerm), int64(l.ResourceEpoch), l.ExpiresAtMS, ms(now)); err != nil {
		return err
	}
	return tx.Commit()
}

// renewOrReleaseLocked loads one lease row inside the caller's transaction.
type leaseRow struct {
	state   string
	term    int64
	epoch   int64
	expires int64
}

func (s *Store) loadLeaseForUpdate(tx *transaction, leaseID string) (leaseRow, error) {
	var r leaseRow
	err := tx.QueryRow(`SELECT state, authority_term, resource_epoch, expires_at_ms FROM leases WHERE lease_id=?`, leaseID).
		Scan(&r.state, &r.term, &r.epoch, &r.expires)
	if errors.Is(err, sql.ErrNoRows) {
		return leaseRow{}, ErrLeaseNotFound
	}
	if err != nil {
		return leaseRow{}, err
	}
	return r, nil
}

// RenewLease extends one active, unexpired lease: the authority term is
// incremented (monotonic fence) and the expiry moved to `until`. Renewal never
// revives a released/revoked lease and never extends an expired one — the
// caller must issue a fresh lease instead.
func (s *Store) RenewLease(now time.Time, leaseID string, until int64) error {
	if err := requireAuthorityJournal(s); err != nil {
		return err
	}
	if until <= ms(now) {
		return fmt.Errorf("%w: renewal expiry must be in the future", ErrLeaseState)
	}
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	r, err := s.loadLeaseForUpdate(tx, leaseID)
	if err != nil {
		return err
	}
	if r.state != LeaseActive {
		return fmt.Errorf("%w: cannot renew a %s lease; stale epochs are never revived", ErrLeaseState, r.state)
	}
	if ms(now) >= r.expires {
		return fmt.Errorf("%w: lease expired; renewal cannot revive an expired lease", ErrLeaseState)
	}
	if _, err := tx.Exec(`UPDATE leases SET authority_term=?, expires_at_ms=?, renewed_at_ms=? WHERE lease_id=?`,
		r.term+1, until, ms(now), leaseID); err != nil {
		return err
	}
	return tx.Commit()
}

// ReleaseLease durably releases an active lease (state -> released). Released
// is terminal: renewing or re-issuing under the same lease id is refused.
func (s *Store) ReleaseLease(now time.Time, leaseID string) error {
	if err := requireAuthorityJournal(s); err != nil {
		return err
	}
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	r, err := s.loadLeaseForUpdate(tx, leaseID)
	if err != nil {
		return err
	}
	if r.state != LeaseActive {
		return fmt.Errorf("%w: cannot release a %s lease", ErrLeaseState, r.state)
	}
	if _, err := tx.Exec(`UPDATE leases SET state='released', released_at_ms=? WHERE lease_id=?`, ms(now), leaseID); err != nil {
		return err
	}
	return tx.Commit()
}

// RevokeLease durably revokes an active lease (state -> revoked) and bumps its
// revocation epoch.
func (s *Store) RevokeLease(now time.Time, leaseID, reason string) error {
	if err := requireAuthorityJournal(s); err != nil {
		return err
	}
	tx, err := s.begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var state string
	var epoch int64
	err = tx.QueryRow(`SELECT state, revocation_epoch FROM leases WHERE lease_id=?`, leaseID).Scan(&state, &epoch)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrLeaseNotFound
	}
	if err != nil {
		return err
	}
	if state != LeaseActive {
		return fmt.Errorf("%w: cannot revoke a %s lease", ErrLeaseState, state)
	}
	if _, err := tx.Exec(`UPDATE leases SET state='revoked', revocation_epoch=?, revocation_reason=? WHERE lease_id=?`,
		epoch+1, reason, leaseID); err != nil {
		return err
	}
	return tx.Commit()
}

// ResolveLeaseEntity returns the object entity a lease record covers — the
// GrantAuthority.LeaseBound read half (FNDW9-01). The halgw send boundary uses
// it to refuse a lease-scoped fence whose lease covers a different object than
// the grant (cross-object lease claims). ErrLeaseNotFound when the lease id is
// not recorded; the column is NOT NULL so a row always has an entity.
func (s *Store) ResolveLeaseEntity(leaseID string) (string, error) {
	var entity string
	err := s.r.QueryRow(`SELECT entity_id FROM leases WHERE lease_id=?`, leaseID).Scan(&entity)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrLeaseNotFound
	}
	if err != nil {
		return "", err
	}
	return entity, nil
}

// ResolveLease reports the current fenced term/epoch of a lease and whether it
// is held at `now` — held means state == active and now < expiry. This is the
// GrantAuthority.Lease shape the halgw send boundary consumes; a lease whose
// claim names a stale term/epoch is refused by comparing against this result.
func (s *Store) ResolveLease(now time.Time, leaseID string) (term, epoch uint64, held bool, err error) {
	r, err := s.resolveLease(now, leaseID)
	if err != nil {
		return 0, 0, false, err
	}
	return r.term, r.epoch, r.held, nil
}

type resolvedLease struct {
	term, epoch uint64
	held        bool
}

// GetLease returns the full stored lease row read-only (entity, capability,
// holder principal, grant ids, term, epoch, expiry, state, revocation — all
// columns exist on `leases` since schema rev 3, so holder/capability identity
// is row-based, not registry-inferred; FNDW10-02 collision compares can read
// it directly). No schema change or backfill was needed.
func (s *Store) GetLease(leaseID string) (Lease, error) {
	var l Lease
	var grantIDs, reason sql.NullString
	var created, renewed, released, expires, term, epoch, revEpoch int64
	var grantIDsJSON string
	err := s.r.QueryRow(`SELECT lease_id, entity_id, capability_id, holder_principal_id,
		grant_ids_json, authority_term, resource_epoch, expires_at_ms, state,
		revocation_epoch, created_at_ms, COALESCE(renewed_at_ms,0),
		COALESCE(released_at_ms,0), COALESCE(revocation_reason,'')
		FROM leases WHERE lease_id=?`, leaseID).
		Scan(&l.LeaseID, &l.EntityID, &l.CapabilityID, &l.HolderPrincipalID,
			&grantIDsJSON, &term, &epoch, &expires, &l.State,
			&revEpoch, &created, &renewed, &released, &reason)
	if errors.Is(err, sql.ErrNoRows) {
		return Lease{}, ErrLeaseNotFound
	}
	if err != nil {
		return Lease{}, err
	}
	if err := json.Unmarshal([]byte(grantIDsJSON), &l.GrantIDs); err != nil {
		return Lease{}, fmt.Errorf("fabric/store: corrupt grant ids on lease %s: %w", leaseID, err)
	}
	l.AuthorityTerm, l.ResourceEpoch = uint64(term), uint64(epoch)
	l.ExpiresAtMS, l.CreatedAtMS, l.RenewedAtMS, l.ReleasedAtMS = expires, created, renewed, released
	l.RevocationEpoch, l.RevocationReason = uint64(revEpoch), reason.String
	_ = grantIDs
	return l, nil
}

// ListLeases enumerates stored lease rows read-only, optionally filtered by
// state, ordered by lease_id, bounded by limit (more=true when a page remains
// and after is the exclusive continuation id).
func (s *Store) ListLeases(states []string, after string, limit int) ([]Lease, bool, error) {
	if limit <= 0 {
		limit = 256
	}
	query := `SELECT lease_id FROM leases`
	var conds []string
	var args []any
	if len(states) > 0 {
		marks := strings.Repeat("?,", len(states)-1) + "?"
		conds = append(conds, "state IN ("+marks+")")
		for _, st := range states {
			args = append(args, st)
		}
	}
	if after != "" {
		conds = append(conds, "lease_id > ?")
		args = append(args, after)
	}
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += " ORDER BY lease_id LIMIT ?"
	args = append(args, limit+1)
	rows, err := s.r.Query(query, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var out []Lease
	more := false
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, false, err
		}
		if len(out) == limit {
			more = true
			break
		}
		l, err := s.GetLease(id)
		if err != nil {
			return nil, false, err
		}
		out = append(out, l)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	return out, more, nil
}

func (s *Store) resolveLease(now time.Time, leaseID string) (resolvedLease, error) {
	var state string
	var term, epoch, expires int64
	err := s.r.QueryRow(`SELECT state, authority_term, resource_epoch, expires_at_ms FROM leases WHERE lease_id=?`, leaseID).
		Scan(&state, &term, &epoch, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		return resolvedLease{}, ErrLeaseNotFound
	}
	if err != nil {
		return resolvedLease{}, err
	}
	held := state == LeaseActive && ms(now) < expires
	return resolvedLease{term: uint64(term), epoch: uint64(epoch), held: held}, nil
}

func mustJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic("fabric/store: marshal authority column: " + err.Error())
	}
	return string(b)
}

func strList(n sql.NullString) []string {
	if !n.Valid || n.String == "" {
		return nil
	}
	var out []string
	if err := json.Unmarshal([]byte(n.String), &out); err != nil {
		return nil
	}
	return out
}
