// Package enroll is BLUEPRINT §9.4's mint: it turns an operator/account nkey
// pair and a worker id into the three artifacts bus auth needs — an operator
// JWT and an account JWT for the embedded server's trusted-operator mode, and
// a NATS .creds user file whose permission strings come from the §9.2 subject
// helpers, never from hand-written subjects (§21:1119's trap).
//
// v0's trust anchor is unchanged from §9.4's own sentence: whoever can ssh to
// the coordinator host (and read the ledger) is the operator, and enroll is
// not a bus operation — it writes files next to the ledger. Everything here
// is offline minting: a newly minted user connects to the embedded server
// without any server reload, because the account that signed it is already in
// the resolver (§A.2.5).
package enroll

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	jwt "github.com/nats-io/jwt/v2"
	nkeys "github.com/nats-io/nkeys"

	"github.com/phenomenon0/fabric/bus"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
)

// inbox is the one NATS subject every principal needs on both sides: replies
// to requests arrive on it (AssignAck, RenewAck, JetStream API answers) and
// responses are published to it.
const inbox = "_INBOX.>"

// The op token of each worker-originated task op, in the order the seven
// SubjTaskOp helpers build them (§A.3.2). One table, so the permission
// strings and the coordinator's wildcard subscriptions cannot drift.
var taskOps = []string{"start", "renew", "progress", "complete", "runappend", "runread", "block"}

// Authority is one operator plus its system and business accounts. It is what
// fabricd's first boot self-mints (§A.2.1) and what `fabric enroll` uses to
// sign users.
//
// Two accounts, not one: in trusted-operator mode nats-server refuses to run
// JetStream on the operator's system account (and refuses an unsigned
// internal "$SYS"), while per-account JetStream is only enabled by the
// business account's own claims. So the operator designates a dedicated
// system account for the server's internal subscriptions and the business
// account — the one every user JWT belongs to — carries the JetStream limits
// the bus's KV/stream/object APIs need.
type Authority struct {
	opKP, sysKP, accKP nkeys.KeyPair
	operatorJWT        string // signed operator claims
	systemJWT          string // signed system-account claims (by the operator)
	accountJWT         string // signed business-account claims (by the operator)
}

// jetStreamUnlimited is the business account's JetStream limits: enabled
// (nonzero storage) and unbounded (NoLimit), matching the server's own
// dynamic JetStream config. jwt's NewAccountClaims starts with JetStream
// disabled (zero limits), which would refuse every KV/stream/object API the
// bus needs.
var jetStreamUnlimited = jwt.JetStreamLimits{
	MemoryStorage: jwt.NoLimit, DiskStorage: jwt.NoLimit,
	Streams: jwt.NoLimit, Consumer: jwt.NoLimit,
}

func newAccountClaims(accPub string) *jwt.AccountClaims {
	acc := jwt.NewAccountClaims(accPub)
	acc.Limits.JetStreamLimits = jetStreamUnlimited
	return acc
}

// NewAuthority mints a fresh operator, system account and business account
// and signs all three (§A.2.1): the operator JWT is the embedded server's
// trust anchor, the resolver serves the two account JWTs, and the operator's
// SystemAccount names the dedicated system account so JetStream's internal
// subscriptions have a real account to run on.
func NewAuthority() (*Authority, error) {
	opKP, err := nkeys.CreateOperator()
	if err != nil {
		return nil, fmt.Errorf("enroll: operator nkey: %w", err)
	}
	opPub, err := opKP.PublicKey()
	if err != nil {
		return nil, err
	}
	sysKP, err := nkeys.CreateAccount()
	if err != nil {
		return nil, fmt.Errorf("enroll: system account nkey: %w", err)
	}
	sysPub, err := sysKP.PublicKey()
	if err != nil {
		return nil, err
	}
	accKP, err := nkeys.CreateAccount()
	if err != nil {
		return nil, fmt.Errorf("enroll: account nkey: %w", err)
	}
	accPub, err := accKP.PublicKey()
	if err != nil {
		return nil, err
	}
	opClaims := jwt.NewOperatorClaims(opPub)
	opClaims.SystemAccount = sysPub
	operatorJWT, err := opClaims.Encode(opKP)
	if err != nil {
		return nil, fmt.Errorf("enroll: operator JWT: %w", err)
	}
	// The system account carries no JetStream limits on purpose: the server
	// refuses to enable JetStream on its own system account.
	systemJWT, err := jwt.NewAccountClaims(sysPub).Encode(opKP)
	if err != nil {
		return nil, fmt.Errorf("enroll: system account JWT: %w", err)
	}
	accountJWT, err := newAccountClaims(accPub).Encode(opKP)
	if err != nil {
		return nil, fmt.Errorf("enroll: account JWT: %w", err)
	}
	return &Authority{opKP: opKP, sysKP: sysKP, accKP: accKP,
		operatorJWT: operatorJWT, systemJWT: systemJWT, accountJWT: accountJWT}, nil
}

// OperatorJWT and AccountJWT are the signed claims of this authority.
func (a *Authority) OperatorJWT() string { return a.operatorJWT }
func (a *Authority) AccountJWT() string  { return a.accountJWT }

// SystemAccountJWT is the operator's dedicated system account claim; the
// resolver must serve it beside the business account.
func (a *Authority) SystemAccountJWT() string { return a.systemJWT }

// PublicKeys are the nkey public ids, for naming resolver entries and logs.
func (a *Authority) OperatorPublicKey() (string, error) { return a.opKP.PublicKey() }
func (a *Authority) AccountPublicKey() (string, error)  { return a.accKP.PublicKey() }

// ServerAuth is the natsbus config that starts an embedded server trusting
// this authority: operator JWT plus the system and business account JWTs
// seeded into the in-memory resolver (§A.2.5).
func (a *Authority) ServerAuth() *natsbus.ServerAuth {
	return &natsbus.ServerAuth{
		OperatorJWT: a.operatorJWT,
		Accounts:    []string{a.systemJWT, a.accountJWT},
	}
}

// Permissions is one user's subject allow lists. Publish and Subscribe are
// jwt.Permission Allow lists; Deny stays empty (least privilege is expressed
// by what is not allowed).
type Permissions struct {
	Subscribe []string
	Publish   []string

	// DenyPublish is subtracted from Publish by the server, and it exists
	// because one entry in an allow list — "$JS.API.>" — is not decomposable
	// into an allow list of its own. The JetStream API's read verbs vary in
	// arity by client version (CONSUMER.CREATE takes two, three or four
	// tokens depending on whether the consumer and filter are named), so an
	// enumerated allow list is a thing that silently stops covering a lane the
	// next nats.go release starts using — the precise failure mode §9.4 has
	// already shipped once. Deny names the handful of verbs that are
	// destructive, which is a closed set that does not drift.
	DenyPublish []string
}

// CoordinatorPermissions is §A.2.3's table for the coordinator's own user
// (and any fabricd -nats standby): every task lane incl. the per-worker
// forms, the cell mailbox, both KV buckets and full JetStream API — the
// coordinator is the process that creates buckets and streams.
//
// §13.2 federation is what makes the following reachable, but the hole is
// pre-existing: "$KV.>" is not "this cell's two buckets", it is every bucket
// in the account. A coordinator holding creds minted for cell "lab" can
// publish "$KV.FABRIC_CELLS." + bus.KeyCoord("home") — a legal "$KV.>"
// publish — and overwrite the PARENT's coordinator-lease value, in the very
// bucket Invariant XV's fence is built on. "$O.>" has the same shape for the
// object store. Both are narrowed to this cell's own keys, built from
// bus.KeyWorkers/bus.KeyCells so the permission can never name a key the
// bucket layout does not have (BLUEPRINT.md:1341's own gotcha).
func CoordinatorPermissions(cell string) Permissions {
	return Permissions{
		Subscribe: []string{
			"fabric." + cell + ".>",
			inbox,
		},
		Publish: []string{
			"fabric." + cell + ".>",
			"$JS.API.>",
			// A durable consumer's ack (§9.2's reliable lane). The consumer is
			// AckExplicit, so without this every frame it handles redelivers
			// forever — and silently, because nc.Publish is async and returns
			// nil for a refused publish. $JS.API.> does not cover it: NATS
			// matches a token at a time and ACK is not API.
			"$JS.ACK.>",
			"$KV.FABRIC_WORKERS." + bus.KeyWorkers(cell) + ">",
			"$KV.FABRIC_CELLS." + bus.KeyCells(cell) + ">",
			"$O.FABRIC_OBJECTS.>",
			inbox,
		},
		// Cell-scoping the KV/object lines above still leaves "$JS.API.>"
		// itself account-wide JetStream admin (same reasoning as
		// denyJetStreamAdmin below), and the coordinator is a worse holder of
		// it than a worker: unlike a worker it also DOES need STREAM.CREATE
		// and STREAM.UPDATE, because it is the process that calls
		// CreateOrUpdateKeyValue (bus/nats/nats.go openKV, only when b.srv !=
		// nil) to make the buckets in the first place. Denying those two
		// would fail fabricd's own boot self-mint at the first bucket open.
		// DELETE/PURGE/SNAPSHOT/RESTORE/MSG.DELETE/ACCOUNT.PURGE stay denied
		// — those are exactly the verbs the escalation above needs: a
		// coordinator minted for "lab" purging KV_FABRIC_CELLS account-wide
		// via $JS.API, which no DenyPublish used to permit.
		DenyPublish: denyCoordinatorJetStreamAdmin,
	}
}

// WorkerPermissions is §A.2.3's least-privilege table for worker W on node N
// of cell C: it subscribes only its own assign/cancel and command lanes, and
// publishes only to its own task-op lanes (§A.3.2's per-worker subjects — the
// load-bearing part), its own advert key, its replies and the JetStream API
// its KV/object use rides. Every string is derived from the bus subject
// helpers.
func WorkerPermissions(cell, node, worker string) Permissions {
	return workerPermissions(cell, node, worker, worker)
}

// WorkerPermissionsAnyLane is the negative control: WorkerPermissions with the
// six per-worker publish lanes widened to every worker's lanes ("fabric.
// <cell>.task.<op>.>"). That is the permission shape §9.4's per-worker
// subjects exist to remove — a worker minted this way CAN forge another
// worker's Complete, because the server no longer refuses the publish and the
// coordinator's own check sees a subject that agrees with the forged body.
// The gate test mints one to prove test 2 would go red without the per-worker
// permission.
func WorkerPermissionsAnyLane(cell, node, worker string) Permissions {
	return workerPermissions(cell, node, worker, ">")
}

func workerPermissions(cell, node, worker, opWorker string) Permissions {
	sub := []string{
		bus.SubjAssign(cell, worker),
		bus.SubjCancel(cell, worker),
		// Its own task-op lanes as subscriptions, named with the helper's
		// wildcard form so the token can never drift from the coordinator's.
		bus.SubjTaskOp(cell, "*", worker),
		bus.SubjCmd(cell, ">"),
		bus.SubjCmdAt(cell, node, ">"),
		inbox,
	}
	pub := []string{
		// Publish: only its own lane of each op — worker-originated ops are
		// per-worker subjects, so this is what makes a forged Complete from a
		// foreign enrolled worker a server-side refusal (§A.3.2).
		inbox,
		"$JS.API.>",
		// As the coordinator's: an AckExplicit consumer that cannot ack stalls
		// into endless redelivery and says nothing about it.
		"$JS.ACK.>",
		// Announce writes only its own advert key (§9.2's FABRIC_WORKERS).
		"$KV.FABRIC_WORKERS." + bus.KeyWorker(cell, worker),
		// §11's spill: this worker's own object-store writes.
		"$O.FABRIC_OBJECTS.>",
	}
	for _, op := range taskOps {
		pub = append(pub, bus.SubjTaskOp(cell, op, opWorker))
	}
	return Permissions{Subscribe: sub, Publish: pub, DenyPublish: denyJetStreamAdmin}
}

// denyJetStreamAdmin is what stops "$JS.API.>" in a worker's allow list from
// being account-wide JetStream admin. Every principal here is minted into one
// business account and nats-server authorizes the JetStream API purely by
// subject, so the allow line alone lets any enrolled worker delete or purge
// KV_FABRIC_CELLS — erasing the coordinator epoch counter that Invariant XV's
// fence is built on, after which the next holder starts again at 1 while a
// partitioned worker still remembers 7.
//
// The set is the destructive verbs only. A worker binds every bucket fabricd
// made (bus/nats openKV and objectStore) and creates none, so it never needs
// STREAM.CREATE or STREAM.UPDATE; if that ever stops being true the bucket
// open fails loudly at startup rather than a lane going quiet. Read verbs are
// deliberately not enumerated — see Permissions.DenyPublish.
var denyJetStreamAdmin = []string{
	"$JS.API.STREAM.DELETE.>",
	"$JS.API.STREAM.PURGE.>",
	"$JS.API.STREAM.CREATE.>",
	"$JS.API.STREAM.UPDATE.>",
	"$JS.API.STREAM.SNAPSHOT.>",
	"$JS.API.STREAM.RESTORE.>",
	"$JS.API.STREAM.MSG.DELETE.>",
	"$JS.API.ACCOUNT.PURGE.>",
}

// denyCoordinatorJetStreamAdmin is denyJetStreamAdmin minus STREAM.CREATE.>
// and STREAM.UPDATE.>: the coordinator, unlike a worker, IS the bucket maker
// (openKV calls CreateOrUpdateKeyValue when b.srv != nil), so those two verbs
// must stay allowed. DELETE, PURGE, SNAPSHOT, RESTORE, MSG.DELETE and
// ACCOUNT.PURGE stay denied — CoordinatorPermissions's doc comment above has
// the escalation this closes.
var denyCoordinatorJetStreamAdmin = []string{
	"$JS.API.STREAM.DELETE.>",
	"$JS.API.STREAM.PURGE.>",
	"$JS.API.STREAM.SNAPSHOT.>",
	"$JS.API.STREAM.RESTORE.>",
	"$JS.API.STREAM.MSG.DELETE.>",
	"$JS.API.ACCOUNT.PURGE.>",
}

// Creds is one minted user: the signed user JWT and its seed, in the two
// halves of a NATS .creds file.
type Creds struct {
	UserJWT string
	Seed    []byte
	// Name is the human name the claims carry (the worker id or role).
	Name string
}

// MintUser signs a user nkey with this authority's account key (§A.2.2):
// UserClaims{Subject: userPub, Issuer: accountPub (set by Encode),
// Name: name} plus the permission allow lists. The returned creds are valid
// on any server that trusts this authority, with no reload.
func (a *Authority) MintUser(name string, p Permissions) (*Creds, error) {
	kp, err := nkeys.CreateUser()
	if err != nil {
		return nil, fmt.Errorf("enroll: user nkey: %w", err)
	}
	pub, err := kp.PublicKey()
	if err != nil {
		return nil, err
	}
	uc := jwt.NewUserClaims(pub)
	uc.Name = name
	uc.Permissions.Pub.Allow = append([]string(nil), p.Publish...)
	uc.Permissions.Pub.Deny = append([]string(nil), p.DenyPublish...)
	uc.Permissions.Sub.Allow = append([]string(nil), p.Subscribe...)
	userJWT, err := uc.Encode(a.accKP)
	if err != nil {
		return nil, fmt.Errorf("enroll: user JWT for %s: %w", name, err)
	}
	seed, err := kp.Seed()
	if err != nil {
		return nil, err
	}
	return &Creds{UserJWT: userJWT, Seed: seed, Name: name}, nil
}

// File returns the canonical NATS .creds bytes for these creds: the fenced
// user JWT block then the fenced seed block (jwt.FormatUserConfig).
func (c *Creds) File() ([]byte, error) {
	b, err := jwt.FormatUserConfig(c.UserJWT, c.Seed)
	if err != nil {
		return nil, fmt.Errorf("enroll: format creds for %s: %w", c.Name, err)
	}
	return b, nil
}

var (
	errNoOperator = errors.New("enroll: no operator state in the directory")
	errNoAccount  = errors.New("enroll: no account state in the directory")
)

// State file names inside an auth directory (§A.2.1: secrets live next to the
// ledger, under an auth/ directory, 0600). The seeds are what mint future
// users and revoke old ones; the JWTs are what a server trusts and a resolver
// serves.
const (
	OperatorSeedFile = "operator.seed"
	AccountSeedFile  = "account.seed"
	SystemSeedFile   = "system.seed"
	OperatorJWTFile  = "operator.jwt"
	AccountJWTFile   = "account.jwt"
	SystemJWTFile    = "system.jwt"
)

// SaveState writes this authority's secrets and JWTs into dir (created if
// needed), all 0600. fabricd's boot self-mint and the first `fabric enroll`
// on a host both call it, so a later enroll reuses the same authority instead
// of minting a second one the server does not trust.
func (a *Authority) SaveState(dir string) error {
	opSeed, err := a.opKP.Seed()
	if err != nil {
		return err
	}
	sysSeed, err := a.sysKP.Seed()
	if err != nil {
		return err
	}
	accSeed, err := a.accKP.Seed()
	if err != nil {
		return err
	}
	files := map[string][]byte{
		OperatorSeedFile: opSeed,
		AccountSeedFile:  accSeed,
		SystemSeedFile:   sysSeed,
		OperatorJWTFile:  []byte(a.operatorJWT),
		AccountJWTFile:   []byte(a.accountJWT),
		SystemJWTFile:    []byte(a.systemJWT),
	}
	for name, b := range files {
		if err := writeSecret(filepath.Join(dir, name), b); err != nil {
			return err
		}
	}
	return nil
}

// LoadState rebuilds an Authority from a directory SaveState wrote.
func LoadState(dir string) (*Authority, error) {
	opSeed, err := readSecret(filepath.Join(dir, OperatorSeedFile))
	if err != nil {
		return nil, errNoOperator
	}
	sysSeed, err := readSecret(filepath.Join(dir, SystemSeedFile))
	if err != nil {
		return nil, errNoAccount
	}
	accSeed, err := readSecret(filepath.Join(dir, AccountSeedFile))
	if err != nil {
		return nil, errNoAccount
	}
	return FromSeeds(opSeed, sysSeed, accSeed)
}

// FromSeeds builds an Authority from persisted operator, system-account and
// business-account seeds.
func FromSeeds(opSeed, sysSeed, accSeed []byte) (*Authority, error) {
	opKP, err := nkeys.FromSeed(opSeed)
	if err != nil {
		return nil, fmt.Errorf("enroll: operator seed: %w", err)
	}
	sysKP, err := nkeys.FromSeed(sysSeed)
	if err != nil {
		return nil, fmt.Errorf("enroll: system account seed: %w", err)
	}
	accKP, err := nkeys.FromSeed(accSeed)
	if err != nil {
		return nil, fmt.Errorf("enroll: account seed: %w", err)
	}
	opPub, err := opKP.PublicKey()
	if err != nil {
		return nil, err
	}
	sysPub, err := sysKP.PublicKey()
	if err != nil {
		return nil, err
	}
	accPub, err := accKP.PublicKey()
	if err != nil {
		return nil, err
	}
	opClaims := jwt.NewOperatorClaims(opPub)
	opClaims.SystemAccount = sysPub
	operatorJWT, err := opClaims.Encode(opKP)
	if err != nil {
		return nil, err
	}
	systemJWT, err := jwt.NewAccountClaims(sysPub).Encode(opKP)
	if err != nil {
		return nil, err
	}
	accountJWT, err := newAccountClaims(accPub).Encode(opKP)
	if err != nil {
		return nil, err
	}
	return &Authority{opKP: opKP, sysKP: sysKP, accKP: accKP,
		operatorJWT: operatorJWT, systemJWT: systemJWT, accountJWT: accountJWT}, nil
}

func writeSecret(path string, b []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o600)
}

func readSecret(path string) ([]byte, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return b, nil
}
