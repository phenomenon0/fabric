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
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"

	jwt "github.com/nats-io/jwt/v2"
	nkeys "github.com/nats-io/nkeys"

	"github.com/phenomenon0/fabric/bus"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
)

// privateInboxPrefix is extended with the freshly minted user public key. A
// user may subscribe only to that private response tree; a responder uses the
// NATS response permission below instead of a blanket publish grant on every
// user's inbox.  The response permission is deliberately short lived and
// single-shot: every fabric request/reply exchange has one answer.
const privateInboxPrefix = "_INBOX."

const responseExpiry = 2 * time.Minute

// CredentialTTL bounds the lifetime of every user JWT this authority signs.
// Re-enrolling renews the signed token in-place (and keeps its user nkey, so a
// running nats.go client retains its private inbox prefix). NATS enforces the
// expiration on existing connections as well as at CONNECT time.
//
// This is a bounded-revocation mechanism, not a claim of immediate revocation:
// an emergency cut-off still requires withdrawing or rotating the
// authority/server account. Workers do not renew themselves (only fabricd
// does), so a short window only ever kicks the operator's own machines off;
// the fleet is owned hardware, so the window is a year. Re-enroll to renew.
const CredentialTTL = 365 * 24 * time.Hour

// Authority state is a handful of nkey seeds and JWTs. Refuse unexpectedly
// large files before parsing them so a corrupted or attacker-controlled state
// directory cannot make startup allocate without bound.
const maxStateFileBytes = 64 << 10

func privateInbox(user string) string { return privateInboxPrefix + user + ".>" }

// The op token of each worker-originated task op, in the order the seven
// SubjTaskOp helpers build them (§A.3.2). One table, so the permission
// strings and the coordinator's wildcard subscriptions cannot drift.
var taskOps = []string{"start", "renew", "progress", "complete", "runappend", "runread", "block", "delegate"}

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
// of cell C: it subscribes only its own assign/cancel and explicitly enrolled
// command capabilities, and publishes only to its own task-op lanes (§A.3.2's
// per-worker subjects — the load-bearing part), its own advert key, replies
// through NATS' response grant, and the specific JetStream operations its
// worker runtime uses.
//
// A capability is part of the authorization boundary. A bare cmd.> grant lets
// any enrolled worker join another capability's queue group and either steal a
// request or forge its answer. Callers that do not know a worker's capability
// set get no command subscription at all; task placement remains available.
// The variadic form keeps existing task-only enrollment call sites source
// compatible while making an accidental wildcard impossible.
func WorkerPermissions(cell, node, worker string, capabilities ...string) Permissions {
	return workerPermissions(cell, node, worker, worker, capabilities)
}

// WorkerPermissionsAnyLane is the negative control: WorkerPermissions with the
// seven per-worker publish lanes widened to every worker's lanes ("fabric.
// <cell>.task.<op>.>"). That is the permission shape §9.4's per-worker
// subjects exist to remove — a worker minted this way CAN forge another
// worker's Complete, because the server no longer refuses the publish and the
// coordinator's own check sees a subject that agrees with the forged body.
// The gate test mints one to prove test 2 would go red without the per-worker
// permission.
func WorkerPermissionsAnyLane(cell, node, worker string, capabilities ...string) Permissions {
	return workerPermissions(cell, node, worker, ">", capabilities)
}

func workerPermissions(cell, node, worker, opWorker string, capabilities []string) Permissions {
	sub := []string{
		bus.SubjAssign(cell, worker),
		bus.SubjCancel(cell, worker),
	}
	for _, capability := range capabilities {
		if err := bus.CheckToken("capability", capability); err != nil {
			// Permission constructors are intentionally total for compatibility;
			// an invalid capability must never turn into a wildcard grant.
			continue
		}
		sub = append(sub, bus.SubjCmd(cell, capability), bus.SubjCmdAt(cell, node, capability))
	}
	pub := []string{
		// Publish: only its own lane of each op — worker-originated ops are
		// per-worker subjects, so this is what makes a forged Complete from a
		// foreign enrolled worker a server-side refusal (§A.3.2).
		// NATS grants one response to a received request via Permissions.Resp
		// in MintUser; there is intentionally no _INBOX publish allow-list.
		//
		// $JS.API.> is the allow line and Permissions.DenyPublish is what keeps
		// it from being account-wide JetStream administration. An enumerated
		// allow list is the tempting shape and the wrong one: the API's read
		// verbs vary in arity by client version, so the list silently stops
		// covering a lane the next nats.go starts using — §9.4's failure mode
		// that has already shipped once. Deny names the destructive verbs,
		// which is a closed set that does not drift.
		"$JS.API.>",
		// As the coordinator's: an AckExplicit consumer that cannot ack stalls
		// into endless redelivery and says nothing about it.
		"$JS.ACK.>",
		// Object names are content references, not authority names. The store
		// grants below let a worker fetch an object reference it learns; they
		// do not make the shared store per-task confidential. Per-task object
		// isolation needs a ticket/proxy (or distinct stores), which is above
		// what static NATS subject permissions can express.
		// Announce writes only its own advert key (§9.2's FABRIC_WORKERS).
		"$KV.FABRIC_WORKERS." + bus.KeyWorker(cell, worker),
		// §11's spill: this worker's own object-store writes.
		"$O.FABRIC_OBJECTS.C.>",
		"$O.FABRIC_OBJECTS.M.>",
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
// on any server that trusts this authority, with no reload. Its JWT always
// expires within CredentialTTL; use the enrollment helpers to renew a file
// before then.
func (a *Authority) MintUser(name string, p Permissions) (*Creds, error) {
	kp, err := nkeys.CreateUser()
	if err != nil {
		return nil, fmt.Errorf("enroll: user nkey: %w", err)
	}
	return a.mintUser(name, p, kp)
}

// mintUser signs a user key that is either freshly created or recovered from
// a credential being renewed. Keeping the nkey stable on renewal is required:
// nats.go derives the private request inbox prefix before reconnecting, so
// changing the nkey would make a live client unable to subscribe to the new
// claim's response tree.
func (a *Authority) mintUser(name string, p Permissions, kp nkeys.KeyPair) (*Creds, error) {
	pub, err := kp.PublicKey()
	if err != nil {
		return nil, err
	}
	uc := jwt.NewUserClaims(pub)
	uc.Name = name
	uc.Expires = time.Now().Add(CredentialTTL).UTC().Unix()
	uc.Permissions.Pub.Allow = append([]string(nil), p.Publish...)
	uc.Permissions.Pub.Deny = append([]string(nil), p.DenyPublish...)
	// Give a requester a unique reply tree, never the shared _INBOX.> tree.
	// Response publication is separately constrained by Resp, so a worker can
	// answer only a request it actually received and cannot forge an arbitrary
	// reply into another principal's inbox.
	uc.Permissions.Sub.Allow = append(append([]string(nil), p.Subscribe...), privateInbox(pub))
	uc.Permissions.Resp = &jwt.ResponsePermission{MaxMsgs: 1, Expires: responseExpiry}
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
	errNoOperator = fmt.Errorf("enroll: no authority state in the directory: %w", os.ErrNotExist)
	errNoAccount  = errNoOperator

	// ErrCorruptState means this directory contains authority material but is
	// not a complete, validated authority bundle. Host must never turn this
	// into a fresh authority: doing so strands every already-enrolled worker
	// behind a different account key.
	ErrCorruptState = errors.New("enroll: corrupt authority state")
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
	authorityState   = "authority.v1"
)

// SaveState creates a staged, versioned authority bundle. All secret files are
// first written and fsynced under no-follow temporary names; only after every
// final name is in place is the 0600 authority.v1 commit marker renamed into
// view and the directory fsynced. A crash before that marker is a partial
// bundle and LoadState refuses it rather than silently minting a new account.
//
// Host serializes first initialization with authority.lock. SaveState itself
// also refuses to overwrite an existing bundle, so a caller cannot rotate an
// authority accidentally while enrolled workers still trust the old account.
func (a *Authority) SaveState(dir string) error {
	files, err := a.stateFiles()
	if err != nil {
		return err
	}
	fd, err := openAuthorityDir(dir, true)
	if err != nil {
		return err
	}
	defer syscall.Close(fd)
	return saveStateAt(fd, files)
}

func (a *Authority) stateFiles() ([]stateFile, error) {
	opSeed, err := a.opKP.Seed()
	if err != nil {
		return nil, err
	}
	sysSeed, err := a.sysKP.Seed()
	if err != nil {
		return nil, err
	}
	accSeed, err := a.accKP.Seed()
	if err != nil {
		return nil, err
	}
	return []stateFile{
		{OperatorSeedFile, opSeed}, {AccountSeedFile, accSeed}, {SystemSeedFile, sysSeed},
		{OperatorJWTFile, []byte(a.operatorJWT)}, {AccountJWTFile, []byte(a.accountJWT)}, {SystemJWTFile, []byte(a.systemJWT)},
	}, nil
}

type stateFile struct {
	name string
	data []byte
}

// LoadState rebuilds an Authority from a complete, committed state bundle.
// A missing directory/bundle is distinguishable with errors.Is(err,
// os.ErrNotExist); permission, symlink, malformed, and partial-state failures
// retain their real cause and are never translated into "missing".
func LoadState(dir string) (*Authority, error) {
	fd, err := openAuthorityDir(dir, false)
	if errors.Is(err, os.ErrNotExist) {
		return nil, errNoOperator
	}
	if err != nil {
		return nil, err
	}
	defer syscall.Close(fd)
	return loadStateAt(fd)
}

// loadStateAt is LoadState after the authority directory has been opened. Host
// holds authority.lock in that same directory descriptor before calling it, so
// a pathname replacement cannot make the lock protect one directory while the
// state is read from another.
func loadStateAt(fd int) (*Authority, error) {
	committed, err := readStateFile(fd, authorityState)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("enroll: read authority commit: %w", err)
	}
	files, stateErr := readAuthorityFiles(fd)
	if !committedState(committed, err) {
		if stateErr == nil {
			// Legacy six-file authorities were written by older releases. They
			// are accepted only when every file validates; Host will never
			// regenerate over one.
			return authorityFromFiles(files)
		}
		if errors.Is(stateErr, os.ErrNotExist) {
			cleanupStaging(fd)
			return nil, errNoOperator
		}
		return nil, stateErr
	}
	if string(committed) != "fabric-authority-v1\n" {
		return nil, fmt.Errorf("%w: unsupported authority commit marker", ErrCorruptState)
	}
	if stateErr != nil {
		if errors.Is(stateErr, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: committed authority has no state files", ErrCorruptState)
		}
		return nil, stateErr
	}
	return authorityFromFiles(files)
}

func committedState(b []byte, err error) bool { return err == nil && b != nil }

func readAuthorityFiles(fd int) (map[string][]byte, error) {
	files := make(map[string][]byte, 6)
	names := []string{OperatorSeedFile, SystemSeedFile, AccountSeedFile, OperatorJWTFile, SystemJWTFile, AccountJWTFile}
	missing := 0
	for _, name := range names {
		b, err := readStateFile(fd, name)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				missing++
				continue
			}
			return nil, fmt.Errorf("enroll: read %s: %w", name, err)
		}
		files[name] = b
	}
	if missing == len(names) { // all six were absent
		return nil, os.ErrNotExist
	}
	if missing != 0 {
		return nil, fmt.Errorf("%w: incomplete authority bundle", ErrCorruptState)
	}
	return files, nil
}

func authorityFromFiles(files map[string][]byte) (*Authority, error) {
	a, err := FromSeeds(files[OperatorSeedFile], files[SystemSeedFile], files[AccountSeedFile])
	if err != nil {
		return nil, fmt.Errorf("%w: invalid authority seeds: %v", ErrCorruptState, err)
	}
	opPub, _ := a.opKP.PublicKey()
	sysPub, _ := a.sysKP.PublicKey()
	accPub, _ := a.accKP.PublicKey()
	op, err := jwt.DecodeOperatorClaims(string(files[OperatorJWTFile]))
	if err != nil || op.Subject != opPub || op.Issuer != opPub || op.SystemAccount != sysPub {
		return nil, fmt.Errorf("%w: operator JWT does not match authority keys", ErrCorruptState)
	}
	sys, err := jwt.DecodeAccountClaims(string(files[SystemJWTFile]))
	if err != nil || sys.Subject != sysPub || sys.Issuer != opPub {
		return nil, fmt.Errorf("%w: system account JWT does not match authority keys", ErrCorruptState)
	}
	acc, err := jwt.DecodeAccountClaims(string(files[AccountJWTFile]))
	if err != nil || acc.Subject != accPub || acc.Issuer != opPub {
		return nil, fmt.Errorf("%w: business account JWT does not match authority keys", ErrCorruptState)
	}
	a.operatorJWT = string(files[OperatorJWTFile])
	a.systemJWT = string(files[SystemJWTFile])
	a.accountJWT = string(files[AccountJWTFile])
	return a, nil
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

func saveStateAt(fd int, files []stateFile) error {
	if _, err := readStateFile(fd, authorityState); err == nil || !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			return fmt.Errorf("enroll: authority state already exists")
		}
		return fmt.Errorf("enroll: inspect authority state: %w", err)
	}
	for _, f := range files {
		if _, err := readStateFile(fd, f.name); err == nil || !errors.Is(err, os.ErrNotExist) {
			if err == nil {
				return fmt.Errorf("%w: pre-existing %s without a fresh bundle", ErrCorruptState, f.name)
			}
			return fmt.Errorf("enroll: inspect %s: %w", f.name, err)
		}
	}
	cleanupStaging(fd)
	for _, f := range files {
		if err := writeStateFile(fd, "."+f.name+".tmp", f.data); err != nil {
			return fmt.Errorf("enroll: stage %s: %w", f.name, err)
		}
	}
	for _, f := range files {
		if err := syscall.Renameat(fd, "."+f.name+".tmp", fd, f.name); err != nil {
			return fmt.Errorf("enroll: publish %s: %w", f.name, err)
		}
	}
	if err := syscall.Fsync(fd); err != nil {
		return fmt.Errorf("enroll: fsync authority directory: %w", err)
	}
	if err := writeStateFile(fd, "."+authorityState+".tmp", []byte("fabric-authority-v1\n")); err != nil {
		return fmt.Errorf("enroll: stage authority commit: %w", err)
	}
	if err := syscall.Renameat(fd, "."+authorityState+".tmp", fd, authorityState); err != nil {
		return fmt.Errorf("enroll: publish authority commit: %w", err)
	}
	if err := syscall.Fsync(fd); err != nil {
		return fmt.Errorf("enroll: fsync committed authority directory: %w", err)
	}
	return nil
}

func openAuthorityDir(dir string, create bool) (int, error) {
	if create {
		if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
			return -1, err
		}
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		return -1, err
	}
	if fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
		return -1, fmt.Errorf("enroll: authority directory %q is not a real directory", dir)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return -1, fmt.Errorf("enroll: authority directory %q is not private (mode %o)", dir, fi.Mode().Perm())
	}
	if !ownedByCurrentUser(fi) {
		return -1, fmt.Errorf("enroll: authority directory %q is not owned by the current user", dir)
	}
	fd, err := syscall.Open(dir, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return -1, err
	}
	// Opening by pathname follows every parent component. Revalidate the
	// descriptor after open so a parent rename cannot switch us to a different
	// private-looking directory between Lstat and Open. All later I/O is
	// descriptor-relative, so a rename after this point is harmless.
	probeFD, err := syscall.Dup(fd)
	if err != nil {
		syscall.Close(fd)
		return -1, err
	}
	probe := os.NewFile(uintptr(probeFD), dir)
	opened, statErr := probe.Stat()
	closeErr := probe.Close()
	if statErr != nil {
		syscall.Close(fd)
		return -1, statErr
	}
	if closeErr != nil {
		syscall.Close(fd)
		return -1, closeErr
	}
	if !opened.IsDir() || opened.Mode().Perm()&0o077 != 0 ||
		!ownedByCurrentUser(opened) || !os.SameFile(fi, opened) {
		syscall.Close(fd)
		return -1, fmt.Errorf("enroll: authority directory %q changed while opening or is not private", dir)
	}
	return fd, nil
}

func readStateFile(dirFD int, name string) ([]byte, error) {
	fd, err := syscall.Openat(dirFD, name, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), name)
	defer f.Close()
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		return nil, err
	}
	if st.Mode&syscall.S_IFMT != syscall.S_IFREG || st.Mode&0o077 != 0 {
		return nil, fmt.Errorf("%w: %s is not a private regular file", ErrCorruptState, name)
	}
	b, err := io.ReadAll(io.LimitReader(f, maxStateFileBytes+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxStateFileBytes {
		return nil, fmt.Errorf("%w: %s exceeds %d bytes", ErrCorruptState, name, maxStateFileBytes)
	}
	return b, nil
}

func writeStateFile(dirFD int, name string, b []byte) error {
	fd, err := syscall.Openat(dirFD, name, syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0o600)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), name)
	defer f.Close()
	if _, err := f.Write(b); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	return nil
}

func cleanupStaging(dirFD int) {
	for _, name := range append([]string{authorityState}, []string{OperatorSeedFile, SystemSeedFile, AccountSeedFile, OperatorJWTFile, SystemJWTFile, AccountJWTFile}...) {
		_ = syscall.Unlinkat(dirFD, "."+name+".tmp")
	}
	_ = syscall.Fsync(dirFD)
}

// writeSecret is for short-lived shipped user credentials. Its directory and
// target are both opened without following symlinks; overwriting a credential
// is an atomic replace only after its 0600 temporary file is durable.
func writeSecret(path string, b []byte) error {
	fd, err := openAuthorityDir(filepath.Dir(path), true)
	if err != nil {
		return err
	}
	defer syscall.Close(fd)
	name := filepath.Base(path)
	if name == "." || name == string(filepath.Separator) {
		return errors.New("enroll: invalid secret file name")
	}
	// A deterministic staging name lets concurrent renewals unlink and rename
	// each other's files. Give every writer an O_EXCL random name and clean up
	// only the name it owns.
	var tmp string
	for attempt := 0; attempt < 8; attempt++ {
		var nonce [12]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return fmt.Errorf("enroll: secret staging nonce: %w", err)
		}
		tmp = "." + name + ".new." + hex.EncodeToString(nonce[:])
		err := writeStateFile(fd, tmp, b)
		if err == nil {
			break
		}
		if !errors.Is(err, os.ErrExist) {
			return err
		}
		tmp = ""
	}
	if tmp == "" {
		return errors.New("enroll: could not allocate a unique secret staging file")
	}
	defer syscall.Unlinkat(fd, tmp)
	if err := syscall.Renameat(fd, tmp, fd, name); err != nil {
		return err
	}
	return syscall.Fsync(fd)
}
