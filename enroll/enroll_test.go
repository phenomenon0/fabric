package enroll

import (
	"bytes"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	jwt "github.com/nats-io/jwt/v2"
	nkeys "github.com/nats-io/nkeys"

	"github.com/phenomenon0/fabric/bus"
)

// TestMintWorkerClaimsDeterministic is §A.7's mint unit test: the claims of a
// minted worker are a pure function of (cell, node, worker) — subject = the
// user nkey, issuer = the account, name = the worker id, and the permission
// allow lists exactly the helper-derived table. Two mints of the same worker
// carry the same perms; only the user nkey differs.
func TestMintWorkerClaimsDeterministic(t *testing.T) {
	a, err := NewAuthority()
	if err != nil {
		t.Fatal(err)
	}
	accPub, err := a.AccountPublicKey()
	if err != nil {
		t.Fatal(err)
	}
	cell, node, worker := "home", "omen", "omen/boot"

	decode := func(c *Creds) *jwt.UserClaims {
		t.Helper()
		uc, err := jwt.DecodeUserClaims(c.UserJWT)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		kp, err := nkeys.FromSeed(c.Seed)
		if err != nil {
			t.Fatalf("seed: %v", err)
		}
		pub, _ := kp.PublicKey()
		if uc.Subject != pub {
			t.Fatalf("claim subject = %s, want the minted user nkey %s", uc.Subject, pub)
		}
		if uc.Issuer != accPub {
			t.Fatalf("claim issuer = %s, want the account %s", uc.Issuer, accPub)
		}
		return uc
	}

	c1, err := a.MintUser(worker, WorkerPermissions(cell, node, worker))
	if err != nil {
		t.Fatal(err)
	}
	c2, err := a.MintUser(worker, WorkerPermissions(cell, node, worker))
	if err != nil {
		t.Fatal(err)
	}
	u1, u2 := decode(c1), decode(c2)
	if u1.Name != worker {
		t.Fatalf("claim name = %q, want the worker id %q", u1.Name, worker)
	}
	if got, want := u1.Permissions.Pub.Allow, u2.Permissions.Pub.Allow; !eq(got, want) {
		t.Fatalf("two mints of one worker disagree on pub perms:\n%v\n%v", got, want)
	}
	if got, want := u1.Permissions.Sub.Allow, u2.Permissions.Sub.Allow; !eq(got, want) {
		t.Fatalf("two mints of one worker disagree on sub perms:\n%v\n%v", got, want)
	}

	// The allow lists are the helper-derived table (spec A.2.3): assign and
	// cancel by worker, the per-worker task-op wildcard, both command lanes,
	// and replies.
	wantSub := []string{
		bus.SubjAssign(cell, worker),
		bus.SubjCancel(cell, worker),
		bus.SubjTaskOp(cell, "*", worker),
		bus.SubjCmd(cell, ">"),
		bus.SubjCmdAt(cell, node, ">"),
		"_INBOX.>",
	}
	if !eq(u1.Permissions.Sub.Allow, wantSub) {
		t.Fatalf("sub perms = %v, want the helper-derived %v", u1.Permissions.Sub.Allow, wantSub)
	}
	// Publish: the seven per-worker op lanes (spec A.3.2), replies, JetStream
	// plumbing, and its own advert key.
	wantPub := []string{
		"_INBOX.>",
		"$JS.API.>",
		"$JS.ACK.>",
		"$KV.FABRIC_WORKERS." + bus.KeyWorker(cell, worker),
		"$O.FABRIC_OBJECTS.>",
	}
	for _, op := range []string{"start", "renew", "progress", "complete", "runappend", "runread", "block"} {
		wantPub = append(wantPub, bus.SubjTaskOp(cell, op, worker))
	}
	if !eq(u1.Permissions.Pub.Allow, wantPub) {
		t.Fatalf("pub perms = %v, want the helper-derived %v", u1.Permissions.Pub.Allow, wantPub)
	}
	// And the deny side is part of the claim, not decoration: "$JS.API.>" in
	// the allow list above is account-wide JetStream admin on its own, and
	// what makes it least-privilege is that these verbs are subtracted. A mint
	// that dropped them would produce a credential that still passes every
	// allow-list assertion in this test.
	if !eq(u1.Permissions.Pub.Deny, u2.Permissions.Pub.Deny) {
		t.Fatalf("two mints of one worker disagree on deny perms:\n%v\n%v",
			u1.Permissions.Pub.Deny, u2.Permissions.Pub.Deny)
	}
	for _, want := range []string{
		"$JS.API.STREAM.DELETE.>", "$JS.API.STREAM.PURGE.>",
		"$JS.API.STREAM.CREATE.>", "$JS.API.STREAM.UPDATE.>",
	} {
		if !contains(u1.Permissions.Pub.Deny, want) {
			t.Fatalf("worker deny perms %v lack %s: an enrolled worker can destroy the bucket "+
				"holding the coordinator epoch", u1.Permissions.Pub.Deny, want)
		}
	}
}

// TestPermissiveVariantWidensTheOps is the gate's negative-control mint: the
// AnyLane variant is identical to WorkerPermissions except that each of the
// seven op publish lanes names every worker ("fabric.<cell>.task.<op>.>")
// instead of this worker — the pre-§9.4 shape that lets a forged Complete
// reach the coordinator.
func TestPermissiveVariantWidensTheOps(t *testing.T) {
	cell, node, worker := "home", "omen", "omen/boot"
	strict := WorkerPermissions(cell, node, worker)
	loose := WorkerPermissionsAnyLane(cell, node, worker)
	if !eq(strict.Subscribe, loose.Subscribe) {
		t.Fatalf("AnyLane changed the subscribe side:\n%v\n%v", strict.Subscribe, loose.Subscribe)
	}
	for _, op := range []string{"start", "renew", "progress", "complete", "runappend", "runread", "block"} {
		if !contains(strict.Publish, bus.SubjTaskOp(cell, op, worker)) {
			t.Fatalf("strict perms lack the per-worker lane %s", bus.SubjTaskOp(cell, op, worker))
		}
		if contains(strict.Publish, bus.SubjTaskOp(cell, op, ">")) {
			t.Fatalf("strict perms must not name every worker's %s lane", op)
		}
		if !contains(loose.Publish, bus.SubjTaskOp(cell, op, ">")) {
			t.Fatalf("AnyLane perms lack the every-worker lane %s", bus.SubjTaskOp(cell, op, ">"))
		}
	}
}

// TestCoordinatorClaims covers the coordinator's own user: it must be able to
// subscribe the whole task lane (its per-op wildcard subscriptions) and
// publish the assign/cancel lanes.
func TestCoordinatorClaims(t *testing.T) {
	a, err := NewAuthority()
	if err != nil {
		t.Fatal(err)
	}
	c, err := a.MintUser("fabricd", CoordinatorPermissions("home"))
	if err != nil {
		t.Fatal(err)
	}
	uc, err := jwt.DecodeUserClaims(c.UserJWT)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"fabric.home.>", "_INBOX.>"} {
		if !contains(uc.Permissions.Sub.Allow, want) {
			t.Fatalf("coordinator sub perms %v lack %s", uc.Permissions.Sub.Allow, want)
		}
	}
	for _, want := range []string{
		"fabric.home.>", "$JS.API.>", "$JS.ACK.>",
		"$KV.FABRIC_WORKERS." + bus.KeyWorkers("home") + ">",
		"$KV.FABRIC_CELLS." + bus.KeyCells("home") + ">",
		"$O.FABRIC_OBJECTS.>",
	} {
		if !contains(uc.Permissions.Pub.Allow, want) {
			t.Fatalf("coordinator pub perms %v lack %s", uc.Permissions.Pub.Allow, want)
		}
	}
}

// TestACoordinatorCannotWriteAnotherCellsLease is the §13.2 escalation gate:
// CoordinatorPermissions("lab") must not hold a publish permission that
// matches "home"'s coordinator-lease key in FABRIC_CELLS, because that key is
// Invariant XV's fence — a coordinator that could overwrite it could hand a
// partitioned "home" worker a stale epoch and never know it raised a foreign
// cell's counter to get there. "$KV.>" (pre-fix) matches every bucket in the
// account, "lab"'s own key included, so the assertion has to be honest NATS
// wildcard matching (matchesAny/matchTokens, not strings.HasPrefix) or a
// pattern that merely looks narrower than "$KV.>" would still pass it.
func TestACoordinatorCannotWriteAnotherCellsLease(t *testing.T) {
	p := CoordinatorPermissions("lab")
	leak := "$KV.FABRIC_CELLS." + bus.KeyCoord("home")
	if matchesAny(p.Publish, leak) {
		t.Fatalf("lab's coordinator publish perms %v match %q, another cell's coordinator lease",
			p.Publish, leak)
	}
	// The honest other direction: a fix that also refused "lab"'s own lease
	// key would pass the assertion above by being too narrow instead of
	// correctly scoped, and a coordinator that cannot renew its own lease
	// fails Invariant XV a different way.
	own := "$KV.FABRIC_CELLS." + bus.KeyCoord("lab")
	if !matchesAny(p.Publish, own) {
		t.Fatalf("lab's coordinator publish perms %v do not match its own lease key %q", p.Publish, own)
	}
}

// TestCredsFileRoundTrips is §A.7's creds-file check: FormatUserConfig's
// fenced layout, and a seed that parses back to the user nkey that signed
// the JWT.
func TestCredsFileRoundTrips(t *testing.T) {
	a, err := NewAuthority()
	if err != nil {
		t.Fatal(err)
	}
	c, err := a.MintUser("omen/boot", WorkerPermissions("home", "omen", "omen/boot"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := c.File()
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	for _, marker := range []string{
		"-----BEGIN NATS USER JWT-----", "------END NATS USER JWT------",
		"-----BEGIN USER NKEY SEED-----", "------END USER NKEY SEED------",
	} {
		if !strings.Contains(s, marker) {
			t.Fatalf("creds file lacks %s", marker)
		}
	}
	// The seed in the file is the seed that was minted.
	kp, err := nkeys.ParseDecoratedUserNKey(b)
	if err != nil {
		t.Fatalf("parse decorated seed: %v", err)
	}
	seed2, _ := kp.Seed()
	if !bytes.Equal(seed2, c.Seed) {
		t.Fatalf("file seed differs from the minted seed")
	}
}

// TestStateRoundTrips: SaveState/LoadState rebuild an authority that signs a
// user the original authority's account also vouches for — same account key.
func TestStateRoundTrips(t *testing.T) {
	a, err := NewAuthority()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := a.SaveState(filepath.Join(dir, "auth")); err != nil {
		t.Fatal(err)
	}
	got, err := LoadState(filepath.Join(dir, "auth"))
	if err != nil {
		t.Fatal(err)
	}
	aPub, _ := a.AccountPublicKey()
	gPub, _ := got.AccountPublicKey()
	if aPub != gPub {
		t.Fatalf("reloaded account %s != original %s", gPub, aPub)
	}
	// And the on-disk secrets are 0600.
	info, err := os.Stat(filepath.Join(dir, "auth", OperatorSeedFile))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("operator.seed mode = %o, want 0600", info.Mode().Perm())
	}
}

func contains(ss []string, want string) bool {
	for _, s := range ss {
		if s == want {
			return true
		}
	}
	return false
}

// eq compares two allow lists as sets (order inside the JWT is
// encoding/json's; the builder order is what the decode preserves, but the
// assertion should not depend on it).
func eq(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	aa := append([]string(nil), a...)
	bb := append([]string(nil), b...)
	sort.Strings(aa)
	sort.Strings(bb)
	for i := range aa {
		if aa[i] != bb[i] {
			return false
		}
	}
	return true
}

// TestCLIMintsOneNodesEveryBoot pins the shape `fabric enroll` mints, which is
// the one thing about §9.4 a unit test can check and a live fleet cannot tell
// you until it is too late.
//
// The node token must be literal and the boot token must be a single-token
// wildcard. Both halves are load-bearing and they fail in opposite directions.
// A literal boot (what this used to mint, from a `-boot` flag defaulting to
// "boot") matches no worker that ever runs: §5.2's id is "<node>.<boot_id>"
// and the boot half is a ULID minted at process start, so the enrolled node
// came up unable to subscribe to its own assignments — auth on, fleet dark.
// A wildcard that swallowed the node instead, or a `>` in place of the `*`,
// would mint a credential for lanes belonging to machines this operator never
// enrolled, which is the least-privilege table §A.2.3 exists to be.
func TestCLIMintsOneNodesEveryBoot(t *testing.T) {
	db := filepath.Join(t.TempDir(), "fabric.db")
	path, err := CLI("pi", "home", db)
	if err != nil {
		t.Fatal(err)
	}
	// The shipped file, not a re-mint of the builder: what an operator hands a
	// node is the only artifact that has to be right, and reading it back is
	// what makes this fail if CLI stops asking for the wildcard.
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	tok, err := jwt.ParseDecoratedJWT(b)
	if err != nil {
		t.Fatal(err)
	}
	uc, err := jwt.DecodeUserClaims(tok)
	if err != nil {
		t.Fatal(err)
	}
	granted := func(subject string) bool {
		return matchesAny(uc.Permissions.Sub.Allow, subject) || matchesAny(uc.Permissions.Pub.Allow, subject)
	}

	// The concrete subjects a worker on pi actually uses, boot id and all. The
	// question is not what strings the mint produced — it is whether a live
	// worker's own lanes are covered, which is the thing the `-boot` flag got
	// wrong and no allow-list comparison could see.
	const boot = "01K9ZQ2M3N4P5Q6R7S8T9V0W1X"
	for _, want := range []string{
		"fabric.home.task.assign.pi." + boot,
		"fabric.home.task.complete.pi." + boot,
		"$KV.FABRIC_WORKERS.fabric.home.worker.pi." + boot,
	} {
		if !granted(want) {
			t.Errorf("enrolled node pi got no permission for %q; a worker on pi cannot use its own lane", want)
		}
	}
	// The `*` is one token, so a node whose name has a dot of its own is a
	// different machine and not a longer boot id. os.Hostname on this fleet's
	// Mac answers "Depths-Mac-Studio.local", so this is a name that exists.
	for _, leak := range []string{
		"fabric.home.task.assign.pi.local." + boot,
		"fabric.home.task.complete.other." + boot,
	} {
		if granted(leak) {
			t.Errorf("pi's enrollment reaches %q: a machine the operator never enrolled", leak)
		}
	}
}

// matchesAny asks the question a NATS server asks — does any granted pattern
// match this concrete subject — instead of the question string equality asks,
// which is whether the mint emitted a particular spelling.
//
// The difference is the whole assertion. Every pattern in a worker's allow list
// holds a wildcard, and no concrete subject a worker uses is ever equal to one,
// so an `==` against a live subject is a comparison that cannot come out true.
// The least-privilege half of the test above was exactly that for one release:
// it looked like it forbade two subjects and in fact forbade nothing, because a
// leak that matters — minting `<node>.>` instead of `<node>.*` — grants
// `fabric.home.task.assign.pi.>`, a string that equals neither of them.
//
// `*` is one token; `>` is one or more remaining tokens and only legal last.
func matchesAny(patterns []string, subject string) bool {
	toks := strings.Split(subject, ".")
	for _, p := range patterns {
		if matchTokens(strings.Split(p, "."), toks) {
			return true
		}
	}
	return false
}

func matchTokens(pat, toks []string) bool {
	for i, pt := range pat {
		if pt == ">" {
			return i < len(toks)
		}
		if i >= len(toks) {
			return false
		}
		if pt != "*" && pt != toks[i] {
			return false
		}
	}
	return len(pat) == len(toks)
}
