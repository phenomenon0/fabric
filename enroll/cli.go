package enroll

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	jwt "github.com/nats-io/jwt/v2"
	nkeys "github.com/nats-io/nkeys"

	"github.com/phenomenon0/fabric/bus"
)

// CLI is `fabric enroll <node>`'s body (§A.2.2): it mints — or, on a host
// that has enrolled before, reuses — the operator/account authority stored
// under <db-dir>/auth, then signs a user for the node's worker and writes
// auth/<node>.creds. It takes no bus: enroll is the operator on the
// coordinator host, and the file is shipped to the node over ssh/Tailscale,
// exactly §9.4's v0 trust rule.
//
// The minted worker id is "<node>.*", not one worker id: §5.2's id is
// "<node>.<boot_id>" and the boot half is a ULID the worker process mints at
// startup, so the id a worker will announce does not exist yet when an
// operator enrolls its node — and it changes on every restart. The wildcard is
// what makes the enrollment durable, and it is exactly as tight as the trust
// boundary §9.4 actually has: the unit an operator enrolls is a machine, the
// .creds file is shipped to that machine, and whatever holds it is that
// machine. It still names one node's lanes and no other's — a `*` matches one
// subject token, so node "pi" cannot reach "pi.local"'s lanes, let alone
// another node's.
func CLI(node, cell, db string) (path string, err error) {
	return CLIWithCapabilities(node, cell, db, nil)
}

// CLIWithCapabilities is CLI's explicit command-capability form. A capability
// declaration is an enrollment-time authorization decision, not a worker
// advertisement: workers may only subscribe to the generic and pinned command
// subjects named here. Omitting it deliberately mints a task-only credential.
func CLIWithCapabilities(node, cell, db string, capabilities []string) (path string, err error) {
	if err := validateNode(node); err != nil {
		return "", err
	}
	if err := bus.CheckToken("cell", cell); err != nil {
		return "", err
	}
	for _, capability := range capabilities {
		if err := bus.CheckToken("capability", capability); err != nil {
			return "", err
		}
	}
	a, authDir, err := Host(db)
	if err != nil {
		return "", err
	}
	worker := node + ".*"
	path = filepath.Join(authDir, node+".creds")
	c, err := mintOrRenewUser(a, path, worker, WorkerPermissions(cell, node, worker, capabilities...))
	if err != nil {
		return "", err
	}
	b, err := c.File()
	if err != nil {
		return "", err
	}
	if err := writeSecret(path, b); err != nil {
		return "", err
	}
	return path, nil
}

// Host loads the host's authority from <db-dir>/auth, minting and persisting
// one on first use (§A.2.1). It is the one place an authority comes from on a
// coordinator host, so `fabric enroll` and fabricd's boot self-mint cannot end
// up with two accounts the other's server does not trust.
func Host(db string) (a *Authority, authDir string, err error) {
	authDir = filepath.Join(filepath.Dir(db), "auth")
	dirFD, err := openAuthorityDir(authDir, true)
	if err != nil {
		return nil, "", err
	}
	defer syscall.Close(dirFD)
	lockFD, err := syscall.Openat(dirFD, "authority.lock", syscall.O_RDWR|syscall.O_CREAT|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0o600)
	if err != nil {
		return nil, "", err
	}
	defer syscall.Close(lockFD)
	if err := syscall.Flock(lockFD, syscall.LOCK_EX); err != nil {
		return nil, "", err
	}
	defer syscall.Flock(lockFD, syscall.LOCK_UN)
	a, err = hostAuthorityAt(dirFD)
	if err != nil {
		return nil, "", err
	}
	return a, authDir, nil
}

// hostAuthorityAt does the load-or-first-create transaction through dirFD.
// The caller holds authority.lock opened with Openat(dirFD,...), therefore the
// lock, inspection, and eventual staged write always refer to one directory
// object even if an attacker replaces the auth pathname concurrently.
func hostAuthorityAt(dirFD int) (*Authority, error) {
	a, err := loadStateAt(dirFD)
	switch {
	case errors.Is(err, os.ErrNotExist):
		a, err = NewAuthority()
		if err != nil {
			return nil, err
		}
		files, err := a.stateFiles()
		if err != nil {
			return nil, err
		}
		if err := saveStateAt(dirFD, files); err != nil {
			return nil, err
		}
	case err != nil:
		return nil, err
	}
	return a, nil
}

// Coordinator is fabricd's boot self-mint (§A.5's missing half): the host's
// authority, plus a signed user for the coordinator itself written to
// auth/coordinator.creds. Re-minted on every boot rather than reused — the
// creds are derived from the account seed, which is the durable secret, and a
// coordinator that cannot re-sign its own user has an authority problem the
// stale file would only hide.
func Coordinator(cell, db string) (a *Authority, credsPath string, err error) {
	if err := bus.CheckToken("cell", cell); err != nil {
		return nil, "", err
	}
	a, authDir, err := Host(db)
	if err != nil {
		return nil, "", err
	}
	credsPath = filepath.Join(authDir, "coordinator.creds")
	c, err := mintOrRenewUser(a, credsPath, "coordinator", CoordinatorPermissions(cell))
	if err != nil {
		return nil, "", err
	}
	b, err := c.File()
	if err != nil {
		return nil, "", err
	}
	if err := writeSecret(credsPath, b); err != nil {
		return nil, "", err
	}
	return a, credsPath, nil
}

// mintOrRenewUser keeps the user nkey in an existing credential file, while
// replacing its signed, expiring JWT. NATS clients derive their response inbox
// prefix from that nkey before connection; preserving it makes an atomically
// replaced credential safe to use at the next reconnect. A malformed or
// substituted credential is an error rather than a reason to silently mint a
// different principal.
func mintOrRenewUser(a *Authority, path, name string, p Permissions) (*Creds, error) {
	kp, err := credentialKey(path, name)
	if errors.Is(err, os.ErrNotExist) {
		return a.MintUser(name, p)
	}
	if err != nil {
		return nil, err
	}
	return a.mintUser(name, p, kp)
}

func credentialKey(path, wantName string) (nkeys.KeyPair, error) {
	fd, err := openAuthorityDir(filepath.Dir(path), false)
	if err != nil {
		return nil, err
	}
	defer syscall.Close(fd)
	name := filepath.Base(path)
	if name == "." || name == string(filepath.Separator) {
		return nil, errors.New("enroll: invalid credential file name")
	}
	b, err := readStateFile(fd, name)
	if err != nil {
		return nil, err
	}
	tok, err := jwt.ParseDecoratedJWT(b)
	if err != nil {
		return nil, fmt.Errorf("enroll: parse existing credential %s: %w", name, err)
	}
	uc, err := jwt.DecodeUserClaims(tok)
	if err != nil {
		return nil, fmt.Errorf("enroll: decode existing credential %s: %w", name, err)
	}
	if uc.Name != wantName {
		return nil, fmt.Errorf("enroll: existing credential %s belongs to %q, not %q", name, uc.Name, wantName)
	}
	kp, err := jwt.ParseDecoratedUserNKey(b)
	if err != nil {
		return nil, fmt.Errorf("enroll: parse existing credential seed %s: %w", name, err)
	}
	pub, err := kp.PublicKey()
	if err != nil {
		return nil, fmt.Errorf("enroll: existing credential public key %s: %w", name, err)
	}
	if pub != uc.Subject {
		return nil, fmt.Errorf("enroll: existing credential %s has a mismatched user seed", name)
	}
	return kp, nil
}

func validateNode(node string) error {
	if err := bus.CheckToken("node", node); err != nil {
		return err
	}
	if strings.ContainsAny(node, "/\\") || filepath.Base(node) != node {
		return errors.New("enroll: node name is unsafe for a credential filename")
	}
	return nil
}
