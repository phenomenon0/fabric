package enroll

import (
	"errors"
	"path/filepath"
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
	if node == "" {
		return "", errors.New("enroll: node name is required")
	}
	a, authDir, err := Host(db)
	if err != nil {
		return "", err
	}
	worker := node + ".*"
	c, err := a.MintUser(worker, WorkerPermissions(cell, node, worker))
	if err != nil {
		return "", err
	}
	b, err := c.File()
	if err != nil {
		return "", err
	}
	path = filepath.Join(authDir, node+".creds")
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
	a, err = LoadState(authDir)
	switch {
	case errors.Is(err, errNoOperator), errors.Is(err, errNoAccount):
		a, err = NewAuthority()
		if err != nil {
			return nil, "", err
		}
		if err := a.SaveState(authDir); err != nil {
			return nil, "", err
		}
	case err != nil:
		return nil, "", err
	}
	return a, authDir, nil
}

// Coordinator is fabricd's boot self-mint (§A.5's missing half): the host's
// authority, plus a signed user for the coordinator itself written to
// auth/coordinator.creds. Re-minted on every boot rather than reused — the
// creds are derived from the account seed, which is the durable secret, and a
// coordinator that cannot re-sign its own user has an authority problem the
// stale file would only hide.
func Coordinator(cell, db string) (a *Authority, credsPath string, err error) {
	a, authDir, err := Host(db)
	if err != nil {
		return nil, "", err
	}
	c, err := a.MintUser("coordinator", CoordinatorPermissions(cell))
	if err != nil {
		return nil, "", err
	}
	b, err := c.File()
	if err != nil {
		return nil, "", err
	}
	credsPath = filepath.Join(authDir, "coordinator.creds")
	if err := writeSecret(credsPath, b); err != nil {
		return nil, "", err
	}
	return a, credsPath, nil
}
