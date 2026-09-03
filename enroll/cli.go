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
// The worker id is <node>/<boot>, matching cmd/fabric-worker's default
// derivation ("the worker id is <node>/<boot>"), so the minted permissions
// name the id the worker will actually announce.
func CLI(node, cell, boot, db string) (path string, err error) {
	if node == "" {
		return "", errors.New("enroll: node name is required")
	}
	if boot == "" {
		boot = "boot"
	}
	a, authDir, err := Host(db)
	if err != nil {
		return "", err
	}
	worker := node + "/" + boot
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
