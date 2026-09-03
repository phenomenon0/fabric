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
	authDir := filepath.Join(filepath.Dir(db), "auth")
	a, err := LoadState(authDir)
	switch {
	case errors.Is(err, errNoOperator), errors.Is(err, errNoAccount):
		// First boot on this host: mint the authority and persist it so the
		// embedded server and later enrolls share one account (§A.2.1).
		a, err = NewAuthority()
		if err != nil {
			return "", err
		}
		if err := a.SaveState(authDir); err != nil {
			return "", err
		}
	case err != nil:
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
