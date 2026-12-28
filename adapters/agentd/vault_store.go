// Ledger-mode secrets vault (gap-close spec C.3): when a run's durable home
// is the task ledger rather than agentd's local SQLite, its secrets live in
// the coordinator store's run_secrets table (store/secrets.go), not in
// agentd's SQLite vault. The table half landed with Tier 2 (store/secrets.go:
// SaveSecret/LoadSecrets/RevokeSecret, first-write-wins, crypto-free); this
// file is the adapter half that encrypts and decrypts under the deployment
// wrap key and speaks facade.SecretStore to the host's capture/restore points.
//
// The crypto is agentd's own, reached through facade.VaultCrypto: AES-256-GCM
// under the deployment wrap key, fresh nonce per save, stored layout
// nonce||ciphertext. The two vault homes must decrypt each other's rows — the
// vault home is a placement choice, not a format choice — so the format has
// exactly one implementation and this package holds none of it. (It was a
// hand-kept copy until the facade exported the format; a copy that drifts is
// a run that cannot resume on the other node.)
//
// Reach: the coordinator store is reached through a second SQLite pool over
// the ledger file (the same pool shape resume tests use for reads and the
// reap). That is honest for the in-process / shared-ledger topologies this
// gate is scoped to; a worker on a remote host cannot open the coordinator's
// file, and the bus lane that would let it (a coordinator secrets RPC) does
// not exist yet — see the wave-2 report.
package agentd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/phenomenon0/agentd/facade"
	"github.com/phenomenon0/fabric/store"
)

// coordinatorVault is a facade.SecretStore over a coordinator store pool's
// run_secrets table. Plaintext never touches the pool unencrypted; rows are
// (run_id, key_name, nonce||ciphertext, wrap_key_id).
type coordinatorVault struct {
	st     *store.Store
	crypto *facade.VaultCrypto // nil = no wrap key mounted (vault disabled)
}

// openCoordinatorVault opens a second pool over the coordinator ledger file
// and binds the vault to the given wrap material. key may be empty: the vault
// home is then reachable but crypto-disabled — SaveSecret fails closed, and
// LoadSecrets of a live row fails loudly (a keyed run cannot resume without
// its key) — while SecretState/RevokeSecret, which need no key, still work.
// This mirrors agentd's own vault, where absence of the wrap key disables
// saving rather than the vault itself (runlog_sqlite.go SetWrapKey).
func openCoordinatorVault(dbPath string, wrapKey []byte) (*coordinatorVault, error) {
	if dbPath == "" {
		return nil, errors.New("ledger vault: no coordinator ledger path configured")
	}
	st, err := store.Open(dbPath)
	if err != nil {
		return nil, fmt.Errorf("ledger vault: open coordinator store: %w", err)
	}
	return &coordinatorVault{st: st, crypto: facade.NewVaultCrypto(wrapKey)}, nil
}

func (v *coordinatorVault) Close() error { return v.st.Close() }

// SaveSecret encrypts and stores under (run, key). Fails closed when the
// vault has no wrap key (the run's key must be durable to resume). The
// coordinator store's SaveSecret is first-write-wins (store/secrets.go): the
// vault never rewrites history, and a fresh start is the only writer for a
// run (resume only loads), so the differing upsert semantics of agentd's own
// SQLite vault never surface here.
func (v *coordinatorVault) SaveSecret(ctx context.Context, runID facade.RunID, keyName, plaintext string) error {
	if v.crypto == nil {
		return errors.New("ledger vault: no wrap key configured (set Config.VaultWrapKey, AGENTD_WRAP_KEY, or AGENTD_WRAP_KEY_FILE)")
	}
	ct, err := v.crypto.Seal(plaintext)
	if err != nil {
		return fmt.Errorf("ledger vault: encrypt %s: %w", keyName, err)
	}
	if err := v.st.SaveSecret(time.Now().UTC(), string(runID), keyName, ct, v.crypto.KeyID()); err != nil {
		return fmt.Errorf("ledger vault: save %s: %w", keyName, err)
	}
	return nil
}

// LoadSecrets decrypts and returns every live secret of the run. A live row
// with no wrap key mounted, or under a different wrap key, is a hard error
// (a keyed run cannot resume without its key — mount the right one).
func (v *coordinatorVault) LoadSecrets(ctx context.Context, runID facade.RunID) (map[string]string, error) {
	rows, err := v.st.LoadSecrets(string(runID))
	if err != nil {
		return nil, fmt.Errorf("ledger vault: load: %w", err)
	}
	if len(rows) > 0 && v.crypto == nil {
		return nil, fmt.Errorf("ledger vault: %d live secret row(s) but no wrap key mounted", len(rows))
	}
	out := make(map[string]string, len(rows))
	for _, r := range rows {
		if r.WrapKeyID != v.crypto.KeyID() {
			return nil, fmt.Errorf("ledger vault: %s encrypted under wrap key %s, current is %s (mount the right key or rotate)",
				r.KeyName, r.WrapKeyID, v.crypto.KeyID())
		}
		pt, err := v.crypto.Open(r.Ciphertext)
		if err != nil {
			return nil, fmt.Errorf("ledger vault: decrypt %s: %w", r.KeyName, err)
		}
		out[r.KeyName] = pt
	}
	return out, nil
}

// RevokeSecret idempotently marks the (run, key) row revoked.
func (v *coordinatorVault) RevokeSecret(ctx context.Context, runID facade.RunID, keyName string) error {
	return v.st.RevokeSecret(time.Now().UTC(), string(runID), keyName)
}

// SecretState classifies the stored row: live, revoked, or absent (agentd's
// SecretState vocabulary, same semantics as its SQLite vault).
func (v *coordinatorVault) SecretState(ctx context.Context, runID facade.RunID, keyName string) (facade.SecretState, error) {
	live := false
	rows, err := v.st.LoadSecrets(string(runID))
	if err != nil {
		return facade.SecretAbsent, fmt.Errorf("ledger vault: state: %w", err)
	}
	for _, r := range rows {
		if r.KeyName == keyName {
			live = true
		}
	}
	revoked, err := v.st.SecretRevoked(string(runID), keyName)
	if err != nil {
		return facade.SecretAbsent, fmt.Errorf("ledger vault: state: %w", err)
	}
	switch {
	case live:
		return facade.SecretLive, nil
	case revoked:
		return facade.SecretRevoked, nil
	default:
		return facade.SecretAbsent, nil
	}
}

// vaultWrapKeyFromEnv is the deployment channel for the wrap key material —
// the same env vars agentd standalone reads (cmd/agentd/main.go): inline
// AGENTD_WRAP_KEY, else AGENTD_WRAP_KEY_FILE (a mounted file, read + trimmed).
// Returns nil when neither is set (vault disabled). fabricd holding the key
// in a boot artifact is the editor's C.2.3 hook (documented in the report);
// the env channel is what a worker hosting the adapter can already reach.
func vaultWrapKeyFromEnv() []byte {
	if k := os.Getenv("AGENTD_WRAP_KEY"); k != "" {
		return []byte(k)
	}
	if p := os.Getenv("AGENTD_WRAP_KEY_FILE"); p != "" {
		if b, err := os.ReadFile(p); err == nil {
			return []byte(strings.TrimSpace(string(b)))
		}
	}
	return nil
}
