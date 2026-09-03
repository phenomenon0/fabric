package store

import (
	"database/sql"
	"errors"
	"time"
)

// Secret is one row of §C.2.1's run_secrets table — the ledger half of the
// secrets vault (§C.3), the same table shape as agentd's own SQLite vault.
// Fabric never encrypts: Ciphertext is an opaque nonce||ct blob the agentd
// adapter produced under the wrapping key WrapKeyID, and this package only
// stores, loads and revokes it.
type Secret struct {
	RunID      string
	KeyName    string
	Ciphertext []byte
	WrapKeyID  string
	CreatedAt  time.Time
}

// SaveSecret stores one ciphertext under (runID, keyName). First write wins:
// the vault never rewrites history (§C.2.6), so re-saving a key that already
// exists — a retried fresh start, a re-key — is a no-op and, in particular,
// can never resurrect a revoked row by overwriting it. Encryption happened
// before this call; fabric stays crypto-free. `now` is a parameter like every
// other write in this package, so tests are deterministic.
func (s *Store) SaveSecret(now time.Time, runID, keyName string, ciphertext []byte, wrapKeyID string) error {
	_, err := s.w.Exec(`INSERT INTO run_secrets (run_id, key_name, ciphertext, wrap_key_id, created_at)
		VALUES (?,?,?,?,?)
		ON CONFLICT(run_id, key_name) DO NOTHING`, runID, keyName, ciphertext, wrapKeyID, ms(now))
	return err
}

// LoadSecrets returns every LIVE secret of a run (revoked_at IS NULL), ordered
// by key_name for a deterministic caller. A revoked key is refused by absence:
// the caller — agentd's resume path injecting llm.api_key back into the loop —
// builds the client without it and the run fails auth with a clear error
// rather than retrying (§C.4.4).
func (s *Store) LoadSecrets(runID string) ([]Secret, error) {
	rows, err := s.r.Query(`SELECT run_id, key_name, ciphertext, wrap_key_id, created_at
		FROM run_secrets WHERE run_id=? AND revoked_at IS NULL ORDER BY key_name`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Secret
	for rows.Next() {
		var sec Secret
		var created int64
		if err := rows.Scan(&sec.RunID, &sec.KeyName, &sec.Ciphertext, &sec.WrapKeyID, &created); err != nil {
			return nil, err
		}
		sec.CreatedAt = time.UnixMilli(created)
		out = append(out, sec)
	}
	return out, rows.Err()
}

// RevokeSecret idempotently revokes one (runID, keyName): revoked_at is set on
// first call and left alone after, and a key that was never saved is a no-op.
// A run that already started keeps the key it started with; a new attempt
// refuses it through LoadSecrets' absence (§C.2.6).
func (s *Store) RevokeSecret(now time.Time, runID, keyName string) error {
	_, err := s.w.Exec(`UPDATE run_secrets SET revoked_at=? WHERE run_id=? AND key_name=? AND revoked_at IS NULL`,
		ms(now), runID, keyName)
	return err
}

// SecretRevoked reports whether a revoked row exists for (runID, keyName). It
// is the state probe the vault reader needs to distinguish "revoked" from
// "absent" — LoadSecrets omits revoked rows by design (§C.2.6's refusal by
// absence), and the store keeps raw queries private, so the reader gets the
// one question it needs answered as a method. Same distinction agentd's
// SQLite vault draws with a direct revoked_at SELECT.
func (s *Store) SecretRevoked(runID, keyName string) (bool, error) {
	var revoked sql.NullInt64
	err := s.r.QueryRow(`SELECT revoked_at FROM run_secrets WHERE run_id=? AND key_name=?`,
		runID, keyName).Scan(&revoked)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return revoked.Valid, nil
}
