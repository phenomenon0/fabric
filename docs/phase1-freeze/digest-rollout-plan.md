# Digest compatibility rollout plan (approved D2 / F09 subset)

Approved 2026-09-05: `fabric-json-v1` canonical profile is the digest profile
for all NEW digests (actions, artifacts, manifests). Old digests are never
reinterpreted. This document is the rollout/migration sequence; the migration
itself is implementation work for the Phase 5 gateway wave and is NOT executed
by this approval.

## Rules

1. Every digest-carrying document declares its profile (`fabric-json-v1` or a
   legacy marker). Unknown or unsupported profile ⇒ reject (CT01/CT28).
2. Digests computed under different profiles are never compared for equality;
   there is no cross-profile canonicalization.
3. `fabric-json-v1` canonicalization is defined by contractdraft (Go/Python
   shared vectors, CT09 — passing evidence). Errata E4 binds
   CanonicalValue/CanonicalObject to this grammar.
4. Existing journal/ledger entries keep their recorded digests and profiles;
   replay never re-digests old entries under the new profile.

## Sequence

1. ✅ Adoption in drafts and fixture vectors (contractdraft, CT09; fixture pack
   `actions.json`, `receipts.json`).
2. Gateway dual-read: accept new-profile digests; legacy entries pass through
   with their profile marker. (Phase 5 wave — needs the gateway packet.)
3. Cutover after a compatibility run on recorded traffic; old-profile
   verification disabled for new writes only.
4. Mixed-ledger cross-version rejection fixtures added (F09 residual, Phase 5
   wave) and legacy-profile support removal scheduled separately.

## Open residuals (tracked, not blocking this approval)

- Mixed-ledger rejection fixtures (step 4).
- halgw legacy profile inventory and its negotiated profile field
  (gateway/Fabric owners, Phase 5).
