# Phase 0/1 revision and preservation record

The machine-readable [initial inventory](evidence/phase01/inventory.before.json)
records full HEADs, branches, worktrees, dirty paths and SHA-256 content hashes.
It captures state before any staging/committing in this execution, after the
inventory script and local task checklist were added. It contains no file
contents, remote credential URLs, fleet tokens or private keys.

## Source selection

| Tree | Initial revision | Treatment |
|---|---|---|
| fabric/main | a0a046a | Integration/release candidate under review; current working changes included in local checks |
| agentd/tape | e251645 | Existing API commit plus three suspension files reviewed for a local release candidate |
| fabric-fleet/realnode-fleet | d785609 | Tracked files clean; preserve untracked research/fleet-model-catalog.md; no implicit merge or deployment |
| ipad-lab/master | 1b2ced64cbe270053a9d9405cc9a7f1c511689a2 | Preserve dirty gateway/test work and unrelated power log/backups |

Other Fabric lab worktrees at 87bb1e8 are recorded by git worktree inventory;
they are not selected as this release source and were not modified.

The fleet worktree contains branch-only scheduler metrics, OpenAI provider
attributes/authentication and coordinator command-identity changes, touching
14 paths relative to a0a046a. This is not silently equivalent to main. Selecting
or merging those changes needs a separate reviewed integration packet; Phase 0
does not assert that main contains every fleet-branch improvement.

## Attribution before staging

- Fabric adapters/agentd, worker and scheduler dependency changes: prior
  authorized delegation wave and local integration; preserve and reproduce tests.
- Fabric resourcebroker and adapters/llamaswap: prior authorized broker wave;
  preserve and reproduce tests.
- Fabric transitionlog, bus/nats, store journal/dependencies/export, fabricd
  lifecycle/tape and control status: prior authorized durability/integration wave.
- Fabric adapters/halgw and gateway contract: prior authorized gateway wave.
- Fabric grand-plan/NF-001 documents: prior planning plus operator amendments;
  retain existing amendments when adding v1.2.
- agentd facade/facade.go, internal/core/agent_loop.go, internal/core/recovery.go:
  prior authorized suspension implementation, reviewed again before commit.
- iPad Lab host/halgw/halgw.py and test_halgw.py: mixed pre-existing user edits
  and prior authorized gateway work. Do not stage these wholesale or claim
  exclusive authorship. This wave runs local tests but does not edit them.
- iPad Lab host/powerserver/power.out and device/backups/: pre-existing unrelated
  user/runtime data, excluded from edits and commits.
- fabric-fleet research/fleet-model-catalog.md: pre-existing untracked research,
  preserved byte-for-byte and not staged.
- scripts/phase01_inventory.py and Phase 0/1 evidence/contracts/digest fixtures:
  new work in this execution; the initial inventory may include files generated
  by concurrent reviewers. No runtime capability is enabled by those documents.

The tasks directory is ignored by Git. Its checklist/state aid local resumption;
the tracked docs/evidence and tested commits, not ignored checkmarks, form the
handoff record. Do not force-add unrelated ignored runtime state.

Final preservation verification compares initial hashes against unchanged
iPad Lab and fleet paths. Any expected agentd commit or Fabric doc/pin/test
change is reported separately, not mistaken for destruction of initial work.

Verification against inventory.after-code.json passed: all 14 individual iPad
Lab dirty/untracked files and the one fleet research file retained their
initial hashes/statuses, and both repository HEADs remained unchanged.
Fabric source integration is now locally checkpointed at
411749842a648d4b7e2af062eb23552ebfcf12f6 after baseline/race validation;
agentd's reviewed candidate is 6bf6dc071f7a1b75873c34af1e0b14f11caaf39f.
The exact candidate pin is isolated from Fabric main pending publication.
