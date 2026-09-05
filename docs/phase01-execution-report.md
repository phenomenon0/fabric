# Phase 0/1 execution report — grand-plan v1.2

Date: 2026-09-04 America/Chicago (some evidence timestamps are September 5 UTC).

> **Postscript (2026-09-05):** The Phase 0 status paragraphs below were
> superseded after this report was written. Agentd `6bf6dc0` was published to
> origin/main, Fabric main pinned it (HEAD `37e95f3`), and the standalone exit
> gate was re-verified with the canonical published module hash on commit
> `ae256b9` — standalone full suite and clean module build pass (GOWORK=off,
> no replaces). See `docs/evidence/phase01-final/phase0-exit-verification.md`.
> Phase 0 is passed for the local release scope; Phase 1 contract freeze
> remains OPEN.

**Phase 0: locally prepared and tested; NOT fully passed.** The reviewed agentd
revision is not remotely published. Canonical Fabric still has the old pin and
its standalone build fails. An isolated exact-pin candidate passes a clean
build using the supplied staging archive, without go.work or replacements.
That is a staged-source proof, not a normal-distribution release pass.

**Phase 1: requested draft deliverables complete; contract freeze OPEN.**
Uniform-entity semantics, typed fields, ownership decisions and fleet examples
are written. Draft digest/static checks pass. No new device, stream, model,
bridge, compositor or bounded-stop capability has been advertised or proven.

## Phase 0: revisions, attribution and checks

See the [revision manifest](evidence/phase01/revision-manifest.json),
[initial inventory](evidence/phase01/inventory.before.json), and
[preserved-change record](phase01-preserved-changes.md).

Local commits prepared after their scoped checks:

- Fabric source checkpoint `411749842a648d4b7e2af062eb23552ebfcf12f6`:
  previously authorized journal/dependency/resource/gateway integration.
- Agentd `6bf6dc071f7a1b75873c34af1e0b14f11caaf39f`: suspension API and
  nonterminal recovery; review additionally fixes pre-step transcript capture
  and recovery-lease release, with a regression test.
- Isolated Fabric candidate `a5fe8dca907239cf620f2ef57d8968ddad7c07f4`:
  exact agentd pin and sums on top of the source checkpoint. This commit lives
  in the separate staging clone, not Fabric main.

The candidate agentd version is
`v0.0.0-20260905011457-6bf6dc071f7a`. A read-only normal module query returned
`unknown revision`; the published older completer revision does not contain
the suspension boundary. No already available substitute clears the gate.
No push, tag, release or external publication was performed under local-only
authorization. See the detailed [agentd review](agentd-pin-review.md).

| Executed check | Result / counts |
|---|---|
| Historical Fabric full suite, uncached workspace baseline | PASS: 536 top-level tests + 186 subtests; 27 passing packages, 8 packages without tests |
| Core scoped race | PASS: 161 top-level + 27 subtests across 6 packages |
| Gateway race | PASS: 21 top-level tests |
| Dependency race | PASS: 5 top-level tests across 3 packages |
| Journal dependency race | PASS: 1 top-level test |
| Agentd final standalone full race run | PASS: 79 top-level + 33 subtests; 4 passing packages, 3 without tests |
| Scoped Fabric vet | PASS |
| iPad gateway self-check and Python compilation | PASS; self-check is not represented as a counted pytest suite |
| Fabric canonical-pin clean build | FAIL: missing agentd completer/suspension APIs; recorded, not retried away |
| Isolated candidate clean build | PASS, GOWORK=off, no replacements |
| Committed candidate with fresh module cache | PASS using explicit staged proxy; checksum verification remains enabled for other modules |
| Full standalone candidate suite, uncached | PASS: 536 top-level + 186 subtests; 27 passing packages, 8 without tests; GOWORK=off, staged pin, 197.861 seconds |
| Draft Go digest race | PASS: 3 top-level + 26 shared-vector subtests |
| Draft Python digest | PASS: 27 tests, including over-depth rejection |
| Static fleet fixture integrity/coverage | PASS: 10 tests over 12 mock cases |

These counts describe individual invocations and overlap; do not sum them as
unique coverage. The baseline started before contractdraft existed, so draft
tests are reported separately. Agentd's final candidate was additionally
rechecked against Fabric's dependency adapters/scheduler/worker after its
local commit; all three targeted race packages passed.

Full commands, timestamps, exit codes and output hashes are preserved in
[baseline evidence](evidence/phase01/baseline/),
[staging evidence](evidence/phase01/staging/) and
[draft evidence](evidence/phase01/draft/).
The reusable `scripts/phase01_check.py` captures each bounded check without
overwriting earlier evidence. Builds reuse a Go build cache; the separate
candidate check starts with a fresh module cache. Neither is misrepresented
as a from-scratch compiler build.

Preservation verification: all 14 individual iPad Lab dirty/untracked files
and the fleet worktree's untracked research file retained identical hashes
and status; both HEADs stayed unchanged. The separate fleet branch has
unmerged source changes and was inventoried, not silently selected/merged.

## Pin preparation and reproduction

The exact proposed change is preserved as
[the candidate pin patch](evidence/phase01/staging/0001-build-prepare-agentd-suspension-pin-publication-pend.patch).
It updates require and go.sum, not replace. The
[staged module proxy](evidence/phase01/staged-proxy/) contains the immutable
candidate archive, mod/info and hashes. Every archived file was compared to
the agentd Git commit (all 66 tracked files match); the zip checksum is in the
revision manifest. This is an explicit alternate supply path for local proof.

The clean staged checkout is at
`/home/omen/Documents/Project/.fabric-phase01-release.WpdGkV/fabric-candidate`.
The recorded fresh-module-cache command in staging evidence uses:

- `GOWORK=off` and the repository's `scripts/check-clean-build.sh`;
- a fresh task-specific `GOMODCACHE`;
- a file proxy for the staged agentd archive, then a cached public-module
  mirror and normal public sources;
- `GONOSUMDB=github.com/phenomenon0/agentd` for the unpublished candidate only,
  never a global disabled checksum database;
- no module replacements and an unchanged worktree after the committed build.

To reproduce later, make a separate clean clone at the source checkpoint,
apply the candidate patch, obtain the declared candidate module from the
preserved file proxy, commit the preparation locally, and run the recorded
clean-build command with paths adjusted to that clone/proxy. Do not apply it
to the canonical branch and assume remote consumers can resolve it.

**Remaining publication gate:** operator approves publishing exact agentd
commit `6bf6dc0` to the module's intended remote/ref through the release
workflow. After publication, resolve it through ordinary distribution, check
the resulting module checksum against the reviewed source, apply the prepared
pin to Fabric, and rerun clean-checkout checks without the staged proxy or
checksum exception. No dedicated automated publishing workflow was established
by this local phase. The publication destination/ref must be confirmed, not
inferred from the presence of a Git remote.

## Phase 1: delivered contract drafts

- [Shared contracts v0.1](contracts-v0.1.md): versioned entity/relationship and
  capability field drafts; protocol-specific display source/sink/relay roles;
  mic/cam streams; models/runtimes/capacity/QoS; enforced sharing/time-slicing;
  principals/grants; compound leases; task/attempt/child/continuation/action;
  explicit node-job/session I/O/locality; and separate delivery, execution,
  observation and cleanup receipts.
- [NF-002 ownership decision](ownership-nf-002.md): resource authority and
  legacy handoff proposal, with hardware/safety/policy/assumption classification.
- [Fleet fixtures](fixtures/phase1-fleet.json): omen→TV; Mac→TV/iPad; iPad
  receiver; Mac AirPlay target; Fedora Cast/Miracast sink variants; broadcast;
  mic A/B/C; camera-local inference/render/broadcast; headless compute;
  gateway-served sensor; supported time-slicing; VNC directionality.
- [Canonical profile](../contractdraft/README.md): independent Go/Python
  implementations and shared valid/rejected JSON vectors. No change to the
  deployed gateway digest scheme.
- [Grand plan v1.2](grand-plan.md): changelog and links preserve NF-001,
  Q1–Q4, optional-capability/locality distinctions and display-beam scope.

Astra authored/reviewed the cross-system contract and ownership decisions;
cheaper agents reproduced baseline checks, prepared agentd and independently
checked the canonicalizer. The independent review found Python's deep JSON
decoder could raise RecursionError outside the declared rejection types. That
was corrected and regression-tested. Security-review guidance informed strict
input validation; workflow-orchestration informed evidence and commit gates.
The iPad Lab skill/master references informed legacy classification; their
live-probe/record instructions were not executed under this local-only scope.

## Frozen semantics versus OPEN gates

**Accepted operator semantics:** one stable entity identity; optional typed
capabilities rather than device classes; execution host separate from attached
resource/access gateway; locality is a job constraint; explicit resource grants
and fences; source revocation stops all branches, sink revocation stops its
destination; persistence permission separate from viewing/inference; transport
ACK is not observed output. These are requirements, not implementation claims.

**OPEN F01–F10:** wire/version schemas; endpoint protocol/version/OS-consent
support and measured QoS; real bridge availability; compositor arbitration;
numerical revocation/stop bounds; broadcast required/optional failure policy;
sink-observation method; workload/clock/retention limits; digest migration;
authenticated issuer, fenced enforcers, registry binding and legacy transition.

CT01–CT30 are listed freeze obligations. CT09's draft byte-encoding slice has
executable passing evidence. The static fixture checks verify consistency and
coverage only; they do not execute CT lease, revocation, authorization, routing
or physical-observation state machines. The contract as a whole is not frozen.

Important inherited gaps: legacy renderer expiry can open access without
epochs, and legacy ensemble can automatically try lease.steal. Neither proves
the new guarantees. Strict capability advertisement must wait for an enforced
ownership transition; this phase changes neither behavior on live devices.

## Next operator review

1. Approve the exact agentd publication destination/ref, or keep Phase 0 gated.
2. Review the draft fields, 12 fleet cases and F01–F10 decisions before wire
   freeze. Do not infer native AirPlay/Cast/Miracast or bridge support from the
   mock examples.
3. Authorize the next bounded implementation packet after those decisions.
   Phases 2 onward, deployment, hardware/sensor activation and recording were
   not executed or authorized by this phase.
