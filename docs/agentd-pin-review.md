# agentd pin review — Phase 0

Status: **local revision prepared; publication and Fabric pin remain gated**.
This record is evidence for the Phase 0 release decision. It does not claim a
public release, a clean Fabric checkout, deployment, or a fleet/hardware test.

## Starting-point inventory and attribution

The agentd checkout is `/home/omen/Documents/Project/agentd`.

| Item | Evidence |
|---|---|
| Starting branch/revision | `tape`, `e251645924a868f0468a6635182b4ea8634f9f18`, `core: allow Fabric to delegate agent LLM turns` |
| Starting remote refs | `origin/main=65714df4054d9ce3f86a25a5fb1f53d16be676d8`; `origin/tape=e251645924a868f0468a6635182b4ea8634f9f18` |
| Starting dirty paths (pre-existing) | `facade/facade.go`, `internal/core/agent_loop.go`, `internal/core/recovery.go` |
| Pre-existing change attribution | present before this review; these edits export `ErrSuspended`, stop the loop from terminalizing delegated suspension, and prevent recovery from writing `FAILED` for a suspended handler |
| Final local revision | `6bf6dc071f7a1b75873c34af1e0b14f11caaf39f`, local commit `agentd: expose resumable suspension boundary` |
| Final worktree | clean (`git status --porcelain=v2` empty) |

The final commit includes the three pre-existing paths plus the following
review changes:

* `internal/core/agent_loop.go`: records the transcript boundary before the
  assistant turn, so an approval suspension checkpoints the original
  system/user context for replay.
* `internal/core/recovery.go`: releases a recovery lease on every return,
  including deliberate suspension; otherwise a parked run could remain
  unavailable until lease expiry.
* `internal/core/suspension_test.go`: regression coverage for the suspension
  sentinel, awaiting-approval status, pre-step transcript, and absence of a
  terminal event.

No Fabric or iPad Lab files were changed by this agentd release preparation.
The separately observed iPad Lab state at inventory time was dirty in
`host/halgw/halgw.py`, `host/halgw/test_halgw.py`, `host/powerserver/power.out`,
and untracked `device/backups/`; those are preserved user changes and remain
outside this revision.

## API/suspension review

`e251645` introduced the host injection boundary:
`ChatCompleter.CompletionWithTools`, `AgentLoopConfig.Completer`, and the
facade aliases needed by Fabric. Agentd retains its HTTP client as the
standalone fallback when `Completer` is nil.

The local revision adds the public `facade.ErrSuspended` alias. Approval and
delegated dependency waits therefore cross the host boundary as a stable
`errors.Is` sentinel. Agentd leaves such runs nonterminal, preserves the
durable journal/checkpoint, and lets the host decide how to park and resume
the outer task. Recovery no longer converts that resumable condition to
`RunStatusFailed`; its lease is released on return.

This is a code-level and isolated-process result. It is not proof that a
Fabric worker, coordinator, dependency bridge, or remote backend is
available.

## Checks reproduced

All commands were run from the agentd checkout with no parent `go.work` in
effect. The standalone module has no `replace` directives.

| Check | Result |
|---|---|
| `GOWORK=off go test ./...` | PASS; 79 top-level tests (facade 2, core 50, server 18, tape 9) |
| `GOWORK=off go test -race -count=1 ./...` | PASS |
| `GOWORK=off go build -mod=readonly -trimpath ./...` | PASS |
| `gofmt` changed-file check | PASS |
| `git diff --check` | PASS |

The JSON test transcript for the uncached package run is preserved at
`/tmp/agentd-test.json` (command:
`GOWORK=off go test -json -count=1 ./...`). The staging proxy is
`/tmp/agentd-module-proxy.CQdfcb`; the independent no-replace consumer used
for archive validation is `/tmp/agentd-consumer.0Rdtix`. The consumer build
command was:

```
GOPROXY=file:///tmp/agentd-module-proxy.CQdfcb GOSUMDB=off GOWORK=off \
  go mod tidy
GOPROXY=file:///tmp/agentd-module-proxy.CQdfcb GOSUMDB=off GOWORK=off \
  go build -mod=readonly -trimpath .
```

These `/tmp` paths are review-session evidence, not repository artifacts.
The race and readonly build checks used the normal Go build cache and did not
write to either repository.

The checks above are standalone agentd checks. They do not clear Fabric's
clean-checkout check.

## Pin and publication result

Fabric currently requires:

```
github.com/phenomenon0/agentd v0.0.0-20260904020728-9f73149de84f
```

That revision predates the `ChatCompleter`/`Completer` API and the exported
suspension boundary. The already published `origin/tape` revision
`e251645924a8` is module-resolvable as
`v0.0.0-20260904171701-e251645924a8`, but it still lacks the suspension edits
in the local candidate.

The candidate's commit time is `2026-09-05T01:14:57Z`, giving the
commit-addressed version **`v0.0.0-20260905011457-6bf6dc071f7a`**. This is a
local-only version until that exact commit is published to the module's
remote. It must not be placed in Fabric's public `go.mod` as if it were
fetchable.

For staging evidence only, a file-proxy module archive for that version was
created outside the repositories and downloaded with `GOPROXY=file://...`,
`GOSUMDB=off`, and `GOWORK=off`. The module sum was:

```
h1:ujdObLftdIqI49IVleK3YF2rm0uQ6Ty8C9VvLfu9nEo=
```

The staged zip's SHA-256 was
`59dccc4849ecbabaa8a932ba069c08f07422b5fd558bbace041a339f40d4d020`.
The temporary proxy directory is not repository state and is not part of the
release artifact.

Integrator follow-up: the exact archive is now preserved under
`docs/evidence/phase01/staged-proxy/` for explicit local staging reproduction.
It was compared byte-for-byte against all 66 tracked files at the agentd
candidate commit. The Phase 0/1 report records a separate isolated Fabric pin
candidate and fresh-module-cache build; neither changes remote availability.

An independent consumer using only a normal `require` (no `replace`) built
against that staged archive with `-mod=readonly`. This proves archive shape
and checksum handling only; it is explicitly **not** remote reproducibility.

Read-only remote inspection found no ref for `6bf6dc0`. No push, tag, release,
deployment, or external write was attempted. The release blocker is therefore
publication/access to the reviewed commit, followed by Fabric's own clean
checkout build with the matching public pin.

## Gate disposition

Locally reviewed/tested candidate: the agentd host completer API, stable
suspension sentinel, nonterminal suspension behavior, pre-step checkpoint
context, lease release on recovery return, standalone module build, and local
revision identity. This is not an authoritative Phase 1 contract freeze.

Still gated for operator/release review: publication of `6bf6dc0`; updating
Fabric to the published revision through its approved workflow; a fresh
Fabric checkout with `GOWORK=off`, `-mod=readonly`, and no replacements; full
stage-report checks; and all live deployment, fleet, iPad, recording, and
hardware evidence. Workspace success and the staging file proxy are not
substitutes for any of those gates.
