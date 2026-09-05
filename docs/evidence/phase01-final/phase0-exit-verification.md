# Phase 0 exit gate verification — canonical agentd pin

Date: 2026-09-05. Fabric HEAD at verification start: `37e95f3`
("reliability: pin agentd to published 6bf6dc0 (resumable suspension boundary)").

## Discovery

The standalone clean-build gate failed on the published pin:

```
verifying github.com/phenomenon0/agentd@v0.0.0-20260905011457-6bf6dc071f7a: checksum mismatch
	downloaded: h1:z0bE9sLSKabzLBaYQr9CIaHM7ipNS/g/921u3/oM5uQ=
	go.sum:     h1:ujdObLftdIqI49IVleK3YF2rm0uQ6Ty8C9VvLfu9nEo=
```

Cause: the recorded go.sum hash derived from the manually staged module zip
used for the local-only Phase 0/1 staging proof (docs/evidence/phase01/staging),
not from a normal module fetch of the published commit. No normal consumer can
reproduce the staged hash.

## Verification performed

1. Publication is real: `git ls-remote origin main` on agentd returns
   `6bf6dc071f7a1b75873c34af1e0b14f11caaf39f`.
2. The module is private: `proxy.golang.org` and `sum.golang.org` return 404
   for the pseudo-version; consumers resolve it by direct git (SSH).
3. Canonical fetch of the module zip through the normal distribution path
   (GOPROXY fallback to direct git) and comparison against
   `git archive 6bf6dc0` of the reviewed commit: **all 66 files byte-identical**
   (`TREES IDENTICAL`). The published module content is the reviewed content.
4. `go.mod` was byte-identical before and after the hash regeneration; only the
   agentd module `h1` line in `go.sum` changed (the `/go.mod` hash line was
   already identical).
5. New go.sum entry (canonical, reproducible by direct-git consumers):
   `h1:z0bE9sLSKabzLBaYQr9CIaHM7ipNS/g/921u3/oM5uQ=`

## Gate re-run results

| Check | Command essence | Result |
|---|---|---|
| Standalone full suite | `GOWORK=off GOTOOLCHAIN=auto go test -p 2 -count=1 ./...` (fresh module cache) | PASS, exit 0 — all packages ok incl. store, transitionlog, worker, sched, adapters/agentd, bus/nats, adapters/halgw |
| Clean module build | `sh scripts/check-clean-build.sh` (GOWORK=off, `-mod=readonly`, refuses replace) | PASS, exit 0 |
| Workspace suite | `go test -p 2 -count=1 ./...` (go.work) | PASS, exit 0 |
| Vet | `go vet ./...` | PASS, exit 0 |
| Diff check | `git diff --check` | PASS, exit 0 |
| agentd suite | `go test ./...` at agentd HEAD | PASS, exit 0 |
| iPad Lab gateway self-check | `python3 host/halgw/test_halgw.py` + py_compile | PASS |

## Limitations recorded

- The module is private; reproducible standalone builds require machines with
  GitHub (SSH) access to `phenomenon0/agentd`. There is no public proxy/sumdb
  record. This is an environment limitation of the pin, not a content mismatch.
- Logs: `fabric-go-test-standalone.log`, `fabric-clean-build.log`,
  `fabric-workspace-test.log`, `fabric-vet.log`, `fabric-diffcheck.log` in this
  directory (copies of the recorded runs).
