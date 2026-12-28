# Reproducible builds and dependency provenance

The module is built with Go `1.25.13` or newer. The patch-level `go` and
`toolchain` directives in `go.mod` are deliberate: the installed Go 1.25.5
has a symbol-scan finding, so it must not silently compile fabric. With
`GOTOOLCHAIN=local`, an older installation fails before package compilation;
with `GOTOOLCHAIN=auto`, Go may download `go1.25.13` if the environment allows
it. CI installs and checks that exact toolchain.

The embedded NATS server is pinned to `v2.11.15` (and `go mod tidy` selected
the compatible NATS client and transitive versions). `agentd` and glyph are
pinned to commit-addressable pseudo-versions matching these commits:

* agentd `54c450563e451451d96245e896f8e46a22306343`
* glyph `21846c1b5731b414e928095841db32d3533e0f0a`

There are no local or absolute `replace` directives. agentd is not available
through the public checksum database in every environment. A checkout with
read access can use the normal module path (`GOPRIVATE=github.com/phenomenon0/agentd`)
or run the deterministic fallback:

```sh
GOTOOLCHAIN=auto GOPRIVATE=github.com/phenomenon0/agentd \
  ./scripts/bootstrap-deps.sh make check
```

The fallback clones each repository into ignored `.deps/`, verifies the full
commit hash, creates a process-private temporary `go.work`, runs the requested
command, and removes the workspace on exit. Set `FABRIC_AGENTD_REPO` and
`FABRIC_GLYPH_REPO` when an authenticated mirror is needed. It does not copy
unrelated repositories or alter `go.mod`. An existing checkout must have a
clean index and worktree, including no untracked files; otherwise bootstrap
fails and asks for a fresh `FABRIC_DEPS_DIR`. This keeps a matching HEAD with
locally modified source from masquerading as the pinned dependency.
Reused dependency repositories must also retain the expected origin and may
not define executable local hooks, filters, or filesystem monitors; bootstrap
disables hooks for every Git operation.

`make clean-build` sets `GOWORK=off`, rejects replacements, uses readonly
module mode, and runs a trimpath build. This is the source-of-truth check for
module-only builds; it will report the exact private-module/authentication
blocker if agentd cannot be fetched.

Use `make build` for deployment artifacts. It writes `dist/fabricd`,
`dist/fabric-worker`, `dist/fabric`, and a commit/toolchain metadata file.
The metadata records both `git describe` and an explicit clean/dirty source
tree state, so an artifact built from local edits cannot be labeled as merely
the clean HEAD commit.
Top-level legacy names (`fabricd`, `fabric-worker`, `fabric`) remain ignored so
existing binaries are not deleted, but `make check` and `make build` refuse to
run while one is present; this prevents a stale binary from being mistaken for
the current build.

CI pins third-party actions by full commit SHA and disables checkout credential
persistence. An optional private-module token exists only in the module-download
step through Git's process-local configuration; tests and builds receive no
repository credential.
