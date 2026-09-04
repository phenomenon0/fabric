#!/bin/sh
# Verify the repository as a clean module checkout. In particular, this must
# never silently consume a developer's go.work or a local replace directive.
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

if grep -Eq '^[[:space:]]*replace([[:space:]]|\()' go.mod; then
	echo "clean build refused: go.mod contains a replace directive" >&2
	exit 1
fi

# GOWORK=off is explicit even if a parent directory contains a workspace.
export GOWORK=off
export GOFLAGS="${GOFLAGS:-} -mod=readonly"

if [ "$(go env GOWORK)" != "off" ]; then
	echo "clean build refused: Go workspace is active ($(go env GOWORK))" >&2
	exit 1
fi

echo "clean module build: GOWORK=off, GOFLAGS=$GOFLAGS"
replacements=$(go list -m -mod=readonly -f '{{if .Replace}}{{.Path}} => {{.Replace.Path}}{{end}}' all)
if [ -n "$replacements" ]; then
	printf '%s\n' "$replacements" >&2
	echo "clean build refused: a module replacement was selected" >&2
	exit 1
fi
go build -trimpath ./...
