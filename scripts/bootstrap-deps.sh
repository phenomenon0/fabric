#!/bin/sh
# Fetch the private/pinned modules into a disposable relative workspace.
#
# This is a fallback for checkouts that cannot read agentd through the Go
# module proxy. It never changes go.mod and never copies a dependency into the
# source tree. Invoke it with a command, for example:
#   ./scripts/bootstrap-deps.sh make check
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
deps=${FABRIC_DEPS_DIR:-"$root/.deps"}
case "$deps" in
	/*) ;;
	*) deps="$root/$deps" ;;
esac
agentd_commit=54c450563e451451d96245e896f8e46a22306343
glyph_commit=21846c1b5731b414e928095841db32d3533e0f0a
agentd_repo=${FABRIC_AGENTD_REPO:-https://github.com/phenomenon0/agentd.git}
glyph_repo=${FABRIC_GLYPH_REPO:-https://github.com/Neumenon/glyph.git}

if [ "$#" -eq 0 ]; then

	echo "usage: $0 command [args ...]" >&2
	echo "example: $0 make check" >&2
	exit 2
fi

mkdir -p "$deps"

git_safe() {
	git -c core.hooksPath=/dev/null -c core.fsmonitor=false "$@"
}

checkout_pinned() {
	url=$1
	dir=$2
	commit=$3
	if [ ! -d "$dir/.git" ]; then
		git_safe clone --filter=blob:none "$url" "$dir"
	else
		if git_safe -C "$dir" config --local --get-regexp '^(filter\.|core\.hooksPath|core\.fsmonitor|core\.attributesFile)' >/dev/null 2>&1; then
			echo "refusing dependency checkout with executable local Git configuration: $dir" >&2
			exit 1
		fi
		actual_url=$(git_safe -C "$dir" remote get-url origin)
		if [ "$actual_url" != "$url" ]; then
			echo "refusing dependency checkout with unexpected origin: $dir ($actual_url)" >&2
			exit 1
		fi
		verify_clean "$dir"
		git_safe -C "$dir" fetch --quiet origin "$commit"
	fi
	git_safe -C "$dir" checkout --quiet --detach "$commit"
	actual=$(git_safe -C "$dir" rev-parse HEAD)
	if [ "$actual" != "$commit" ]; then
		echo "pinned dependency mismatch: $dir resolved $actual, want $commit" >&2
		exit 1
	fi
	verify_clean "$dir"
}

verify_clean() {
	dir=$1
	if ! git_safe -C "$dir" diff --quiet --no-ext-diff ||
	   ! git_safe -C "$dir" diff --cached --quiet --no-ext-diff ||
	   [ -n "$(git_safe -C "$dir" status --porcelain --untracked-files=all)" ]; then
		echo "refusing dirty dependency checkout: $dir" >&2
		echo "remove local changes/untracked files or choose a fresh FABRIC_DEPS_DIR" >&2
		exit 1
	fi
}

checkout_pinned "$agentd_repo" "$deps/agentd" "$agentd_commit"
checkout_pinned "$glyph_repo" "$deps/glyph" "$glyph_commit"

# Build the workspace in a process-private directory. Creating go.work in the
# repository and removing it from an EXIT trap let concurrent invocations (or a
# user creating a workspace in the check/create gap) delete each other's file.
workspace_dir=$(mktemp -d "${TMPDIR:-/tmp}/fabric-bootstrap.XXXXXX")
work="$workspace_dir/go.work"
trap 'rm -rf "$workspace_dir"' EXIT HUP INT TERM

(
	cd "$workspace_dir"
	GOWORK=off go work init "$root" "$deps/agentd" "$deps/glyph/go"
	GOWORK="$work" go work edit -go=1.25.13
)

# Workspace modules are local, but Go still verifies the selected pseudo-version
# metadata unless the private path is excluded from the public checksum DB.
GOPRIVATE="${GOPRIVATE:-github.com/phenomenon0/agentd}"
case ",${GOPRIVATE}," in
	*,github.com/phenomenon0/agentd,*) ;;
	*) GOPRIVATE="$GOPRIVATE,github.com/phenomenon0/agentd" ;;
esac
GONOSUMDB="${GONOSUMDB:-$GOPRIVATE}"
GOWORK="$work" GOPRIVATE="$GOPRIVATE" GONOSUMDB="$GONOSUMDB" "$@"
