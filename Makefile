# Toolchain (BLUEPRINT §10): buf v1.72.0, protoc-gen-go v1.36.12.
#   go install github.com/bufbuild/buf/cmd/buf@v1.72.0
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
# protoc is not a fallback: libprotoc 31.1 rejects edition 2024.
# `go install` puts both in GOPATH/bin, which is on no default shell's PATH, so
# every target here reaches them whether or not the shell was configured for it.
export PATH := $(PATH):$(shell go env GOPATH)/bin

# Keep this in lockstep with go.mod. A patch-level floor is intentional: the
# installed Go 1.25.5 has a known symbol-scan finding and must not build this
# module. GOTOOLCHAIN=local therefore fails before any package is compiled;
# GOTOOLCHAIN=auto may download this exact minimum when policy permits it.
GO_MIN_VERSION ?= 1.25.13
BUILD_DIR ?= dist

.PHONY: check toolchain check-artifacts clean-build live proto proto-check freeze build status

# check is the gate. `go test` also runs buf lint, buf breaking and the
# generated-code drift check (proto_test.go), so buf must be installed.
# gofmt -l prints the unformatted files and still exits 0, so the gate has to
# read its output rather than its status.
check: toolchain check-artifacts
	@unformatted="$$(git ls-files -z --cached --others --exclude-standard -- '*.go' | xargs -0 -r gofmt -l)"; \
	test -z "$$unformatted" || { printf '%s\n' "$$unformatted"; exit 1; }
	go mod verify
	go mod tidy -diff
	go vet ./...
	go test -race -count=1 ./...
	go vet -tags live ./live/...

toolchain:
	@got="$$(go env GOVERSION | awk '{print $$1}')"; \
	if [ "$$(printf '%s\n' 'go$(GO_MIN_VERSION)' "$$got" | sort -V | head -n1)" != 'go$(GO_MIN_VERSION)' ]; then \
		echo "fabric requires Go $(GO_MIN_VERSION) or newer; found $$got" >&2; \
		echo "set GOTOOLCHAIN=auto to permit Go to download the patched toolchain, or install it explicitly" >&2; \
		exit 1; \
	fi

# Old top-level names are ignored for compatibility, but are ambiguous: they
# may be binaries from another commit. Builds go under dist/ instead.
#
# A stray one is moved there rather than refused. `go build ./cmd/fabricd`
# writes ./fabricd by default, so this is what happens to anyone who builds a
# command by hand instead of through `make build` — and a gate that stops on
# it teaches people to skip the gate. Moved, never deleted: the binary may be
# the only copy of an interesting build, and dist/ is gitignored, so the
# working tree is as clean afterwards as it was before.
check-artifacts:
	@for name in fabric fabricd fabric-worker; do \
		if [ -f "$$name" ]; then \
			mkdir -p $(BUILD_DIR); \
			dest="$(BUILD_DIR)/$$name.stray-$$(date +%Y%m%d-%H%M%S)"; \
			mv -- "$$name" "$$dest" || exit 1; \
			echo "moved stray top-level $$name to $$dest (not deleted)" >&2; \
		fi; \
	done

clean-build:
	./scripts/check-clean-build.sh

build: toolchain check-artifacts
	mkdir -p $(BUILD_DIR)
	go build -trimpath -o $(BUILD_DIR)/fabricd ./cmd/fabricd
	go build -trimpath -o $(BUILD_DIR)/fabric-worker ./cmd/fabric-worker
	go build -trimpath -o $(BUILD_DIR)/fabric ./cmd/fabric
	{ echo "commit=$$(git rev-parse HEAD)"; echo "describe=$$(git describe --always --dirty --broken)"; \
	  if test -z "$$(git status --porcelain --untracked-files=all)"; then echo "source_tree=clean"; else echo "source_tree=dirty"; fi; \
	  echo "go=$$(go env GOVERSION | awk '{print $$1}')"; echo "built=$$(date -u +%Y-%m-%dT%H:%M:%SZ)"; } > $(BUILD_DIR)/BUILD-METADATA

# The live suite talks to real hosts, so it is not in `check`. `go vet` above
# is: it needs no host and catches the failure a tagged suite actually has,
# which is rotting into non-compilation while nobody looks. A green `check` is
# not a green fleet -- `make live` is, and it needs depths-mac, 10.55.0.1 and
# fedora-1 reachable.
live:
	go test -tags live -count=1 -timeout 30m ./live/...

proto:
	cd proto && buf generate

proto-check:
	go test -run '^TestProto|^TestGeneratedProto' .

# freeze re-records the breaking-change baseline. Run it only when the schema
# break is intentional (Invariant IX), and commit the image with the .proto.
freeze:
	cd proto && buf build -o frozen.binpb

# status prints what the docs must not: any statement of current fact belongs
# in a command's output. Dependency versions come from module selection rather
# than a sibling checkout; go.mod deliberately has no local replacements.
status:
	@echo "fabric:    $(shell git log --oneline -1)  dirty=$(shell git status --porcelain | wc -l)"
	@echo "agentd:    $(shell go list -m -f '{{.Version}}' github.com/phenomenon0/agentd 2>/dev/null)"
	@echo "glyph:     $(shell go list -m -f '{{.Version}}' github.com/Neumenon/glyph/go 2>/dev/null)"
	@echo "amendments: $(shell grep -c '^### 2026-' BLUEPRINT.md) (BLUEPRINT §21 overrides the body)"
	@echo "invariants guarded by a test: $(shell grep -rho 'Invariant [IVX]*' --include='*_test.go' . | sort -u | wc -l) of 15"
	@echo "adapters:  $(shell ls -d adapters/*/)"
	@echo "packages:"
	@go list ./... | sed 's/^/  /'
