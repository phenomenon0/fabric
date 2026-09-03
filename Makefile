# Toolchain (BLUEPRINT §10): buf v1.72.0, protoc-gen-go v1.36.12.
#   go install github.com/bufbuild/buf/cmd/buf@v1.72.0
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
# protoc is not a fallback: libprotoc 31.1 rejects edition 2024.
# `go install` puts both in GOPATH/bin, which is on no default shell's PATH, so
# every target here reaches them whether or not the shell was configured for it.
export PATH := $(PATH):$(shell go env GOPATH)/bin

.PHONY: check live proto freeze status

# check is the gate. `go test` also runs buf lint, buf breaking and the
# generated-code drift check (proto_test.go), so buf must be installed.
# gofmt -l prints the unformatted files and still exits 0, so the gate has to
# read its output rather than its status.
check:
	@test -z "$$(gofmt -l .)" || { gofmt -l .; exit 1; }
	go mod tidy -diff
	go vet ./...
	go test -race -count=1 ./...
	go vet -tags live ./live/...

# The live suite talks to real hosts, so it is not in `check`. `go vet` above
# is: it needs no host and catches the failure a tagged suite actually has,
# which is rotting into non-compilation while nobody looks. A green `check` is
# not a green fleet -- `make live` is, and it needs depths-mac, 10.55.0.1 and
# fedora-1 reachable.
live:
	go test -tags live -count=1 -timeout 30m ./live/...

proto:
	cd proto && buf generate

# freeze re-records the breaking-change baseline. Run it only when the schema
# break is intentional (Invariant IX), and commit the image with the .proto.
freeze:
	cd proto && buf build -o frozen.binpb

# status prints what the docs must not: any statement of current fact belongs
# in a command's output. The agentd line is the one nothing else printed --
# fabric compiles against ../agentd's *working tree* through a go.mod replace
# with no remote, so a dirty agentd is a fabric that builds only on this box.
status:
	@echo "fabric:    $(shell git log --oneline -1)  dirty=$(shell git status --porcelain | wc -l)"
	@echo "agentd:    $(shell git -C ../agentd log --oneline -1)  dirty=$(shell git -C ../agentd status --porcelain | wc -l)"
	@echo "amendments: $(shell grep -c '^### 2026-' BLUEPRINT.md) (BLUEPRINT §21 overrides the body)"
	@echo "invariants guarded by a test: $(shell grep -rho 'Invariant [IVX]*' --include='*_test.go' . | sort -u | wc -l) of 15"
	@echo "adapters:  $(shell ls -d adapters/*/)"
	@echo "packages:"
	@go list ./... | sed 's/^/  /'
