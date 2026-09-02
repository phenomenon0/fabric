# Toolchain (BLUEPRINT §10): buf v1.72.0, protoc-gen-go v1.36.12.
#   go install github.com/bufbuild/buf/cmd/buf@v1.72.0
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
# protoc is not a fallback: libprotoc 31.1 rejects edition 2024.

.PHONY: check proto freeze

# check is the gate. `go test` also runs buf lint, buf breaking and the
# generated-code drift check (proto_test.go), so buf must be installed.
# gofmt -l prints the unformatted files and still exits 0, so the gate has to
# read its output rather than its status.
check:
	@test -z "$$(gofmt -l .)" || { gofmt -l .; exit 1; }
	go mod tidy -diff
	go vet ./...
	go test -race -count=1 ./...

proto:
	cd proto && buf generate

# freeze re-records the breaking-change baseline. Run it only when the schema
# break is intentional (Invariant IX), and commit the image with the .proto.
freeze:
	cd proto && buf build -o frozen.binpb
