#!/usr/bin/env bash
set -euo pipefail

bad_bin=$(git ls-files -z | xargs -0 -r file --no-pad --mime-type -- | awk -F': ' '
  {
    mime = $NF
    if (mime ~ /^application\/(x-executable|x-pie-executable|x-sharedlib|x-object|x-archive|x-mach-binary|x-dosexec|vnd\.microsoft\.portable-executable|wasm)$/) {
      print $0
    }
  }
')
if [ -n "$bad_bin" ]; then
  echo "compiled binaries must not be committed:" >&2
  printf '%s\n' "$bad_bin" >&2
  exit 1
fi

bad_fmt=$(gofmt -l . | grep -v '/testdata/' || true)
if [ -n "$bad_fmt" ]; then
  echo "unformatted Go files:" >&2
  printf '%s\n' "$bad_fmt" >&2
  exit 1
fi

go vet -printf -printf.funcs=github.com/osmiadb/osmia/internal/dberr.Sprintf ./internal/...
CGO_ENABLED=0 go build -trimpath -o /dev/null ./cmd/osmia
CGO_ENABLED=0 go build -trimpath -o /dev/null ./cmd/osmia-sdk-testserver
go run ./tools/defgen -check
go tool buf lint
go tool buf build
go run ./tools/depcheck
go run ./tools/pincheck
go run ./tools/archcheck
go run ./tools/detcheck ./internal/... ./cmd/... ./test/harness/sqlmodel/... ./test/harness/history/... ./test/harness/workload/... ./test/harness/check/... ./test/rangegen/... ./test/querygen/...
GOFLAGS=-tags=osmiatest go run ./tools/detcheck ./internal/... ./cmd/... ./test/harness/sqlmodel/... ./test/harness/history/... ./test/harness/workload/... ./test/harness/check/... ./test/rangegen/... ./test/querygen/...
go run ./tools/doccheck
go run ./tools/doccheck -sql
go run ./tools/sdkcontractcheck
go run ./tools/msgcheck ./...
GOFLAGS=-tags=osmiatest go run ./tools/msgcheck ./...
go run ./tools/optcheck ./...
GOFLAGS=-tags=osmiatest go run ./tools/optcheck ./...
go run ./tools/testcheck ./...
GOFLAGS=-tags=osmiatest go run ./tools/testcheck ./...
go test -count=1 ./tools/...
golangci-lint run ./...
golangci-lint run --build-tags osmiatest ./...
