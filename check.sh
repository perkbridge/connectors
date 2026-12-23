#!/usr/bin/env bash
# The checks of every pull request. Run it before you push: ./check.sh [module...]
set -euo pipefail
cd "$(dirname "$0")"
export GOTOOLCHAIN=go1.27.5 GOFLAGS=-mod=readonly
modules=("$@")
[ $# -gt 0 ] || mapfile -t modules < <(git ls-files -co --exclude-standard '*go.mod' | xargs -n1 dirname)
[ ${#modules[@]} -gt 0 ] || { echo "no module found"; exit 1; }
for m in "${modules[@]}"; do
  echo "== $m"
  (
    cd "$m"
    unformatted=$(gofmt -l .)
    [ -z "$unformatted" ] || { echo "run gofmt on: $unformatted"; exit 1; }
    go vet ./...
    go mod verify
    go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./...
    go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
    go test -race ./...
  )
done
