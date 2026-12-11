#!/bin/sh
set -eu
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repo"
output=${1:-dist}
mkdir -p "$output"
output=$(CDPATH= cd -- "$output" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT HUP INT TERM
for arch in amd64 arm64; do
  package="universal-ai-sdk-linux-$arch"
  mkdir -p "$work/$package"
  for example in setup workflow queued parallel; do
    CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -trimpath -o "$work/$package/$example" "./examples/$example"
  done
  cp README.md "$work/$package/README.md"
  tar -czf "$output/$package.tar.gz" -C "$work" "$package"
done
(cd "$output" && sha256sum universal-ai-sdk-linux-*.tar.gz > SHA256SUMS)
