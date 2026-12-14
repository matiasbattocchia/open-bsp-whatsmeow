#!/bin/sh
# dist.sh — a release's files in dist/: one static binary per platform, and SHA256SUMS over
# them. A binary is bridge-<os>-<arch> with no version in its name: the tag holds the
# version, and a download's URL carries the tag.
set -e
cd "$(dirname "$0")"

rm -rf dist
mkdir dist

for target in linux/amd64 linux/arm64 darwin/amd64 darwin/arm64; do
  os=${target%/*}
  arch=${target#*/}
  CGO_ENABLED=0 GOOS=$os GOARCH=$arch \
    go build -trimpath -ldflags "-s -w" -o "dist/bridge-$os-$arch" .
done

cd dist
sha256sum bridge-* > SHA256SUMS
