#!/usr/bin/env bash
# Vendor the Camunda contract golden traces from a pinned commit of
# camunda/orchestration-cluster-api-ada into internal/contract/testdata/traces.
# Usage: scripts/vendor-contract-traces.sh <commit-sha>
set -euo pipefail
sha="${1:?usage: $0 <commit-sha>}"
root="$(cd "$(dirname "$0")/.." && pwd)"
dest="$root/internal/contract/testdata/traces"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
git -C "$tmp" init -q
git -C "$tmp" remote add origin https://github.com/camunda/orchestration-cluster-api-ada.git
git -C "$tmp" fetch -q --depth 1 origin "$sha"
git -C "$tmp" checkout -q FETCH_HEAD
rm -f "$dest"/*.json
cp "$tmp"/spec/traces/*.json "$dest"/
sed -i.bak -E "s/[0-9a-f]{40}/$sha/g" "$root/internal/contract/testdata/SOURCE.md" && rm -f "$root/internal/contract/testdata/SOURCE.md.bak"
sed -i.bak -E "s/(const pinnedAdaCommit = \")[0-9a-f]{40}/\1$sha/" "$root/internal/contract/contract_trace_test.go" && rm -f "$root/internal/contract/contract_trace_test.go.bak"
echo "vendored traces from $sha"
