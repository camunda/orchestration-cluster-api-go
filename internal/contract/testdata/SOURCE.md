# Vendored golden traces

`traces/*.json` are copied verbatim, never edited by hand, from
https://github.com/camunda/orchestration-cluster-api-ada/tree/125f390820014c7b681b5f74013007faefdde4cc/spec/traces

Pinned commit: `125f390820014c7b681b5f74013007faefdde4cc` (includes the `initiation`, `auth`, `poll`, `falconLink`, `transportPool` and
`defaults` machines, and the poll backpressure pacing of
https://github.com/camunda/orchestration-cluster-api-ada/pull/116).

`defaults.json` replays against `contract.ResolveDefault`, the contract's own
resolution of `spec/defaults.json`, and against the root package's configuration
in `contract_defaults_test.go`, which lists every deliberate divergence of the
root (strict on/off toggles, the REST retry defaults, worker capacity, and the
settings the root does not expose) with its reason.

The `falconLink` and `transportPool` kernels are replayed here but not wired into
`falcon.go` / `pool.go`: those keep their own reconnect and pool policies, a
recorded divergence.

To update: `scripts/vendor-contract-traces.sh <commit>`, then run
`go test ./internal/contract/`. Where `git` cannot reach GitHub, fetch the same
files with `gh api repos/camunda/orchestration-cluster-api-ada/contents/spec/traces/<file>?ref=<commit>
-H 'Accept: application/vnd.github.raw'`.
