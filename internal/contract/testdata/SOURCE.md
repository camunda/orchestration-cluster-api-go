# Vendored golden traces

`traces/*.json` are copied verbatim, never edited by hand, from
https://github.com/camunda/orchestration-cluster-api-ada/tree/125f390820014c7b681b5f74013007faefdde4cc/spec/traces

Pinned commit: `125f390820014c7b681b5f74013007faefdde4cc` (includes the `initiation`, `auth`, `poll`, `falconLink`, `transportPool` and
`defaults` machines, and the poll backpressure pacing of
https://github.com/camunda/orchestration-cluster-api-ada/pull/116).

Exception: `transport_pool.json` is vendored from
https://github.com/camunda/orchestration-cluster-api-ada/tree/791be38b34a4cd49fa6ef042d16aac0f08cd73a2/spec/traces
(`791be38b34a4cd49fa6ef042d16aac0f08cd73a2`), which adds the `rejectionStep`
event (`Pool_Rejection_Step`, decision `transport.pool-rejected-command`,
https://github.com/camunda/orchestration-cluster-api-ada/issues/124). The other
files stay at the pinned commit until their own behaviour changes are adopted.

`defaults.json` replays against `contract.ResolveDefault`, the contract's own
resolution of `spec/defaults.json`, not against the root package's configuration.

To update: `scripts/vendor-contract-traces.sh <commit>`, then run
`go test ./internal/contract/`. Where `git` cannot reach GitHub, fetch the same
files with `gh api repos/camunda/orchestration-cluster-api-ada/contents/spec/traces/<file>?ref=<commit>
-H 'Accept: application/vnd.github.raw'`.
