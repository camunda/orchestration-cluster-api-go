# Vendored golden traces

`traces/*.json` are copied verbatim, never edited by hand, from
https://github.com/camunda/orchestration-cluster-api-ada/tree/791be38b34a4cd49fa6ef042d16aac0f08cd73a2/spec/traces

Pinned commit: `791be38b34a4cd49fa6ef042d16aac0f08cd73a2`. It includes the
`rejectionStep` transport-pool event (`Pool_Rejection_Step`, decision
`transport.pool-rejected-command`,
https://github.com/camunda/orchestration-cluster-api-ada/issues/124) and the
revert of the poll backpressure pacing
(https://github.com/camunda/orchestration-cluster-api-ada/commit/e543980cb5439c0ae85ecf46575aaf1f169cd52c):
a 429 or RESOURCE_EXHAUSTED activation error is transient and advances the
error backoff.

Declared divergence: `poll.json` `all-empty-no-interval` replays against the
contract machine, which waits 0 ms after an empty poll with a zero interval.
The worker (`pollIntervalMs` in `worker.go`) turns a non-positive interval into
one second so the poll loop cannot spin; see the README.

`defaults.json` replays against `contract.ResolveDefault`, the contract's own
resolution of `spec/defaults.json`, not against the root package's configuration.

To update: `scripts/vendor-contract-traces.sh <commit>`, then run
`go test ./internal/contract/`. Where `git` cannot reach GitHub, fetch the same
files with `gh api repos/camunda/orchestration-cluster-api-ada/contents/spec/traces/<file>?ref=<commit>
-H 'Accept: application/vnd.github.raw'`.
