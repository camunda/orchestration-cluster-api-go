# Vendored golden traces

`traces/*.json` are copied verbatim, never edited by hand, from
https://github.com/camunda/orchestration-cluster-api-ada/tree/d9f9bb04f4169495fab79ff06b3e465b7def2b3b/spec/traces

Pinned commit: `d9f9bb04f4169495fab79ff06b3e465b7def2b3b` (includes
https://github.com/camunda/orchestration-cluster-api-ada/pull/26, the token-carrying
HTTP-gate `release` event).

To update: `scripts/vendor-contract-traces.sh <commit>`, then run
`go test ./internal/contract/`.
