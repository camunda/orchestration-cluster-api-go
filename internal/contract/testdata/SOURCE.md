# Vendored golden traces

`traces/*.json` are copied verbatim, never edited by hand, from
https://github.com/camunda/orchestration-cluster-api-ada/tree/73f2d5999358bc5237595f630a50d010be9f26b4/spec/traces

Pinned commit: `73f2d5999358bc5237595f630a50d010be9f26b4` (includes
https://github.com/camunda/orchestration-cluster-api-ada/pull/100 and the `initiation`,
`auth` and `poll` machines).

To update: `scripts/vendor-contract-traces.sh <commit>`, then run
`go test ./internal/contract/`.
