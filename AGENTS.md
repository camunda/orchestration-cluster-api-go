# AGENTS.md

> This repo follows the central Camunda AGENTS guidelines:
> https://raw.githubusercontent.com/camunda/.github/refs/heads/main/AGENTS.md
> The instructions below extend those and take precedence on conflict.

## Role & boundary

This repo produces the **Go SDK** for the Camunda 8 Orchestration Cluster REST API,
plus a **gRPC job-streaming worker**. It is a sibling of the JS / Python / C# / Rust
SDKs and follows the same pattern: a generated low-level client wrapped by a
hand-written ergonomic runtime. Target API version: **8.10** (`stable/10`).

Upstream dependencies — fix at the source when they misbehave, not by working around
them here:

- [`camunda-schema-bundler`](https://github.com/camunda/camunda-schema-bundler) —
  fetches and bundles the upstream OpenAPI spec.
- [`openapi-generator`](https://github.com/OpenAPITools/openapi-generator) — generates
  `client/` (the `go` generator, net/http + encoding/json).
- [`buf`](https://buf.build) — compiles `gateway.proto` to Go + gRPC stubs in `pb/`.
- [`camunda/camunda`](https://github.com/camunda/camunda) — source of the OpenAPI spec
  and the Zeebe `gateway.proto`.

## Path map

| Path | Ownership and intent |
| --- | --- |
| `camunda.go`, `config.go`, `options.go`, `errors.go` | Public root package `camunda` — hand-written facade surface, configuration, options, error taxonomy. Primary edit surface. |
| `facade_generated.go` | **Generated** by `./cmd/facadegen` (AST-parses `client/`). One method per REST operation on `*CamundaClient`, routed through `guarded()`. Never hand-edit. |
| `reexport_generated.go` | **Generated** by `./cmd/facadegen`. Re-exports every `client/` name except the HTTP-client plumbing (`plumbingFiles`/`plumbingNames` in `cmd/facadegen/reexport.go`), so callers import only `camunda`. Name client types by their `camunda` name in exported API. Never hand-edit. |
| `internal/config`, `internal/auth`, `internal/backpressure`, `internal/retry`, `internal/eventual`, `internal/transport`, `internal/diag` | Hand-written runtime. Cross-cutting concerns as an `http.RoundTripper` chain. Primary edit surface. |
| `internal/worker` | REST job worker + gRPC streaming worker. |
| `client/` | **Generated.** REST client from `openapi-generator`. Never hand-edit. |
| `pb/` | **Generated.** gRPC stubs from `buf`. Never hand-edit. |
| `cmd/facadegen/` | The AST-based facade and re-export generator. Primary edit surface for facade and re-export output. |
| `tools/apicompat/` | Stable-branch API compatibility checker (separate module, so its `golang.org/x/exp` dependency never reaches SDK consumers). |
| `scripts/generate.sh` | Pipeline orchestrator: bundle → fetch-proto → openapi-generator → buf → post-process → gofmt → build. |
| `scripts/bundle-spec.sh`, `scripts/fetch-proto.sh` | Fetch the OpenAPI spec and `gateway.proto` (pinned to `$SPEC_REF`). |
| `scripts/postprocess.py`, `scripts/hooks/` | Numbered post-processing hooks: Domain Type System, semantic field types, generator-quirk fixes, version-skew tolerance, credential redaction and body omission in the `Debug` request/response dumps, then the facade (delegates to `cmd/facadegen`). Primary edit surface for fixing generated output. |
| `external-spec/bundled/` | Bundled spec (`rest-api.bundle.json`) + `spec-metadata.json`. Generator inputs. |
| `external-spec/proto/` | Fetched `gateway.proto`. Generator input. |
| `external-spec/upstream/` | Transient sparse clone. **Never commit** (gitignored). |
| `examples/` | Runnable examples; `readme.go` hosts region-tagged snippets injected into `README.md`. |

> [!NOTE]
> **CodeQL and the `Debug` dumps (hook 11).** `go/clear-text-logging` has no model or barrier-kind hook, so a CodeQL model pack cannot silence it. It only accepts a call as a sanitizer when the callee's name contains `redact` (and a few similar words) and the call **returns a single value**. A two-value call is bypassed through its `extract:0` node. That is why `redactedDumpRequestOut` / `redactedDumpResponse` build the dumped copy through the single-value `redactedDebugDumpRequest` / `redactedDebugDumpResponse`. Keep `redact` in those names and keep them single-value. If you don't, the alert comes back under a new number every time `client/client.go` is regenerated (alerts #1, #4, #5).

## The Camunda Domain Type System (important)

The spec marks identifier schemas as semantic keys (`JobKey`, `ProcessInstanceKey`, …).
`openapi-generator` emits these as bare `string`, losing the compile-time distinction
between key kinds. `scripts/hooks` replace them with validated named string types
(`type JobKey string` with `NewJobKey`/`MustJobKey` constructors and pattern validation)
and rewrite the affected struct fields. If you change how keys are represented, change it
there — not by hand-editing `client/`.

## gRPC job streaming (net-new vs the other SDKs)

Unlike the REST-only sibling SDKs, this SDK also exposes a **gRPC streaming job worker**
built on the Zeebe `gateway.proto` `StreamActivatedJobs` RPC. A streamed job is activated
over gRPC and completed over gRPC (`CompleteJob`/`FailJob`/`ThrowError`/`UpdateJobTimeout`);
all other operations use REST. The streaming worker keeps a low-frequency REST
`activate-jobs` **sidecar poll** as a safety net for re-queued jobs (mirrors the
`camunda-8-js-sdk` `ZBStreamWorker` design).

## Generation pipeline

```bash
make generate     # regenerate REST client + gRPC stubs + post-process from the committed inputs
make bundle       # refresh the OpenAPI bundle from upstream (ref: $SPEC_REF) + regenerate
make fetch-proto  # refresh gateway.proto from upstream (ref: $SPEC_REF)
```

CI and releases never fetch: they generate from the committed `external-spec/bundled/`
and `external-spec/proto/`. Upstream changes reach `main` and `stable/*` only through the
**Spec sync** PR (`.github/workflows/spec-sync.yml` on `main`, branch
`spec-sync/<branch>`), which runs `spec-refresh-commands` from `.github/sdk-agent.yml`
(`bundle-spec.sh`), then `regenerate` from `.github/backport.yml`, and is titled with the
conventional commit that releases it (`chore(gen)`, `fix(gen)`, `feat(gen)` or
`feat(gen)!`). Its follow-up agent (`agent-pr-followup-spec-sync.yml` on `main`) adds
examples for new operations on the same branch, and `agent-auto-merge.yml` merges it when
its policy allows (`chore` and `fix` on `stable/*`; never a breaking change).
`gateway.proto` is not part of the sync: the PR title is classified from the REST bundle
only, so a `pb` API change could auto-merge unreleased. Refresh it in a reviewed PR
(`make fetch-proto`, then `make generate`).

`scripts/generate.sh` runs: openapi-generator → `client/`; `buf generate` → `pb/`;
`scripts/postprocess.py` (numbered hooks incl. `cmd/facadegen`); `gofmt -w`; `go build`.

## Build / test / lint

```bash
make build   # go build ./...
make test    # go test ./...
make vet      # go vet ./...
make lint     # golangci-lint (if installed) + buf lint
make fmt      # gofmt -w .
make examples # go build ./examples/...
make check    # full local gate: fmt-check vet build test examples
```

### Always-green policy

The hand-written packages (root + `internal/**` + `cmd/**`) must build, `go vet`
clean, `gofmt` clean, and pass `go test ./...`. Warnings are not suppressed to make a
build pass. Generated packages (`client/`, `pb/`, `facade_generated.go`) are produced
by the pipeline and not hand-edited.

CI (`.github/workflows/ci.yml`) runs this gate on every push and pull request, plus a
nightly scheduled run. The `Generation drift` job regenerates from the committed inputs
and fails on any drift, so a generator or hook change must land with its regenerated
output. It uploads the diff as a `generation-drift` patch artifact; `make generate` (or
applying that patch) and committing the result clears it.

## Separate generator changes from regenerated output

When a change modifies the generator (hooks, `cmd/facadegen`, configs, scripts) **and**
that change alters `client/`, `pb/`, or `facade_generated.go`, split into two commits:

1. Generator change only (scripts / hooks / facadegen / config). No generated changes.
2. `chore(gen): regenerate for <summary>` — the regenerated output.

This keeps cherry-picks clean and reviews readable, and preserves `git blame` on both
surfaces.

## Commit messages

Conventional Commits (enforced by commitlint via the shared `@camunda8/sdk-infra` base
config). Use `fix` only for user-facing bug fixes (triggers a release); use `chore` for
review-comment fix-ups and regeneration commits.

PRs are squash-merged with the PR title as the commit header, so the PR title decides the
release; `pr-checks.yml` lints it. Mark a breaking change with `!` before the colon
(`feat!:`) and explain it in the body; see Versioning for why it needs approval.

## Versioning

Releases are automatic. On every push to `main` or `stable/**`, `release.yml` runs the
build/test gate and then semantic-release (`release.config.cjs`, extending the shared
`@camunda8/sdk-infra` base): `fix`/`perf`/`revert` → patch, `feat` → minor. It pushes
the `vX.Y.Z` tag and a GitHub Release as the `camunda-sdk-automation` App. There is no
registry publish: pkg.go.dev indexes the tag. Never push a release tag by hand.

Releases are tag-only (camunda/sdk-infra#157): the tag goes on the commit the workflow
tested and nothing is committed to the branch. If the branch moved on during the run,
semantic-release stands down and the newer push's run releases. `CHANGELOG.md` is frozen;
release notes are on GitHub Releases.

- `main` publishes `-alpha.N` prereleases; `stable/N` publishes `N.x`. The current
  stable major comes from the `CAMUNDA_SDK_CURRENT_STABLE_MAJOR` repo variable.
- The SDK major tracks the Camunda server minor (server 8.10 → SDK v10.x), and Go
  carries majors ≥ 2 in the module path: `stable/10` is `/v10`, `main` is `/v11`.
  Pre-v10 releases (`v0.x`) used the unsuffixed path.
- `scripts/verify-release-major.sh` runs as the verifyRelease step and stops a release
  whose major disagrees with the module path. A breaking change (`!` in the header,
  `feat!:`) would cause exactly that, so the `breaking-change-guard` in `pr-checks.yml`
  rejects it unless the PR carries the `breaking-change-approved` label. A
  `BREAKING CHANGE:` footer no longer counts, and the guard rejects it too.
- The `security-gate` job (camunda/sdk-infra's shared `sdk-security-gate.yml`) checks the
  branch being released for open code scanning, Dependabot and secret scanning alerts,
  and the release job needs it. It enforces: findings block the
  release, while infrastructure errors only warn. For a hotfix release, set the
  `SECURITY_GATE_OVERRIDE_REASON` and `SECURITY_GATE_OVERRIDE_EXPIRES` (`YYYY-MM-DD`, at
  most 30 days ahead) repo variables, and delete them afterwards.

### API compatibility on stable branches

`stable/N` follows upstream `stable/8.N` through its Spec sync PR, so a spec change can
change the public API (e.g. a field going from `T` to a `Nullable` wrapper).
`tools/apicompat` compares the public packages (not `internal/`, `cmd/`, `examples/`)
with the newest non-prerelease `vN.x.y` on proxy.golang.org, using `apidiff` in module
mode. Removed or changed types, funcs, methods, fields and constant values fail it, as
does a new method on an exported interface; additions pass. No `N.x` release yet passes
with a notice. The baseline module path comes from the published release's own go.mod,
not the working tree, so renaming the module path on a stable branch is itself reported
as a break (it is one: importers of the old path stop resolving). Exit codes:
0 compatible, 1 breaking (each break listed), 2 setup error.

- `make api-compat` checks the working tree against the newest release of its module
  path's major (`API_COMPAT_ARGS="--baseline-version 10.0.0"` to pick one, or
  `--baseline-dir <checkout>` to compare with a local module).
- The `API compatibility` check (`api-compat.yml`) runs on PRs to `stable/**` and
  compares each PR with its base branch, so it answers only for its own changes. If a
  break is intended, label the PR `api-break-approved`: the check still lists the breaks
  but passes.
- `release.yml` compares the commit about to be tagged on `stable/**` with the newest
  release. It passes on the `api-break-approved` label of a PR merged into that branch
  since the baseline tag, but only for the API as of that PR's merge: a break added
  afterwards needs its own approval. A manual run with the `api_break_approved` input
  covers drift no PR introduced. The proxy's
  version list can lag a just-pushed tag (golang/go#75191), so the release job fails
  closed (a setup error, not a pass) when git already holds a newer stable tag for the
  major than the proxy returned — re-run once the proxy has indexed it.

When `main` moves to a new server line, cut `stable/N` first, then on `main`:
`go mod edit -module` to the next `/vN`, rewrite the Go import strings, update the
`go_package` in `buf.gen.yaml`, and regenerate `pb/` with `buf generate` (the
descriptor embeds the path, so do not hand-edit it). Everything else reads the path
from `go.mod`; `TestModulePathLiteralsMatchGoMod` flags any literal that was missed.

semantic-release derives the next version from the last tag reachable on the branch,
so after the module-path move `main` must be seeded with the first prerelease of the
new major, or it computes the old major and the verify step rejects it. Tag the
module-path commit and attach the channel note semantic-release expects (on the
commit, not on an annotated tag object, or semantic-release does not see it):

```bash
git tag vN.0.0-alpha.1 <sha>
git notes --ref semantic-release-vN.0.0-alpha.1 add -m '{"channels":["alpha"]}' <sha>
git push origin vN.0.0-alpha.1 refs/notes/semantic-release-vN.0.0-alpha.1
gh release create vN.0.0-alpha.1 --prerelease --generate-notes --verify-tag
```

Also set `CAMUNDA_SDK_CURRENT_STABLE_MAJOR` to the newly cut stable major.

## Go conventions

- `context.Context` is the first argument of every blocking/IO method.
- Configuration via functional options (`camunda.New(opts...)`); options override
  environment, which overrides defaults.
- Errors are values: typed `*APIError` (carries HTTP status + body) plus sentinel
  errors (`ErrConfig`, `ErrAuth`, …). Test with `errors.Is` / `errors.As`.
- No silent failure: a function that cannot honor its contract returns an error rather
  than a zero value or best-guess default.
- Bug fixes follow red/green: write the failing test first, scope it to the defect
  *class*, then apply the minimal fix.
