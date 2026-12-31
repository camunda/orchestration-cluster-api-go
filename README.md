# Camunda 8 Orchestration Cluster API — Go SDK

> **Technical Preview.** APIs may change between releases. See
> [versioning](#versioning).

An idiomatic Go client for the [Camunda 8](https://camunda.io) Orchestration
Cluster REST API, with a gRPC job-streaming worker. It pairs a **generated
low-level REST client** (produced from the upstream OpenAPI specification) with a
hand-written **ergonomic runtime** that handles the concerns real integrations
need: configuration, authentication, adaptive backpressure, transient retry, and
eventual-consistency handling.

This is a sibling of the [Rust](https://github.com/camunda/orchestration-cluster-api-rust),
[TypeScript](https://github.com/camunda/orchestration-cluster-api-js),
[Python](https://github.com/camunda/orchestration-cluster-api-python), and
[C#](https://github.com/camunda/orchestration-cluster-api-csharp) SDKs and follows
the same two-layer architecture.

## Installation

```sh
go get github.com/camunda/orchestration-cluster-api-go/v11
```

Requires Go 1.25+. The `/v11` suffix is the Camunda server line this SDK targets
(8.11); see [versioning](#versioning).

## Quick start

Construct a client (configuration comes from `CAMUNDA_*` environment variables)
and call an ergonomic facade method:

<!-- snippet-source: examples/readme.go | regions: QuickStart -->
```go
// Configuration is resolved from CAMUNDA_* environment variables (with ZEEBE_*
// fallbacks) and validated fail-fast at construction.
client, err := camunda.New()
if err != nil {
	return err
}

ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()

topology, err := client.GetTopology(ctx)
if err != nil {
	return err
}
fmt.Printf("Camunda 8 %s — %d broker(s), %d partition(s)\n",
	topology.GetGatewayVersion(), len(topology.GetBrokers()), topology.GetPartitionsCount())
```

For production-shaped, runnable workflows, see the
[advanced examples](examples/advanced/README.md): bounded load with adaptive
backpressure, resilient job handling, and idempotent message correlation.

## Architecture

```
OpenAPI spec ──▶ openapi-generator ──▶ client/  (generated REST client, never hand-edited)
gateway.proto ──▶ buf              ──▶ pb/      (generated gRPC stubs, never hand-edited)
                                          │
                     ergonomic runtime ───┤  config · auth · backpressure · retry ·
                     (hand-written)        │  eventual consistency · job workers
                                          ▼
                                   CamundaClient  (the facade you use)
```

Cross-cutting concerns are implemented as a composable `http.RoundTripper` chain
(`backpressure → retry → auth → base`) injected into the generated client, so the
generated code stays pure and regenerable.

- **Configuration** — resolved from `CAMUNDA_*` environment variables (with
  `ZEEBE_*` fallbacks) and overridable via functional options. Validated
  fail-fast at construction.
- **Authentication** — OAuth 2.0 client-credentials (with in-memory + on-disk
  token cache), HTTP Basic, or None.
- **Adaptive backpressure** — an AIMD concurrency limiter that reacts to broker
  backpressure (HTTP 429 / 503). `BALANCED` (default) gates;
  `LEGACY` observes only.
- **Transient retry** — exponential backoff with full jitter on 429/502/503/504
  and network errors.
- **Job workers** — a REST activate-jobs worker (`NewJobWorker`) and a gRPC
  `StreamActivatedJobs` streaming worker (`NewStreamJobWorker`). Both share one
  `JobHandler` contract: returning variables completes the job, returning a
  `*BpmnError` throws a BPMN error, returning a `*JobFailure` fails the job with
  the retries, retry back-off and variables it sets, and returning any other
  error fails the job (decrementing its retries). The streaming worker also runs a low-frequency REST
  sidecar poll (a safety net for jobs re-queued after a timeout or a brief
  reconnect); poll-activated jobs are acknowledged over REST, streamed jobs over
  gRPC. Set `WithStreamPollInterval` to tune or disable it. While polls come
  back empty the interval backs off (×1.6, ±10% jitter, up to 60 s, as in the
  Camunda Java client) while the stream is open, and resets when a poll
  activates jobs or the stream disconnects; tune or disable
  this with `WithStreamPollBackoff`.

## Configuration

Every setting is resolved from the environment and overridable with functional
options. Options take precedence over environment variables:

<!-- snippet-source: examples/readme.go | regions: Configuration -->
```go
// Functional options override the environment. Here: OAuth 2.0
// client-credentials against a SaaS cluster.
client, err := camunda.New(
	camunda.WithRestAddress("https://my-cluster.region.camunda.io"),
	camunda.WithOAuth(
		"my-client-id",
		"my-client-secret",
		"https://login.cloud.camunda.io/oauth/token",
	),
	camunda.WithOAuthAudience("zeebe.camunda.io"),
)
```

## Authentication

Four strategies are supported: OAuth 2.0 client credentials, HTTP Basic, a static
bearer token, and none. The strategy is inferred from the credentials you supply
(OAuth, then Basic, then a bearer token), or set explicitly with
`CAMUNDA_AUTH_STRATEGY=OAUTH|BASIC|BEARER|NONE`.

<!-- snippet-source: examples/readme.go | regions: Authentication -->
```go
// OAuth 2.0 client credentials. Tokens are cached in memory and on disk, and
// refreshed before expiry; concurrent refreshes are collapsed into one.
oauthClient, err := camunda.New(
	camunda.WithOAuth(
		"my-client-id",
		"my-client-secret",
		"https://login.cloud.camunda.io/oauth/token",
	),
	camunda.WithOAuthAudience("zeebe.camunda.io"),
	camunda.WithOAuthScope("camunda:read"),
	camunda.WithOAuthCacheDir("/var/cache/camunda"),
)

// HTTP Basic — typical for a Self-Managed cluster behind basic auth.
basicClient, err := camunda.New(
	camunda.WithBasicAuth("demo", "demo"),
)

// Static bearer token — e.g. a remote Nano >= 0.16.0 started with
// NANOBPM_API_TOKEN. Sent as "Authorization: Bearer <token>"; never refreshed.
bearerClient, err := camunda.New(
	camunda.WithBearerToken(os.Getenv("NANOBPM_API_TOKEN")),
)

// No authentication — a local development cluster with auth disabled.
openClient, err := camunda.New(camunda.WithNoAuth())
```

### Connecting to a remote Nano (>= 0.16.0)

Nano 0.16.0 listens on loopback only unless `NANOBPM_API_TOKEN` is set, and then
requires `Authorization: Bearer <token>` from every non-loopback peer. Use the
same token on the client side:

```sh
# server: start Nano bound to a non-loopback address with
export NANOBPM_API_TOKEN=change-me
# client
export CAMUNDA_REST_ADDRESS=http://nano.example:8080
export CAMUNDA_BEARER_TOKEN=change-me   # CAMUNDA_AUTH_STRATEGY=BEARER is inferred
```

With `BEARER` the token is sent on every REST call, the Falcon topology probe and
WebSocket upgrade, and gRPC streaming calls — also when you supply your own client
with `WithHTTPClient`. `BEARER` without a token fails at `camunda.New` with
`ErrConfig`.

The OAuth token cache is two-tier: an in-memory cache backed by an on-disk cache
(`CAMUNDA_OAUTH_CACHE_DIR`), so short-lived processes and CLI invocations reuse a
valid token instead of re-authenticating on every start. Concurrent refreshes are
collapsed into a single in-flight request.

The on-disk tier is opt-in and holds a bearer token, so it is treated as
credential storage. The directory is created mode `0700` and each entry is
written mode `0600` through a temp file renamed into place — so the mode is
reapplied on every rewrite and a concurrent reader never sees a partially written
entry. An entry found expired is deleted rather than left behind, after a
re-read confirms another process has not just published a fresh one.

Entries are also checked before they are trusted. If the cache directory is
writable by group or other, the cache is disabled rather than used: the entry
path is derived from the token URL, client id and audience, so write access to
that directory would be enough to substitute the token the SDK presents to the
cluster. An individual entry whose own mode is wider than `0600` is ignored for
the same reason — a restrictive directory does not stop someone rewriting a file
their own permissions already allow — and the refetch that follows republishes it
at `0600`.

> **Windows:** none of the above is enforced by the operating system. Go's
> permission bits are largely ignored on Windows — a file inherits the ACL of its
> parent directory, and `0700` on the directory does not restrict that ACL — so
> the group/other-writable check is skipped and the cache has no OS-enforced
> protection. Leave the on-disk cache disabled on a shared Windows host.

## Configuration reference

`CAMUNDA_*` variables are canonical; the `ZEEBE_*` names are accepted as
fallbacks for compatibility with older tooling. Functional options take
precedence over both.

### Connection

| Variable | Default | Description |
| --- | --- | --- |
| `CAMUNDA_REST_ADDRESS` / `ZEEBE_REST_ADDRESS` | `http://localhost:8080` | Orchestration Cluster REST base address. |
| `CAMUNDA_REST_ADDRESS_EXACT` | — | Use `CAMUNDA_REST_ADDRESS` exactly as provided, without appending the `/v2` suffix (for gateway/reverse-proxy fronted deployments). |
| `CAMUNDA_GRPC_ADDRESS` / `ZEEBE_GRPC_ADDRESS` | `localhost:26500` | Zeebe gRPC gateway address (`host:port`) for the streaming job worker. |
| `CAMUNDA_DEFAULT_TENANT_ID` / `CAMUNDA_TENANT_ID` | — | Default tenant id applied to operations that accept one. |
| `CAMUNDA_USER_AGENT` | — | Application identifier (e.g. `my-app/1.2`) appended after the SDK's `camunda-orchestration-sdk-go/<version>` User-Agent token on REST, OAuth and gRPC requests. Never replaces it. Also `WithUserAgent`. |

### Authentication

| Variable | Default | Description |
| --- | --- | --- |
| `CAMUNDA_AUTH_STRATEGY` | inferred | `OAUTH`, `BASIC`, `BEARER`, or `NONE`. Inferred from the supplied credentials when unset. |
| `CAMUNDA_CLIENT_ID` / `ZEEBE_CLIENT_ID` | — | OAuth 2.0 client id (client-credentials grant). |
| `CAMUNDA_CLIENT_SECRET` / `ZEEBE_CLIENT_SECRET` | — | OAuth 2.0 client secret. |
| `CAMUNDA_OAUTH_URL` / `ZEEBE_AUTHORIZATION_SERVER_URL` | — | OAuth 2.0 token endpoint URL. |
| `CAMUNDA_TOKEN_AUDIENCE` | — | OAuth token audience. |
| `CAMUNDA_TOKEN_SCOPE` | — | OAuth token scope. |
| `CAMUNDA_OAUTH_CACHE_DIR` | — | Directory for the on-disk OAuth token cache. |
| `CAMUNDA_BASIC_AUTH_USERNAME` | — | HTTP Basic authentication username. |
| `CAMUNDA_BASIC_AUTH_PASSWORD` | — | HTTP Basic authentication password. |
| `CAMUNDA_BEARER_TOKEN` | — | Static bearer token for the `BEARER` strategy (secret; redacted in config dumps). |

### Reliability

| Variable | Default | Description |
| --- | --- | --- |
| `CAMUNDA_SDK_BACKPRESSURE_PROFILE` | `BALANCED` | `BALANCED` (gates) or `LEGACY` (observe-only). |
| `CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS` | `3` | Max transient-error retry attempts. |
| `CAMUNDA_SDK_HTTP_RETRY_BASE_DELAY_MS` | `100` | Base backoff delay for retries, in milliseconds. |
| `CAMUNDA_SDK_HTTP_RETRY_MAX_DELAY_MS` | `2000` | Max backoff delay for retries, in milliseconds. |
| `CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE` | `false` | Retry initiating calls (`CreateProcessInstance`, `CreateDeployment`, `PublishMessage`, `BroadcastSignal`) answered 429 or 503, with the `CAMUNDA_SDK_HTTP_RETRY_*` backoff and budget (`CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS`, `CAMUNDA_SDK_HTTP_RETRY_BASE_DELAY_MS`, `CAMUNDA_SDK_HTTP_RETRY_MAX_DELAY_MS`). Off: the call is sent once and fails with `*camunda.BackpressureError` (`errors.Is(err, camunda.ErrBackpressure)`). Override per client with `camunda.WithRetryInitiationBackpressure`, per call with `camunda.ContextWithRetryInitiationBackpressure`. |
| `CAMUNDA_SDK_INITIATION_MAX_IN_FLIGHT` | `0` | Most initiating calls in flight at once per client; `0` turns the limiter off. A call over the cap fails with `*camunda.BackpressureError` and is never sent. |
| `CAMUNDA_SDK_INITIATION_OVERFLOW` | `FAIL_FAST` | A call over the initiation cap fails at once (`FAIL_FAST`) or waits for a slot (`BLOCK`). |
| `CAMUNDA_SDK_INITIATION_MAX_WAIT_MS` | `0` | With `BLOCK`, the longest wait for a slot, in milliseconds. |
| `CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME` | `false` | Resend an initiating call (`CreateProcessInstance`, `CreateDeployment`, `PublishMessage`, `BroadcastSignal`) after a 502 or 504, or a timeout or reset after send. Off: the call fails with `*camunda.OutcomeUnknownError` after one attempt. Any other unknown outcome (e.g. a 500) is never resent. Override per call with `camunda.ContextWithRetryUnknownOutcome`. |
| `CAMUNDA_JOB_COMMAND_RETRY_UNFENCED` | `off` | Retry of `failJob`/`throwError` sent without a job lease token after an unknown outcome: `off` or `within-lease`. See [Job commands](#job-commands-complete-fail-throw-error). |
| `CAMUNDA_JOB_COMMAND_RETRY_LEASE_MARGIN_MS` | `2000` | With `within-lease`, stop retrying this many milliseconds before the job deadline. |
| `CAMUNDA_SDK_EVENTUAL_POLL_DEFAULT_MS` | — | Default eventual-consistency poll timeout, in milliseconds. |
| `CAMUNDA_SDK_LOG_LEVEL` | `info` | `off`, `error`, `warn`, `info`, `debug`, or `trace`. |

The two `true`/`false` switches above accept `on`, `true`, `yes` or `1` (any case) as on; any other value is off.

A set, non-empty `CAMUNDA_SDK_*` or `CAMUNDA_JOB_COMMAND_*` variable whose name contains `RETRY` but is not listed above (for example CAMUNDA_SDK_RETRY_MAX_ATTEMPTS, a typo of the HTTP setting) makes `camunda.New` / `camunda.LoadConfig` fail with `camunda.ErrConfig`, so a misspelt retry setting cannot silently leave the defaults in place. Other `CAMUNDA_*` variables (for example the Java client's `CAMUNDA_CLIENT_*`) are ignored.

### Job workers

| Variable | Default | Description |
| --- | --- | --- |
| `CAMUNDA_WORKER_NAME` | hostname-derived | Default worker name. |
| `CAMUNDA_WORKER_TIMEOUT` | — | Default job activation timeout, in milliseconds. |
| `CAMUNDA_WORKER_MAX_CONCURRENT_JOBS` / `CAMUNDA_WORKER_MAX_JOBS_ACTIVE` | `32` | Default max concurrently-activated jobs per worker. |
| `CAMUNDA_WORKER_REQUEST_TIMEOUT` | — | Default activate-jobs request timeout, in milliseconds. |
| `CAMUNDA_WORKER_STARTUP_JITTER_MAX_SECONDS` | — | Max random startup delay for workers, in seconds. |

### Transport

| Variable | Default | Description |
| --- | --- | --- |
| `CAMUNDA_FALCON` | `true` | Enable the FALCON command-stream transport upgrade when the gateway advertises it. |
| `CAMUNDA_FORCE_REST` | — | Force the pure-REST path even when the gateway advertises FALCON. |
| `CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS` | `256`, grown to fit workers | Max idle (keep-alive) HTTP connections across all hosts. Setting it pins the value. |
| `CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS_PER_HOST` | `256`, grown to fit workers | Max idle (keep-alive) HTTP connections per host. Setting it pins the value. |
| `CAMUNDA_SDK_HTTP_POOL_OVERFLOW` | `FAIL_FAST` | A REST call over the transport pool's in-flight cap: `FAIL_FAST` fails it at once with `ErrTransportPoolFull`; `BLOCK` waits for a slot. |
| `CAMUNDA_SDK_HTTP_POOL_MAX_WAIT_MS` | `0` | With `BLOCK`, how long a call waits for a slot before it fails. |

The SDK never uses `http.DefaultTransport` directly: it clones it and sizes the
idle-connection pool for job-worker workloads. Go's default pool keeps only 2
idle connections per host, so a worker with many jobs in flight otherwise opens
and closes a TCP connection per call — churning sockets into `TIME_WAIT`,
exhausting ephemeral ports, and roughly halving throughput at moderate
concurrency.

The 256 default is a floor: each time you create a job worker (`NewJobWorker`
or `NewStreamJobWorker`) the SDK grows the pool so it covers the sum of all the
client's workers' `MaxConcurrentJobs` plus one activation poll per worker. For
example, 50 workers × 32 concurrent jobs raises both limits to 1,650. The pool
is resized by swapping in a resized clone of the SDK's own transport, so
in-flight requests are never disturbed. The pool never shrinks.

Explicit settings always win: a value set through
`CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS(_PER_HOST)` or `WithMaxIdleConns(PerHost)` pins
that limit and turns off automatic growth for it. A transport supplied with
`WithTransport` / `WithHTTPClient` is never resized. When pinning
`CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS_PER_HOST`, remember that
`CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS` caps the idle pool across all hosts, so raise
it too (or set `0` for no global limit).

Every REST call is admitted through the SDK's transport pool (the contract's
`transport.pool-overflow`, `transport.capacity` and `transport.reuse`). Its
in-flight cap is the per-host pool size above (grown with your workers even when
the idle pool is pinned), and the SDK's own transport opens at most that many
connections per host, so no call waits in `net/http`'s hidden queue. A call over
the cap fails at once with `ErrTransportPoolFull` (never sent), or with
`WithPoolOverflow(camunda.PoolOverflowBlock, maxWait)` waits for a slot up to
`maxWait`. A job worker's complete / fail / throw-error command that the pool
rejects is the exception (`transport.pool-rejected-command`): it was never sent,
so it is retried with the job-command backoff while the retry would still be
sent before the job's lease deadline, and only then reported. A new connection is opened only when every open one is busy;
keep-alive reuses the rest. To see where a call spent its time, pass
`camunda.ContextWithCallTimingObserver(ctx, fn)`: `fn` receives each attempt's
`Queued` (admission until the request is on the wire) and `Server` (on the wire
until the response) times. A transport supplied with `WithTransport` is still
admitted through the pool but not resized; `WithHTTPClient` bypasses it.

For full control, supply your own HTTP plumbing:

<!-- snippet-source: examples/readme.go | regions: CustomTransport -->
```go
// WithTransport replaces the base RoundTripper; the SDK's retry, backpressure
// and auth layers still apply on top of it.
client, err := camunda.New(camunda.WithTransport(&http.Transport{
	MaxIdleConns:        1024,
	MaxIdleConnsPerHost: 1024,
}))
```

<!-- snippet-source: examples/readme.go | regions: CustomHTTPClient -->
```go
// WithHTTPClient replaces the whole HTTP client; it is used as-is, so the
// SDK's retry, backpressure, auth and TLS layers are bypassed.
client, err := camunda.New(camunda.WithHTTPClient(&http.Client{
	Transport: &http.Transport{MaxIdleConnsPerHost: 1024},
	Timeout:   30 * time.Second,
}))
```

The two options are mutually exclusive — setting both fails `New` with a
configuration error.

Invalid values are rejected at construction with a configuration error rather
than being silently coerced, so a typo in a deployment manifest fails the process
at startup instead of at first request.

## TLS and mutual TLS

TLS is derived from the scheme of `CAMUNDA_REST_ADDRESS`. Mutual TLS and custom
certificate authorities — for a Self-Managed cluster behind a private CA, or one
requiring client certificates — are configured by environment variable. Inline
PEM values take precedence over the corresponding `*_PATH` file locations.

| Variable | Description |
| --- | --- |
| `CAMUNDA_MTLS_CERT` | Inline client certificate PEM. |
| `CAMUNDA_MTLS_KEY` | Inline client private key PEM. |
| `CAMUNDA_MTLS_CA` | Inline CA certificate PEM for verifying the server. |
| `CAMUNDA_MTLS_CERT_PATH` | Path to the client certificate PEM. |
| `CAMUNDA_MTLS_KEY_PATH` | Path to the client private key PEM. |
| `CAMUNDA_MTLS_CA_PATH` | Path to the CA certificate PEM. |
| `CAMUNDA_MTLS_KEY_PASSPHRASE` | Recognized but **not supported yet** — setting it fails client construction. Supply an unencrypted client key. |

The same material is applied to the REST transport, the OAuth token request,
the gRPC streaming worker and the Falcon command stream, so a single
configuration covers every connection the SDK opens.

### Key strength (CNSA 1.0)

For mTLS client keys and private CAs, use **ECDSA P-384 or RSA-3072 and up**
(CNSA 1.0). Google Chrome stops trusting chains with an ECDSA P-256 CA key from
2027-03-15, so treat P-256 as legacy. The SDK does not enforce this: it
connects to every Camunda 8 cluster whatever chain the server presents, P-256
included. When the material you configure contains an EC P-256 key or an RSA key
under 3072 bits, the client logs one warning naming the key types at
construction and carries on.

The SDK deliberately does not pin key-exchange groups, cipher suites or TLS
versions, so the hybrid post-quantum key exchange X25519MLKEM768 is negotiated
whenever the server supports it (see below).

### Post-quantum TLS

The SDK negotiates the hybrid post-quantum key exchange **X25519MLKEM768**
(ML-KEM-768 combined with X25519) by default whenever the server supports it.
It comes from Go's `crypto/tls`, which enables it by default from Go 1.24; this
module requires Go 1.26, so no extra configuration is needed. The SDK never
pins TLS key-exchange groups (`CurvePreferences`), cipher suites or a maximum
TLS version on the configurations it builds, and a test guards against that.

Requirements:

- TLS 1.3 on both sides (the hybrid exists only in TLS 1.3), and a server or
  TLS-terminating proxy that supports `X25519MLKEM768`. Otherwise the handshake
  falls back to classical X25519.
- Do not disable it with `GODEBUG=tlsmlkem=0`.

To check, connect to your endpoint with a Go 1.24+ client and inspect the
negotiated group — `tls.ConnectionState.CurveID` is `tls.X25519MLKEM768`
(Go 1.25+) — or run `openssl s_client -connect host:443 -groups X25519MLKEM768`
(OpenSSL 3.5+) and look for `Negotiated TLS1.3 group: X25519MLKEM768`.

If you supply your own client or transport (`WithHTTPClient`,
`WithTransport`), its TLS configuration is used as-is. Setting
`CurvePreferences` without `tls.X25519MLKEM768`, or `MaxVersion:
tls.VersionTLS12`, there disables the post-quantum key exchange.

## Job workers

Register a REST activate-jobs worker with `NewJobWorker`. The handler's return
value decides the job outcome:

<!-- snippet-source: examples/readme.go | regions: JobWorker -->
```go
// One JobHandler contract for both workers: returning variables completes the
// job; returning a *camunda.BpmnError throws a BPMN error; returning any other
// error fails the job (decrementing its retries).
worker := client.NewJobWorker("greet",
	func(ctx context.Context, job *camunda.Job) (map[string]any, error) {
		var in struct {
			Name string `json:"name"`
		}
		if err := job.Variables(&in); err != nil {
			return nil, err
		}
		return map[string]any{"greeting": "Hello, " + in.Name + "!"}, nil
	},
	camunda.WithMaxConcurrentJobs(10),
	camunda.WithPollInterval(500*time.Millisecond),
)

ctx, cancel := context.WithCancel(context.Background())
defer cancel()

// Run blocks until ctx is canceled, draining in-flight jobs on shutdown.
if err := worker.Run(ctx); err != nil {
	fmt.Println("worker stopped:", err)
}
```

`WithPollInterval` paces successful polls that return no jobs; a poll that
returns jobs, or a worker freeing capacity, re-polls at once. While activations
fail, the worker does not poll at that interval; the wait depends on the failure:

- Most errors, including backpressure (429, or a 503 `RESOURCE_EXHAUSTED`),
  back off by `RetryDelay` (exponential from 2s, capped at 60s, jittered,
  never below the poll interval), returning to the poll interval after the
  next successful poll.
- Authentication failures (401/403) open a client-wide auth gate shared by all
  workers: a non-jittered window of 2s, 4s, 8s… capped at 60s. The worker waits
  the longer of that window and the poll interval, and resumes early if a
  successful request clears the gate.

A poll interval of zero or less is treated as one second. This is a declared
divergence from the cross-SDK worker contract, where a zero interval re-polls
at once after an empty poll: the Go worker keeps the guard so that a zero
interval cannot spin the poll loop against an idle cluster.

For high-throughput, low-latency work, use the gRPC streaming worker
(`NewStreamJobWorker`) — a capability unique to this SDK among the Camunda
Orchestration Cluster SDKs:

<!-- snippet-source: examples/readme.go | regions: StreamWorker -->
```go
// The gRPC streaming worker activates jobs over a StreamActivatedJobs stream
// and acknowledges them over gRPC. A low-frequency REST sidecar poll backs it
// up (a safety net for jobs re-queued after a timeout or brief reconnect).
worker := client.NewStreamJobWorker("greet",
	func(ctx context.Context, job *camunda.Job) (map[string]any, error) {
		return map[string]any{"greeting": "Hello!"}, nil
	},
	camunda.WithStreamPollInterval(30*time.Second), // -1 disables the sidecar poll
)

ctx, cancel := context.WithCancel(context.Background())
defer cancel()

if err := worker.Run(ctx); err != nil {
	fmt.Println("stream worker stopped:", err)
}
```

Pass `camunda.WithStreamJobLease(true)` to activate jobs with a lease. Each job
then carries a lease token that the worker sends back when it completes, fails,
or throws — so if the job timed out and another worker picked it up, the stale
acknowledgement is rejected instead of racing the newer activation. It covers
both the gRPC stream and the REST sidecar poll. The REST worker takes the same
option as `camunda.WithJobLease(true)`. Leases are off by default (matching the
engine) and need an engine that supports them: rather than degrade to unfenced
commands, a worker that asked for a lease and is handed a job without a token
rejects the activation with `camunda.ErrLeaseNotHonored`.

A worker activates jobs for the client's default tenant, or for the tenants of
`camunda.WithWorkerTenantIDs` / `camunda.WithStreamTenantIDs`. To activate jobs
for every tenant assigned to the authenticated principal instead, pass
`camunda.WithWorkerTenantFilter(camunda.TENANTFILTERENUM_ASSIGNED)` to
`NewJobWorker`, or `camunda.WithStreamTenantFilter` with the same value to
`NewStreamJobWorker`. The FALCON command stream cannot carry this filter, so a
`NewJobWorker` worker that sets it polls over REST.

Each job stream is recycled proactively, matching the Camunda Java client.
`camunda.WithStreamMaxLifetime` (default 8 h) closes a stream and opens a new one
at once, so streams rebalance across gateways after a scale-out or restart.
`camunda.WithStreamInactivityTimeout` (default 10 min, must be less than the max
lifetime) recycles a stream that has delivered no job for that long, catching
streams that stay connected but stop delivering. Both deadlines are jittered
down by up to 10% per stream, so a fleet started together does not recycle in
lockstep; pass `0` to disable either. Jobs already received keep running and are
acknowledged normally, and each recycle is logged at debug level. Rebalancing
needs a request-level (L7) gRPC load balancer (Envoy, nginx gRPC, the SaaS
ingress): behind a plain L4 load balancer the worker reuses its HTTP/2
connection, so the new stream lands on the same gateway; use DNS or client-side
balancing there.

### Job variables are untrusted input

Job variables reach your handler through the cluster, but their **content** is
set by whoever started the process instance — a REST caller, a message
publisher, an upstream service, or an earlier task. Treat them the way you would
treat the body of an HTTP request from the internet.

What the SDK does:

- **Decodes into JSON-shaped values only.** REST-activated jobs carry the
  variables as a `map[string]any`; gRPC-streamed jobs arrive as JSON strings and
  are decoded with `encoding/json` into a `map[string]any`. No mechanism here can
  instantiate a type chosen by the payload — there is no equivalent of
  unpickling or polymorphic deserialization.
- **Fills only the type you named.** `job.Variables(&v)` re-marshals the decoded
  map and unmarshals it into the type *you* supplied. The payload selects values,
  never a type.
- **Bounds nesting.** `encoding/json` rejects input nested deeper than 10000, so a
  deeply nested payload cannot exhaust the stack. Note what that means per
  transport: on a gRPC-streamed job the decode error is swallowed and the handler
  simply sees **no variables** (an empty map), so `job.Variables(&v)` succeeds
  against nothing — check for the keys you need rather than assuming a decode
  failure will surface as an error.
- **Keeps variable *values* out of its own log records.** The worker logs job keys
  and types, never the variable map, and an undecodable frame is reported without
  its payload. One caveat: a decoding error is logged, and a Go JSON error can
  quote the offending literal — `json: cannot unmarshal number 1e100000 into Go
  value of type float64` — so a malformed value can reach the log by that route.
- **Does not share variables between jobs.** Each job gets its own `*Job` with its
  own maps before its handler goroutine starts, so concurrent handlers never
  share or mutate the same values. Reading from the map `RawVariables()` returns
  is always safe; copy it before writing rather than mutating what is returned.

What the SDK does **not** do:

- **No variable-specific size limit.** Nothing inspects how large a variable
  payload is: whatever arrives is decoded. Two unrelated limits sit nearby and
  should not be mistaken for one — the FALCON command stream caps a single
  *frame* at 16 MiB (a transport limit, and it does not apply to REST or gRPC),
  and `WithMaxConcurrentJobs` / `WithStreamMaxConcurrentJobs` cap how many
  *handlers* run at once, which bounds neither the bytes in one payload nor the
  jobs buffered before dispatch. The engine applies its own limits; the SDK adds
  none of its own. Whether it should — and what the limit would be — is an open
  question tracked in
  [#140](https://github.com/camunda/orchestration-cluster-api-go/issues/140);
  no limit is being introduced quietly.
- **No validation or sanitisation.** The SDK does not check types, ranges,
  lengths or encodings beyond what JSON decoding requires. Validate in your
  handler.
- **No interpretation.** A variable that happens to contain a path, a URL, a SQL
  fragment or a shell string is just a string to the SDK. If your handler passes
  one to a filesystem, a query, a template or a subprocess, that is your trust
  boundary to enforce.

### Job Corrections (User Task Listeners)

When a job worker handles a [user task listener](https://docs.camunda.io/docs/components/concepts/user-task-listeners/),
it can correct task properties (assignee, due date, candidate groups, etc.) by
completing the job with a job result. Write the handler as a
`camunda.JobCompletionHandler`, which returns a `camunda.JobCompletion`, and adapt
it with `camunda.CompletionHandler`:

<!-- snippet-source: examples/readme.go | regions: JobCorrections -->
```go
// A CompletionHandler returns a JobCompletion, which can carry a job result
// alongside the variables. Adapt it for NewJobWorker or NewStreamJobWorker.
worker := client.NewJobWorker("io.camunda:userTaskListener",
	camunda.CompletionHandler(func(ctx context.Context, job *camunda.Job) (camunda.JobCompletion, error) {
		corrections := camunda.NewJobResultCorrections()
		corrections.SetAssignee("corrected-user")
		corrections.SetPriority(80)
		corrections.ClearFollowUpDate() // sent as "": removes the follow-up date
		return camunda.JobCompletion{Result: camunda.CorrectUserTask(*corrections)}, nil
	}),
	camunda.WithMaxConcurrentJobs(5),
)
```

To deny a task completion (reject the work):

<!-- snippet-source: examples/readme.go | regions: JobCorrectionsDenial -->
```go
return camunda.JobCompletion{
	Result: camunda.DenyUserTask("Insufficient documentation"),
}, nil
```

| Correctable attribute | Setter on `JobResultCorrections` | Clear value |
|---|---|---|
| `assignee` | `SetAssignee(string)` | Empty string `""` |
| `dueDate` | `SetDueDate(time.Time)` | `ClearDueDate()` (sent as `""`) |
| `followUpDate` | `SetFollowUpDate(time.Time)` | `ClearFollowUpDate()` (sent as `""`) |
| `candidateUsers` | `SetCandidateUsers([]string)` | Empty slice `[]string{}` |
| `candidateGroups` | `SetCandidateGroups([]string)` | Empty slice `[]string{}` |
| `priority` | `SetPriority(int32)` (0–100) | — |

Leaving an attribute unset (or setting it to `nil` with its `Set…Nil` method)
preserves the persisted value. For the two dates, the last of `Set…`, `Set…Nil`,
`Unset…` and `Clear…` wins. The clear lives on the `JobResultCorrections` model, so
it also applies when you build a `JobCompletionRequest` for `client.CompleteJob`
yourself.

### Ad-hoc sub-process results

The job of an [ad-hoc sub-process](https://docs.camunda.io/docs/components/modeler/bpmn/ad-hoc-subprocesses/)
completes with a result that names the inner elements to activate next and
whether the sub-process is done:

<!-- snippet-source: examples/readme.go | regions: AdHocSubProcessResult -->
```go
// The job of an ad-hoc sub-process decides which inner elements to activate
// next, and whether the sub-process is done.
worker := client.NewJobWorker("plan-next-steps",
	camunda.CompletionHandler(func(ctx context.Context, job *camunda.Job) (camunda.JobCompletion, error) {
		result := camunda.NewJobResultAdHocSubProcess()
		result.SetActivateElements([]camunda.JobResultActivateElement{
			camunda.ActivateAdHocElement("review_document", map[string]any{"reviewer": "alice"}),
			camunda.ActivateAdHocElement("notify_customer", nil),
		})
		result.SetIsCompletionConditionFulfilled(false)
		result.SetIsCancelRemainingInstances(false)
		return camunda.JobCompletion{
			Variables: map[string]any{"planned": true},
			Result:    camunda.AdHocSubProcessJobResult(*result),
		}, nil
	}),
)
```

The worker sets the result's `type` discriminator (`userTask` or
`adHocSubProcess`) from the variant you populate, so a result built directly from
the generated `JobResult` union is sent correctly too. A result with no variant —
or both — fails the job rather than completing it without the result. Job results
work with both workers: the gRPC streaming worker sends them on `CompleteJob`, and
the REST worker on `POST /jobs/{jobKey}/completion`.

The FALCON command stream (used by `NewJobWorker` when a nanobpmn gateway
advertises it) cannot carry a job result: its completion frame has no result
field. On FALCON, a handler that returns a result fails the job with a message
saying so, rather than completing it without the result — which would, for
example, approve a task the listener denied. To use job results against such a
gateway, set `CAMUNDA_FORCE_REST=true` (or `camunda.WithForceREST(true)`) so the
worker polls over REST.

### Failing a job with retries, back-off and variables

Any error a handler returns fails the job with its message and the job's retries
decremented by one. To control the failure, return a `*camunda.JobFailure`
(it may also be wrapped). It carries every field of `JobFailRequest` except the
lease token, which the SDK sends. The FALCON command stream's failJob frame has
no variables field (https://github.com/nanobpm/nano-bpm/issues/2614), so on
FALCON a failure with `Variables` is sent over REST instead, with every field:

<!-- snippet-source: examples/readme.go | regions: JobFailure -->
```go
retries := int32(0)
return nil, &camunda.JobFailure{
	Message:      "payment service rejected the card",
	Retries:      &retries,         // nil: decrement the job's retries
	RetryBackOff: 30 * time.Second, // sent in milliseconds
	Variables:    map[string]any{"declined": true},
	Cause:        err, // returned by Unwrap
}
```

`FailActivatedJob` accepts a `*JobFailure` cause the same way. A `*BpmnError`
likewise carries every `JobErrorRequest` field (`Code`, `Message`, `Variables`).

### Completing a job with a business id

`JobCompletion.BusinessID` assigns a business id to the job's root process
instance as part of the completion (`JobCompletionRequest.businessId`). Return it
from a `CompletionHandler`, or pass a whole `JobCompletion` to
`CompleteActivatedJobWith` when you hold the `*Job`. All three transports (REST,
gRPC streaming and FALCON) send it, as they do the `JobFailure` fields
(on FALCON, a failure with `Variables` goes over REST, see above).

### Panicking handlers

A handler runs on its own goroutine, and in Go an unrecovered panic on *any*
goroutine terminates the whole process. The workers therefore recover a panicking
handler and **fail the job** with it, on every transport (REST polling, the
FALCON command stream, the gRPC stream, and the gRPC worker's REST sidecar poll):

- The job is failed exactly as it would be for a returned error, so its retries
  decrement and the engine schedules a retry instead of leaving the job to sit
  until its activation timeout expires.
- Exception: if the handler already sent a terminal command for its job that may
  have been applied (see "Job command retries" below), no automatic `failJob` is
  sent, so none of these cluster-side effects occur; the panic is still written
  to the SDK error log.
- The recovered panic is observable through the SDK log and (unless the exception
  above applies) through the failed job and its incident on the cluster. It is **not** returned to your code:
  the worker consumes the resulting `camunda.ErrHandlerPanic` internally and
  `Run` does not return per-job handler errors, so `errors.Is` cannot be used
  to detect it from application code.
- The panic value and a stack trace are written to the SDK log at **error**
  level — the same detail the runtime would have printed to stderr as the process
  died.
- The panic value is **not** sent to the cluster. The failure message the engine
  stores on the incident says only that the handler panicked, because that
  message is durable and widely visible, and a panic value can carry job-variable
  content.

This is a deliberate choice rather than a silent one: a panic is a bug in the
handler, but losing the host application (and every other job it was running) is
a disproportionate consequence. If your handler must not be recovered — if a
panic indicates corrupted process state that should stop the program — detect
that in the handler and terminate the process explicitly rather than relying on
the panic to propagate. There is deliberately no option to turn recovery off;
adding one would be a design decision for the SDK team.

## Deploying and starting processes

The facade exposes request bodies as first-class parameters; the `Raw()` escape
hatch covers anything the facade doesn't (such as multipart resource upload):

<!-- snippet-source: examples/readme.go | regions: DeployAndStart -->
```go
// Deploy a BPMN process. Multipart resource upload goes through the Raw()
// generated client (the escape hatch for anything the facade doesn't cover).
f, err := os.Open("greet.bpmn")
if err != nil {
	return err
}
defer func() { _ = f.Close() }()

if _, _, err := client.Raw().ResourceAPI.CreateDeployment(ctx).
	Resources([]*os.File{f}).
	Execute(); err != nil {
	return err
}

// Start an instance by process id. The request body is a first-class facade
// parameter — no Raw() needed.
byID := camunda.NewProcessInstanceCreationInstructionById(camunda.ProcessDefinitionId("demo-process"))
byID.SetVariables(map[string]any{"name": "Camunda"})
instruction := camunda.ProcessInstanceCreationInstructionByIdAsProcessInstanceCreationInstruction(byID)

instance, err := client.CreateProcessInstance(ctx, instruction)
if err != nil {
	return err
}
fmt.Printf("started process instance %v\n", instance.GetProcessInstanceKey())
```

## Backpressure

A Camunda broker sheds load by rejecting commands (HTTP 429 / 503,
`RESOURCE_EXHAUSTED`). Rather than surfacing those to your code as a wall of
errors, the SDK gates outbound requests (except initiating calls and job
commands, which bypass the gate) through an AIMD concurrency limiter —
the same additive-increase/multiplicative-decrease shape TCP uses. Throughput
rises while the cluster is healthy and backs off the moment it pushes back, so a
burst queues client-side instead of being shed:

<!-- snippet-source: examples/readme.go | regions: Backpressure -->
```go
// BALANCED (the default) gates outbound requests through an AIMD concurrency
// limiter that reacts to broker backpressure (HTTP 429/503). LEGACY observes
// and reports, but never gates — use it to compare against older SDKs.
client, err := camunda.New(
	camunda.WithBackpressureProfile(camunda.ProfileLegacy),
)
```

`BALANCED` is the default and is what you want in production. `LEGACY` keeps the
controller's observability but never gates, which is useful when comparing
behavior against an older SDK or when an external system already governs
concurrency.

## Transient retry

Retries are layered *below* backpressure in the `http.RoundTripper` chain, so a
retried request is still subject to the concurrency limiter and cannot amplify a
load spike:

<!-- snippet-source: examples/readme.go | regions: TransientRetry -->
```go
// Transient failures (429, 502, 503, 504 and network errors) are retried with
// exponential backoff and full jitter. Non-transient 4xx are never retried, nor is a
// 504 that reports a probe as over (WORKER_DID_NOT_ANSWER, SECRET_RESOLUTION_TIMEOUT).
client, err := camunda.New(
	camunda.WithRetry(camunda.RetryConfig{
		MaxAttempts: 5,
		BaseDelay:   100 * time.Millisecond,
		MaxDelay:    5 * time.Second,
	}),
)
```

Only transient failures are retried. A `400`, `403`, or `404` is returned to you
immediately — retrying a request the server has definitively rejected wastes time
and hides the real error.

### Initiating calls on 429 / 503 (fail fast)

Initiating calls — `CreateProcessInstance`, `CreateDeployment` (deployResource),
`PublishMessage` and `BroadcastSignal` — **fail fast** on backpressure by default:
a `429` or `503` answer is not retried. The call is sent once and returns a
`*camunda.BackpressureError` (`errors.Is(err, camunda.ErrBackpressure)`), distinct
from a terminal `*camunda.APIError` and from `*camunda.OutcomeUnknownError`. The
server did not apply the request, so the application decides whether to slow
down, shed or retry: the SDK keeps no hidden queue on the producer path.

To have the SDK retry them with the normal retry backoff and budget, opt in with
`CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE=true` (backoff and budget from
`CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS`, `CAMUNDA_SDK_HTTP_RETRY_BASE_DELAY_MS` and
`CAMUNDA_SDK_HTTP_RETRY_MAX_DELAY_MS`), `camunda.WithRetryInitiationBackpressure(true)`
per client, or `camunda.ContextWithRetryInitiationBackpressure(ctx, true)` per call
(the per-call override wins). When the budget is spent the call still returns a
`*camunda.BackpressureError`. Other calls, job commands and the unknown-outcome
rule for initiating calls are unchanged.

### Job commands (complete, fail, throw error)

Job commands are **not idempotent**: if a command was applied but its response
was lost, a retry gets `404 Job not found`. Whether a retry is safe depends on
whether the command is **fenced by a job lease token**.

Jobs activated with `withLease` (`WithJobLease(true)` / `WithStreamJobLease(true)`)
carry a lease token, and the SDK sends it on complete, fail and throw-error. The
engine (8.10+) applies a command bearing the current token, rejects one bearing a
stale token with `409` (the job was re-activated), and rejects a command without a
token on a leased job. A token therefore makes a retried command safe: if the first
attempt landed, the retry gets `404` or `409` and cannot act on another worker's
activation. When you hold the `*Job`, use `CompleteActivatedJob`,
`FailActivatedJob` and `ThrowActivatedJobError` so the token is sent; with the
generated `CompleteJob` / `FailJob` / `ThrowJobError` set `JobLeaseToken` in the
request body yourself.

Failures fall into two classes:

- **not-applied**: `429`, `503`, or a connection failure before the request was
  sent (connect refused, DNS, TLS handshake). Always retried.
- **unknown**: `502`, `504`, a read timeout, or a connection reset after the
  request was sent. The command may have been applied. Any other `5xx`
  except `503` (e.g. `500`) also counts as unknown and is treated the same way,
  whatever the transport.
  A response whose body cannot be read (truncated or reset), whatever its
  status, is unknown too: the error is returned as a `*camunda.ResponseBodyError`
  (which also matches `*camunda.APIError` for its status) and is attributed to the
  command, never to the handler, so it neither fails the job nor uses up its
  retries.

**A job delivered over FALCON** has a stricter rule: the command that settles it
is retried only after a not-applied failure. An unknown outcome is final: the
worker logs one warning, frees the slot and never resends the command, on any
transport, leased or not. The command is sent once over the stream; if it was not
sent, or was answered `429` or `503`, it goes to REST and is retried there.

> **Behaviour change (11.0.0-alpha):** earlier versions resent a FALCON job's
> `completeJob`, and a leased `failJob` / `throwError`, after an unknown outcome
> (https://github.com/camunda/orchestration-cluster-api-go/issues/479).

Every other job command, whether the REST or gRPC worker sends it or you do,
follows this table:

| Command | Lease token present | No lease token |
| --- | --- | --- |
| `completeJob` | Retry not-applied and unknown | Retry not-applied and unknown |
| `failJob` | Retry not-applied and unknown | Retry not-applied only (default); unknown per the switch below |
| `throwError` | Retry not-applied and unknown | Same as `failJob` |

`completeJob` is always safe to retry: the handler's side effects are done and the
completion only reports them. If a retry lands after another worker re-activated
the job, that worker gets `404` on its own completion — ordinary at-least-once
behaviour. An unfenced `failJob`/`throwError` is different: once the lease has
expired, a late retry could fail or error-throw another worker's activation.

Retries use the transient retry policy above (attempt limit and jittered backoff).
Their outcome:

- `404` on a retry: the first attempt landed or the job is gone. Treated as done
  (logged at debug); not an error.
- `409` on a retry of a leased command: the job was re-activated. Treated as
  superseded (logged at info); not an error.
- Retries exhausted after an unknown outcome: one warning, "job <key>: <command>
  outcome unknown after N attempts; the job will time out and be re-activated".
  No `failJob` is sent — the engine is unreachable, so it would fail the same way.

An error from a job command (including its retries) is never turned into a
`failJob` for that job. `failJob` is sent only for errors returned by the handler.
When the handler itself sent a terminal command for its job (`complete`, `fail`
or `throwError`) that may have been applied (it succeeded, or its outcome is
unknown), the worker sends no second terminal command, whatever the handler
returns: no automatic complete when it returns normally, and no automatic
`failJob` / `throwError` when it returns an error or panics. The worker consults
the per-activation command ledger before every automatic command and logs the
skip at debug level.

The `*ActivatedJob` helpers (`CompleteActivatedJob`, `FailActivatedJob`,
`ThrowActivatedJobError`) always record their command in the job's ledger,
whatever context they are called with (`context.Background()` included) and
whatever HTTP client the SDK uses. Only a recorded terminal command suppresses
the automatic one: an unrelated handler error (or panic) with no recorded
command that may have been applied still triggers the automatic `failJob`. The
generated `CompleteJob` / `FailJob` / `ThrowJobError` are recorded only when sent
with the handler's context (or one derived from it) through the SDK's transport
chain; a fresh context or a client built with `WithHTTPClient` bypasses the
ledger, so prefer the helpers. To customise HTTP, use `WithTransport`, which
keeps the SDK chain.

> **Behaviour change (11.0.0-alpha):** earlier versions sent the automatic
> `failJob` when a handler panicked after sending its own terminal command. The
> rule is the same across all Camunda SDKs
> (https://github.com/camunda/orchestration-cluster-api-go/issues/262).

An activation gets **at most one terminal command**. A handler command sent with
the handler's context is refused with `camunda.ErrTerminalCommandRefused`, and
nothing is sent, when an earlier one for the same job may have been applied, when
another is still in flight, or after the handler has returned. A command still in
flight when the handler returns decides the job, so the worker sends nothing.
Commands sent with a context not derived from the handler's are not tracked.

Each worker resolves its job-command retry configuration once, when it is built,
into a value it owns. Later changes to the client's `Config()` or to a shared
option value do not reach it.

**Handlers must be idempotent.** When a job command's outcome stays unknown, the
job times out and is activated again, so the handler runs again. This is already
the case under at-least-once delivery.

#### Unfenced `failJob` / `throwError` after an unknown outcome

`WithJobCommandRetry(camunda.JobCommandRetryConfig{...})` (client),
`CAMUNDA_JOB_COMMAND_RETRY_UNFENCED` / `CAMUNDA_JOB_COMMAND_RETRY_LEASE_MARGIN_MS`
(environment), and `WithWorkerJobCommandRetry` / `WithStreamJobCommandRetry` (per
worker) set `UnfencedFailAndError` (it does not lift the FALCON rule above):

- `off` (default, `camunda.UnfencedRetryOff`): never retry them after an unknown
  outcome.
- `within-lease` (`camunda.UnfencedRetryWithinLease`): retry them only while this
  worker can still hold the job, stopping at the job deadline minus `LeaseMargin`
  (default 2 s). In this mode every retry of such a command, including a retry
  after a not-applied failure, stops at that point.

The trade-off: before the deadline no other worker can hold the job, so a retry
that lands only makes the job available again sooner (fail) or takes the error
path the handler chose (throw error) instead of waiting out the timeout. After the
deadline the job may belong to another worker, so retries stop there; the margin
covers clock skew and request latency. `within-lease` buys faster recovery at the
cost of trusting the local clock against the job deadline.

A retry after an unknown outcome is also sent only while no newer activation of
the same job is known to this client: once one of its workers has activated the
job again, the old activation's lost `failJob`/`throwError` is not retried.

**Unfenced mode cannot guarantee exclusive ownership.** The deadline cutoff and
the newer-activation check only use what this client knows: another client or
process may already hold the job (for example after clock skew larger than the
margin, or an early timeout), and a retry can then fail or error-throw that
activation. Activate with a job lease token (`withLease`) when a command must
never act on another worker's activation.

Precedence: per-worker option, then client option, then environment, then `off`.
The client copies the setting when it is built, and each worker resolves its own
copy when it is created; changing the `*Config` afterwards affects neither.
Camunda 8 jobs activated without `withLease` are unfenced, so with the default
their `failJob` behaviour is unchanged.

The gRPC streaming worker applies the same rule to its gRPC commands
(`RESOURCE_EXHAUSTED` → not applied; `DEADLINE_EXCEEDED` / `UNAVAILABLE` /
`UNKNOWN` / `INTERNAL` → unknown; `NOT_FOUND` and, on a leased command,
`FAILED_PRECONDITION` on a retry → done). Other operations keep the transient
retry policy above.

## Eventual consistency

Reads are served from the cluster's secondary storage and are eventually
consistent. `Poll` retries a read (by default while it returns 404) until the
entity is visible or a timeout elapses:

<!-- snippet-source: examples/readme.go | regions: EventualConsistency -->
```go
// Reads are eventually consistent: a just-created entity may briefly 404.
// Poll retries 404s until the entity is visible or the timeout elapses.
key := camunda.MustProcessInstanceKey("2251799813685249")

instance, err := camunda.Poll(ctx, func(ctx context.Context) (*camunda.ProcessInstanceResult, error) {
	return client.GetProcessInstance(ctx, key)
}, camunda.WithPollTimeout(10*time.Second))
if err != nil {
	return err
}
fmt.Printf("instance state: %v\n", instance.GetState())
```

## Clocks

Retry backoff, the backpressure gate, token refresh, job-worker polling and
consistency polling all resolve through an injected clock rather than the `time`
package, so a test can control cadence instead of waiting for it.

Two places deliberately stay on real time, each marked with a `//nolint:forbidigo`
naming the reason: `LiveClock` itself, which is the adapter onto the `time` package,
and `internal/falcon`, whose timers are mostly I/O bounds — read-idle detection and
create-ack budgets — that would misfire if bound to engine time.

| Clock | Use |
| --- | --- |
| `LiveClock` | real time; the default when nothing is injected |
| your own `Clock` | tests; return whatever `Now` you like and make `Sleep` return immediately |
| `EngineClock` | drives the Camunda engine's clock and the SDK's together |

A local test clock makes the *SDK* wait instantly, but the engine carries on in real
time — so a process that only completes once a BPMN timer fires still takes as long as
the timer says. `EngineClock` is for that case.

### Waiting inside a handler

A `Job` carries its worker's clock, so a handler that needs to wait can do it on the
same clock as everything else:

<!-- snippet-source: examples/readme.go | regions: HandlerWait -->
```go
worker := client.NewJobWorker("payment", func(ctx context.Context, job *camunda.Job) (map[string]any, error) {
	// Short coordination only -- a business wait belongs in the process as a
	// BPMN timer event.
	if err := job.Clock().Sleep(ctx, 500*time.Millisecond); err != nil {
		return nil, err
	}
	return map[string]any{"paid": true}, nil
})
```

Keep those waits short — spacing a retry, letting a resource settle. **A long or
business wait belongs in the process as a BPMN timer event, not in a handler.** A
handler that sleeps for minutes holds a worker slot for the duration, risks the job
timeout expiring underneath it, and hides the delay from the process model, where it
would otherwise be visible and changeable without a redeploy.

### Driving the engine's clock

`EngineClock` pins the engine's clock instead of passing time locally:

<!-- snippet-source: examples/readme.go | regions: EngineClock -->
```go
// The control client issues the pin requests and keeps real time itself.
control, err := camunda.New(camunda.WithRestAddress(addr))
if err != nil {
	return err
}
clock := camunda.NewEngineClock(control)

// Anything this client waits on now advances the engine instead of real time.
client, err := camunda.New(camunda.WithRestAddress(addr), camunda.WithClock(clock))
if err != nil {
	return err
}
```

A wait now moves the engine forward and reports the new instant, so the SDK and the
engine agree on what time it is. Waits that overlap — those that read the clock before
any of them lands — settle at a single instant rather than summing; a wait that begins
after an earlier one has landed reads the new time and composes from it. `PinTo` and
`Reset` are available directly for tests that need to move the engine without waiting.

Clock pinning is an alpha engine endpoint, intended for tests rather than production
clusters. Pass the control client the pin requests should travel on: it keeps real
time, so the requests themselves are unaffected by the pinning.

### Writing your own

`Clock` is a public interface (`Now`, `Sleep`, `After`); implement it and pass it to
`camunda.WithClock`. `ClockController` is the engine-side half, if you want
`EngineClock` to drive something other than a `CamundaClient`.

Ambient time is banned in the runtime by `.golangci.yml` — `time.Now`, `time.Sleep`,
`time.NewTimer` and friends — so cadence cannot quietly drift back onto real time.

## Reproducible jitter

Retry backoff, worker startup delay (`CAMUNDA_WORKER_STARTUP_JITTER_MAX_SECONDS`) and
FALCON endpoint selection draw from an injected `Random` rather than `math/rand`. The
default, `LiveRandom`, is the process-wide generator. A `SeededRandom` replays the same
sequence for the same seed, so a test can assert the exact delays the SDK schedules
instead of a range:

<!-- snippet-source: examples/readme.go | regions: ReproducibleJitter -->
```go
// Seeds from CAMUNDA_TEST_SEED when it is set, otherwise from a fresh seed.
random, err := camunda.SeededRandomFromEnv()
if err != nil {
	return err
}
// Log the source: it names the seed and how to replay this run.
fmt.Println(random) // SeededRandom(seed=...; replay with CAMUNDA_TEST_SEED=...)

client, err := camunda.New(camunda.WithRandom(random))
```

The seeded generator is specified across the Camunda SDKs, so one seed produces the
same draws in every language. A worker draws its startup delay when it is built, not
when `Run` starts, so the delays follow construction order however the goroutines are
scheduled.

`math/rand` is banned in the runtime by `.golangci.yml`, alongside ambient time.

## Semantic keys

Identifier types (`JobKey`, `ProcessInstanceKey`, …) are validated named string
types rather than bare strings:

<!-- snippet-source: examples/readme.go | regions: SemanticKeys -->
```go
// Semantic key types validate their format at construction.
key, err := camunda.NewJobKey("2251799813685424") // validates pattern & length
if err != nil {
	return err
}
fmt.Println(key.String())

// Side-load a key you already trust, without validation:
loose := camunda.MustJobKey("2251799813685424")
_ = loose
```

## Error handling

A server-side 4xx/5xx surfaces as a typed `*APIError` carrying the HTTP status
and response body; anything else is a transport-level error:

<!-- snippet-source: examples/readme.go | regions: ErrorHandling -->
```go
_, err := client.GetTopology(ctx)
var apiErr *camunda.APIError
if errors.As(err, &apiErr) {
	// The server returned a 4xx/5xx — inspect the status and response body.
	fmt.Printf("API error: HTTP %d — %s\n", apiErr.Status, apiErr.Body)
} else if err != nil {
	// Transport-level failure (DNS, TLS, connection refused, ...).
	fmt.Println("request failed:", err)
}
```

Two helpers cover the common classifications without unwrapping by hand:

<!-- snippet-source: examples/readme.go | regions: ErrorClassification -->
```go
key := camunda.MustProcessInstanceKey("2251799813685249")

_, err := client.GetProcessInstance(ctx, key)

// IsNotFound is the idiomatic 404 check — the common case when reading an
// entity that has not yet propagated to secondary storage.
if camunda.IsNotFound(err) {
	fmt.Println("not visible yet")
	return nil
}

// StatusCode reports the HTTP status for any server-side error, and
// ok == false for transport-level failures.
if status, ok := camunda.StatusCode(err); ok {
	fmt.Printf("server rejected the request: HTTP %d\n", status)
}
```

Errors are values throughout: use `errors.Is` for sentinels and `errors.As` for
typed errors. A function that cannot honour its contract returns an error rather
than a zero value or a best-guess default.

## Logging

The SDK logs through a level-gated internal logger, off by default at anything
above `info`:

<!-- snippet-source: examples/readme.go | regions: Logging -->
```go
// Levels: LogOff, LogError, LogWarn, LogInfo (default), LogDebug, LogTrace.
// LogDebug reports auth-token refreshes, retries, and backpressure decisions;
// LogTrace adds per-request detail. Credentials are never logged.
client, err := camunda.New(camunda.WithLogLevel(camunda.LogDebug))
```

Set `CAMUNDA_SDK_LOG_LEVEL=debug` to get the same effect without a code change —
useful when diagnosing an authentication or backpressure problem in a deployed
service. Secrets (client secrets, passwords, bearer tokens, TLS key material) are
never written to the log at any level.

## The full API surface

`CamundaClient` exposes one ergonomic method per operation in the OpenAPI
specification, generated from the same spec as the low-level client so the two
can never diverge. Each facade method flattens the generated builder into
first-class parameters and returns the deserialized result.

Every request, response, key and enum type is available from the `camunda`
package, so one import covers normal use. Only the raw HTTP-client machinery —
the client `Raw()` returns, its configuration, and its error type — stays in the
generated `github.com/camunda/orchestration-cluster-api-go/v11/client` package.

When you need something the facade deliberately does not model — multipart
uploads, unusual query-parameter combinations, or the raw `*http.Response` —
`Raw()` hands you the generated client directly:

<!-- snippet-source: examples/readme.go | regions: RawEscapeHatch -->
```go
// Raw() exposes the generated client: every operation, with the full builder
// surface. Use it for anything the facade does not cover, and for access to
// the raw *http.Response.
result, resp, err := client.Raw().ProcessDefinitionAPI.
	SearchProcessDefinitions(ctx).
	Execute()
if err != nil {
	return err
}
fmt.Printf("HTTP %d — %d process definition(s)\n", resp.StatusCode, len(result.GetItems()))
```

Requests made through `Raw()` still traverse the full runtime — backpressure,
retry, and authentication all apply, because those are `http.RoundTripper` layers
on the transport rather than facade-level wrappers.

Full API documentation is published on
[pkg.go.dev](https://pkg.go.dev/github.com/camunda/orchestration-cluster-api-go/v11).

<!-- docs:cut:start -->

## Regenerating the client

`client/`, `pb/`, `facade_generated.go` and `reexport_generated.go` are generated.
Never hand-edit them — change the generator instead, under `scripts/hooks/`
(post-processing) or `cmd/facadegen/` (the facade and re-export generator).

```sh
make bundle        # refresh the OpenAPI bundle from upstream, then regenerate
make fetch-proto   # refresh gateway.proto from upstream
make generate      # regenerate from the committed inputs (what CI and releases do)
make check         # full local gate: fmt, vet, build, test, examples, snippet sync
```

When a change modifies the generator *and* its output, commit them separately —
the generator change first, the regenerated output second. See
[AGENTS.md](./AGENTS.md) for the full contributor workflow.

All README examples are compiled from [`examples/readme.go`](./examples/readme.go)
by `make sync-readme`, so they cannot drift from the real API. Edit the region in
the Go source, run `make sync-readme`, and commit both files — never edit a fenced
code block in this README by hand.

## Documentation site

The guide sections of this README and a `go/doc`-derived API reference are
rendered into Docusaurus markdown for https://docs.camunda.io:

```sh
make docs-json    # cmd/docgen -> docs-json/*.json
make docs-md      # docs-json + README -> docs-md/
```

Content between `<!-- docs:cut:start -->` and `<!-- docs:cut:end -->` markers is
maintainer-only and is excluded from the published pages. Both output
directories are generated and gitignored; a scheduled workflow in `camunda-docs`
runs `make docs-md` and opens the update PR.

<!-- docs:cut:end -->

## Versioning

The SDK major version tracks the Camunda server minor version: use the SDK line
that matches your server. Go requires majors ≥ 2 to carry a `/vN` module-path
suffix, so the import path names the server line:

| Camunda server        | Module path suffix | Branch      |
| --------------------- | ------------------ | ----------- |
| 8.10                  | `/v10`             | `stable/10` |
| 8.11 (in development) | `/v11`             | `main`      |

Moving to a new server minor means changing the import path. Releases before
v10 (`v0.x`) used the module path without a suffix.

## License

Apache-2.0. See [LICENSE](./LICENSE).
