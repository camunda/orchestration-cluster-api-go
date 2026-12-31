package camunda

import (
	"net/http"
	"time"
)

// Option configures a Config. Options are applied after environment resolution
// and therefore take precedence over environment variables.
type Option func(*Config)

// WithRestAddress sets the Orchestration Cluster REST base address.
func WithRestAddress(addr string) Option {
	return func(c *Config) { c.RestAddress = normalizeRestAddress(addr) }
}

// WithExactRestAddress controls whether the SDK uses RestAddress exactly as
// provided. When exact is true, the automatic /v2 suffix is not appended — the
// address is used verbatim. This is intended for deployments behind an API
// gateway / reverse proxy whose base path does not follow the .../v2 convention.
// It maps to the CAMUNDA_REST_ADDRESS_EXACT environment variable.
func WithExactRestAddress(exact bool) Option {
	return func(c *Config) { c.ExactRestAddress = exact }
}

// WithGrpcAddress sets the Zeebe gRPC gateway address (host:port) used by the
// gRPC streaming job worker.
func WithGrpcAddress(addr string) Option {
	return func(c *Config) { c.GrpcAddress = addr }
}

// WithOAuth selects the OAuth 2.0 client-credentials strategy with the given
// client id, secret, and token endpoint URL.
func WithOAuth(clientID, clientSecret, tokenURL string) Option {
	return func(c *Config) {
		c.AuthStrategy = AuthOAuth
		c.ClientID = clientID
		c.ClientSecret = clientSecret
		c.OAuthURL = tokenURL
	}
}

// WithOAuthAudience sets the OAuth token audience.
func WithOAuthAudience(audience string) Option {
	return func(c *Config) { c.TokenAudience = audience }
}

// WithOAuthScope sets the OAuth token scope.
func WithOAuthScope(scope string) Option {
	return func(c *Config) { c.OAuthScope = scope }
}

// WithOAuthCacheDir enables the on-disk OAuth token cache at dir.
//
// The cache holds a bearer token. dir is created mode 0700, entries are written
// mode 0600 via an atomic rename, an expired entry is removed, and the cache is
// disabled entirely when dir is writable by group or other. On Windows none of
// that is enforced by the operating system — permission bits are largely ignored
// there and a file inherits its directory's ACL — so do not enable the cache on
// a shared Windows host. See the internal/auth package documentation for detail.
func WithOAuthCacheDir(dir string) Option {
	return func(c *Config) { c.OAuthCacheDir = dir }
}

// WithBasicAuth selects HTTP Basic authentication with the given credentials.
func WithBasicAuth(username, password string) Option {
	return func(c *Config) {
		c.AuthStrategy = AuthBasic
		c.BasicAuthUsername = username
		c.BasicAuthPassword = password
	}
}

// WithBearerToken selects the static bearer-token strategy: every request (REST,
// the Falcon topology probe and WebSocket upgrade, and gRPC streaming) carries
// "Authorization: Bearer <token>". The token is never refreshed. Unlike the other
// strategies it is also applied on top of a [WithHTTPClient] client.
func WithBearerToken(token string) Option {
	return func(c *Config) {
		c.AuthStrategy = AuthBearer
		c.BearerToken = token
	}
}

// WithNoAuth selects the no-authentication strategy (e.g. local development).
func WithNoAuth() Option {
	return func(c *Config) { c.AuthStrategy = AuthNone }
}

// WithUserAgent names the calling application (e.g. "my-app/1.2"). The value is
// appended after the SDK's camunda-orchestration-sdk-go/<version> token in the
// User-Agent of every REST, OAuth and gRPC request; it never replaces it.
func WithUserAgent(ua string) Option {
	return func(c *Config) { c.UserAgent = ua }
}

// WithBackpressureProfile sets the adaptive backpressure profile.
func WithBackpressureProfile(p BackpressureProfile) Option {
	return func(c *Config) { c.BackpressureProfile = p }
}

// WithLogLevel sets the SDK log level.
func WithLogLevel(l LogLevel) Option {
	return func(c *Config) { c.LogLevel = l }
}

// WithRetry sets the transient-error retry policy.
func WithRetry(rc RetryConfig) Option {
	return func(c *Config) { c.Retry = rc }
}

// WithRetryInitiationBackpressure sets the client-wide
// retryInitiationBackpressure setting, overriding
// CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE. When on, an initiating call
// (CreateProcessInstance, CreateDeployment, PublishMessage, BroadcastSignal)
// answered 429 or 503 is retried with the Retry backoff and budget; a spent
// budget still returns a *BackpressureError. Off by default: the call is sent
// once. ContextWithRetryInitiationBackpressure overrides it per call.
func WithRetryInitiationBackpressure(on bool) Option {
	return func(c *Config) { c.RetryInitiationBackpressure = on }
}

// WithRetryUnknownOutcome sets the client-wide retryUnknownOutcome setting,
// overriding CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME. When on, an initiating call is
// resent after a 502 or 504, or a timeout or reset after send, within the retry
// budget; it may then be applied twice (for example a duplicate process
// instance). Off by default. ContextWithRetryUnknownOutcome overrides it per call.
func WithRetryUnknownOutcome(on bool) Option {
	return func(c *Config) { c.RetryUnknownOutcome = on }
}

// WithJobCommandRetry sets the client-wide job-command retry configuration,
// overriding CAMUNDA_JOB_COMMAND_RETRY_UNFENCED and
// CAMUNDA_JOB_COMMAND_RETRY_LEASE_MARGIN_MS. An empty mode means
// UnfencedRetryOff; a zero LeaseMargin keeps the resolved margin. A job worker
// can override it with WithWorkerJobCommandRetry / WithStreamJobCommandRetry.
func WithJobCommandRetry(jc JobCommandRetryConfig) Option {
	return func(c *Config) {
		// Normalize a fresh copy: the option may be reused, also concurrently.
		v := jc
		if v.UnfencedFailAndError == "" {
			v.UnfencedFailAndError = UnfencedRetryOff
		}
		if v.LeaseMargin == 0 {
			v.LeaseMargin = c.JobCommandRetry.LeaseMargin
		}
		c.JobCommandRetry = v
	}
}

// WithDefaultTenantID sets the default tenant id applied to tenant-scoped
// commands (deploy, create process instance, publish/correlate message,
// broadcast signal, evaluate decision/expression/conditionals, activate jobs)
// when the caller does not pass one explicitly. When unset, the effective
// default tenant is "<default>" (camunda.DefaultTenantIdentifier), matching
// the Camunda Java client.
func WithDefaultTenantID(id string) Option {
	return func(c *Config) { c.DefaultTenantID = id }
}

// WithFalcon enables or disables the FALCON (nanobpmn command-stream) transport
// upgrade. It is enabled by default and only engages when the gateway advertises
// FALCON support; against stock Camunda the SDK stays on REST regardless.
func WithFalcon(enabled bool) Option {
	return func(c *Config) { c.Falcon = enabled }
}

// WithClock sets the clock the client will resolve cadence through. Defaults to
// [LiveClock].
//
// Runtime call sites are being migrated onto the injected clock (see
// camunda/orchestration-cluster-api-go#40); until that lands the clock is stored and
// reachable via CamundaClient.Clock, but retry backoff, the backpressure gate, token
// refresh, worker polling and consistency polling still use real time.
//
// A nil Clock selects the default. A *typed* nil -- a nil pointer boxed in a non-nil
// interface, such as (*myClock)(nil) -- is rejected by [New] with a configuration
// error instead: unlike an untyped nil it claims to be a usable clock, and would
// panic on first use deep inside the runtime.
func WithClock(c Clock) Option {
	return func(cfg *Config) { cfg.Clock = c }
}

// WithRandom sets the source of randomness the client draws jitter from: retry
// backoff, worker startup delay and FALCON endpoint selection. Defaults to
// [LiveRandom]. Pass a [SeededRandom] to make those draws reproducible.
//
// A nil Random selects the default; a typed nil is rejected by [New], as for
// [WithClock].
func WithRandom(r Random) Option {
	return func(cfg *Config) { cfg.Random = r }
}

// WithForceREST forces the pure-REST path even when the gateway advertises FALCON
// support (useful where WebSockets are blocked by a proxy).
func WithForceREST(force bool) Option {
	return func(c *Config) { c.ForceREST = force }
}

// WithMaxIdleConns sets the maximum number of idle (keep-alive) connections the
// SDK's HTTP transport keeps open across all hosts. It maps to the
// CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS environment variable and applies only when the
// SDK builds the base transport itself (not with [WithHTTPClient] or
// [WithTransport]).
//
// The SDK default (256) deliberately replaces Go's http.DefaultTransport pool,
// whose 2 idle connections per host force a job worker with many jobs in flight
// to open and close a TCP connection per call — churning sockets into TIME_WAIT
// and exhausting ephemeral ports (camunda/orchestration-cluster-api-go#162).
// Without this option the pool also grows to cover the job workers created on
// the client; setting it pins the value.
func WithMaxIdleConns(n int) Option {
	return func(c *Config) { c.MaxIdleConns, c.MaxIdleConnsPinned = n, true }
}

// WithMaxIdleConnsPerHost sets the maximum number of idle (keep-alive)
// connections the SDK's HTTP transport keeps open per host. It maps to the
// CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS_PER_HOST environment variable and applies only
// when the SDK builds the base transport itself (not with [WithHTTPClient] or
// [WithTransport]). Without this option the SDK grows the pool automatically to
// the sum of the client's workers' MaxConcurrentJobs plus one poller each;
// setting it pins the value. When pinning, the global [WithMaxIdleConns] limit
// still caps the whole idle pool, so raise it as well (to at least this value,
// or 0 for no global limit).
func WithMaxIdleConnsPerHost(n int) Option {
	return func(c *Config) { c.MaxIdleConnsPerHost, c.MaxIdleConnsPerHostPinned = n, true }
}

// WithPoolOverflow sets what a REST call does when the transport pool is at its
// in-flight cap (the per-host pool size): [PoolOverflowFailFast] fails it at
// once with [ErrTransportPoolFull]; [PoolOverflowBlock] waits up to maxWait for
// a slot, then fails it. It overrides CAMUNDA_SDK_HTTP_POOL_OVERFLOW and
// CAMUNDA_SDK_HTTP_POOL_MAX_WAIT_MS.
func WithPoolOverflow(o PoolOverflow, maxWait time.Duration) Option {
	return func(c *Config) { c.PoolOverflow, c.PoolMaxWait = o, maxWait }
}

// WithHTTPClient supplies the *http.Client used for all REST calls. The client
// is used as-is: the SDK's retry, backpressure, auth, and TLS layers are
// bypassed (except a static [WithBearerToken] token, which is still added), so the supplied client must carry everything the deployment needs.
// The SDK only wraps a copy of it in a passive job-command trace (no retries,
// no headers), so workers can attribute job-command errors and truncated
// responses to the command rather than to the handler, and enforce at most one terminal job command per
// activation.
// Mutually exclusive with [WithTransport]; setting both fails [New] with a
// configuration error.
func WithHTTPClient(client *http.Client) Option {
	return func(c *Config) { c.HTTPClient = client }
}

// WithTransport replaces the base http.RoundTripper at the bottom of the SDK's
// transport chain (backpressure -> retry -> auth -> Transport), so the SDK's
// resilience layers still apply on top of it. TLS material is not applied to a
// user-supplied transport — configure it on the transport itself. Mutually
// exclusive with [WithHTTPClient]; setting both fails [New] with a
// configuration error.
//
// If rt is an *http.Transport with MaxConnsPerHost set, the SDK bounds the
// pool's admission cap by it, but it neither clones nor wraps the transport's
// dialer. The bound is therefore best-effort: while a cancelled dial is still
// finishing, net/http can briefly count it against MaxConnsPerHost, so a call
// may queue inside net/http rather than follow the pool overflow policy. The
// SDK-owned default transport keeps the strict guarantee.
func WithTransport(rt http.RoundTripper) Option {
	return func(c *Config) { c.Transport = rt }
}
