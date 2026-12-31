package camunda

import (
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
)

// Default configuration values the contract does not define. The contract's own
// defaults (retry budget, worker capacity, lease margin, …) are resolved by
// contract.ResolveDefault; see defaults.go.
const (
	defaultRestAddress         = "http://localhost:8080"
	defaultGrpcAddress         = "localhost:26500"
	defaultEventualPollDefault = 5 * time.Second
	defaultWorkerTimeoutMs     = 60_000
	defaultWorkerRequestMs     = 10_000
	defaultWorkerName          = "go-sdk-worker"

	// defaultMaxIdleConns and defaultMaxIdleConnsPerHost size the SDK's own HTTP
	// connection pool. Go's http.DefaultTransport keeps only 2 idle connections
	// per host, so a job worker with many jobs in flight opens a fresh TCP
	// connection for nearly every complete/fail/activate call and closes it
	// again — churning sockets into TIME_WAIT, exhausting ephemeral ports, and
	// roughly halving throughput at moderate concurrency (see
	// camunda/orchestration-cluster-api-go#162). The SDK therefore never uses
	// http.DefaultTransport directly: it clones it and sizes the pool to a
	// workload-appropriate default, grown to fit job-worker capacity (#196). Override with
	// CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS(_PER_HOST), WithMaxIdleConns(PerHost), or
	// supply your own transport with WithTransport / WithHTTPClient.
	defaultMaxIdleConns        = 256
	defaultMaxIdleConnsPerHost = 256
)

// AuthStrategy selects the authentication mechanism.
type AuthStrategy int

// Authentication strategies.
const (
	AuthNone AuthStrategy = iota
	AuthBasic
	AuthOAuth
	// AuthBearer sends a static, pre-issued bearer token (CAMUNDA_BEARER_TOKEN)
	// as "Authorization: Bearer <token>" on every request. It is never refreshed.
	AuthBearer
)

func (s AuthStrategy) String() string {
	switch s {
	case AuthBasic:
		return "BASIC"
	case AuthOAuth:
		return "OAUTH"
	case AuthBearer:
		return "BEARER"
	default:
		return "NONE"
	}
}

// ParseAuthStrategy parses a CAMUNDA_AUTH_STRATEGY value.
func ParseAuthStrategy(s string) (AuthStrategy, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "OAUTH":
		return AuthOAuth, nil
	case "BASIC":
		return AuthBasic, nil
	case "BEARER":
		return AuthBearer, nil
	case "NONE", "":
		return AuthNone, nil
	default:
		return AuthNone, configErrorf("unknown CAMUNDA_AUTH_STRATEGY %q (expected OAUTH, BASIC, BEARER or NONE)", s)
	}
}

// BackpressureProfile selects the backpressure controller behavior.
type BackpressureProfile int

// Backpressure profiles.
const (
	ProfileBalanced BackpressureProfile = iota
	ProfileLegacy
)

func (p BackpressureProfile) String() string {
	if p == ProfileLegacy {
		return "LEGACY"
	}
	return "BALANCED"
}

// ParseBackpressureProfile parses a CAMUNDA_SDK_BACKPRESSURE_PROFILE value.
func ParseBackpressureProfile(s string) (BackpressureProfile, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "BALANCED", "":
		return ProfileBalanced, nil
	case "LEGACY":
		return ProfileLegacy, nil
	default:
		return ProfileBalanced, configErrorf("invalid CAMUNDA_SDK_BACKPRESSURE_PROFILE %q (expected BALANCED or LEGACY)", s)
	}
}

// LogLevel controls SDK log verbosity.
type LogLevel int

// Log levels.
const (
	LogOff LogLevel = iota
	LogError
	LogWarn
	LogInfo
	LogDebug
	LogTrace
)

func (l LogLevel) String() string {
	switch l {
	case LogOff:
		return "off"
	case LogError:
		return "error"
	case LogWarn:
		return "warn"
	case LogDebug:
		return "debug"
	case LogTrace:
		return "trace"
	default:
		return "info"
	}
}

// ParseLogLevel parses a CAMUNDA_SDK_LOG_LEVEL value.
func ParseLogLevel(s string) (LogLevel, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "off", "none", "silent":
		return LogOff, nil
	case "error":
		return LogError, nil
	case "warn", "warning":
		return LogWarn, nil
	case "", "info":
		return LogInfo, nil
	case "debug":
		return LogDebug, nil
	case "trace", "verbose", "silly":
		return LogTrace, nil
	default:
		return LogInfo, configErrorf("unknown CAMUNDA_SDK_LOG_LEVEL %q (expected off/error/warn/info/debug/trace)", s)
	}
}

// RetryConfig is the transient-error HTTP retry policy.
type RetryConfig struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
}

// UnfencedRetryMode governs whether failJob and throwError commands sent
// without a job lease token are retried after an unknown outcome (504, a
// timeout, or a connection reset after the request was sent). It does
// not apply to the command that settles a job delivered over FALCON: that one is
// never resent after an unknown outcome.
type UnfencedRetryMode string

const (
	// UnfencedRetryOff never retries an unfenced failJob/throwError after an
	// unknown outcome. This is the default.
	UnfencedRetryOff UnfencedRetryMode = "off"
	// UnfencedRetryWithinLease retries them only while the job's activation can
	// still be held by this worker: until the job deadline minus LeaseMargin.
	UnfencedRetryWithinLease UnfencedRetryMode = "within-lease"
)

// ParseUnfencedRetryMode parses "off" or "within-lease" (case-insensitive).
// An empty string is UnfencedRetryOff.
func ParseUnfencedRetryMode(s string) (UnfencedRetryMode, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", string(UnfencedRetryOff):
		return UnfencedRetryOff, nil
	case string(UnfencedRetryWithinLease):
		return UnfencedRetryWithinLease, nil
	}
	return UnfencedRetryOff, configErrorf("unknown CAMUNDA_JOB_COMMAND_RETRY_UNFENCED %q (expected off/within-lease)", s)
}

// JobCommandRetryConfig configures the job-command retry rule (see the README,
// "Job commands"). It sets the client default; a job worker can override it with
// WithWorkerJobCommandRetry / WithStreamJobCommandRetry.
type JobCommandRetryConfig struct {
	// UnfencedFailAndError is the retry mode for failJob/throwError sent without
	// a lease token (CAMUNDA_JOB_COMMAND_RETRY_UNFENCED). Default UnfencedRetryOff.
	UnfencedFailAndError UnfencedRetryMode
	// LeaseMargin is how long before the job deadline UnfencedRetryWithinLease
	// stops retrying (CAMUNDA_JOB_COMMAND_RETRY_LEASE_MARGIN_MS). Default 2s.
	LeaseMargin time.Duration
}

// InitiationLimit is the opt-in client-side limiter for initiating calls
// (CreateProcessInstance, CreateDeployment, PublishMessage, BroadcastSignal). A
// call holds its slot until its response body has been read.
type InitiationLimit struct {
	// MaxInFlight is the most initiating calls in flight at once; 0 turns the
	// limiter off (CAMUNDA_SDK_INITIATION_MAX_IN_FLIGHT).
	MaxInFlight int
	// Block makes a call over the cap wait for a slot, up to MaxWait, instead
	// of failing at once with a *BackpressureError
	// (CAMUNDA_SDK_INITIATION_OVERFLOW=BLOCK).
	Block bool
	// MaxWait bounds the wait with Block (CAMUNDA_SDK_INITIATION_MAX_WAIT_MS).
	MaxWait time.Duration
}

// TLSConfig holds TLS / mutual-TLS material. Inline PEM values take precedence
// over the *Path file locations.
type TLSConfig struct {
	Cert          string
	Key           string
	CA            string
	CertPath      string
	KeyPath       string
	CAPath        string
	KeyPassphrase string
}

// IsConfigured reports whether any TLS material has been supplied.
func (t TLSConfig) IsConfigured() bool {
	return t.Cert != "" || t.Key != "" || t.CA != "" ||
		t.CertPath != "" || t.KeyPath != "" || t.CAPath != ""
}

// WorkerDefaults holds default job-worker settings sourced from CAMUNDA_WORKER_*.
type WorkerDefaults struct {
	TimeoutMs               int64
	MaxConcurrentJobs       int
	RequestTimeoutMs        int64
	Name                    string
	StartupJitterMaxSeconds int
}

// Config is the resolved SDK configuration.
type Config struct {
	RestAddress string
	GrpcAddress string

	// ExactRestAddress opts out of the automatic /v2 suffix normally appended to
	// RestAddress (CAMUNDA_REST_ADDRESS_EXACT). When true, the SDK targets
	// RestAddress exactly as provided — useful behind an API gateway / reverse
	// proxy that mounts the REST API under a prefix that does not follow the
	// .../v2 convention.
	ExactRestAddress bool

	AuthStrategy      AuthStrategy
	ClientID          string
	ClientSecret      string
	OAuthURL          string
	TokenAudience     string
	OAuthScope        string
	OAuthCacheDir     string
	BasicAuthUsername string
	BasicAuthPassword string
	// BearerToken is the static token sent when AuthStrategy == AuthBearer.
	BearerToken string

	// DefaultTenantID is the tenant id tenant-scoped commands (deploy, create
	// process instance, publish/correlate message, broadcast signal, evaluate
	// decision/expression/conditionals, activate jobs) address when the caller
	// does not pass one explicitly. When empty, the effective default tenant is
	// DefaultTenantIdentifier ("<default>"), matching the Camunda Java client.
	DefaultTenantID string

	// UserAgent is an application identifier (e.g. "my-app/1.2",
	// CAMUNDA_USER_AGENT) appended after the SDK's own
	// camunda-orchestration-sdk-go/<version> token on every REST, OAuth and gRPC
	// request. It never replaces the SDK token.
	UserAgent string

	// Falcon enables the FALCON (nanobpmn command-stream) transport upgrade when
	// the gateway advertises it (CAMUNDA_FALCON, default true). ForceREST forces
	// the pure-REST path even when FALCON is advertised (CAMUNDA_FORCE_REST),
	// e.g. where WebSockets are blocked. Use FalconEnabled for the resolved state.
	Falcon    bool
	ForceREST bool

	BackpressureProfile BackpressureProfile
	LogLevel            LogLevel
	EventualPollDefault time.Duration

	Retry RetryConfig
	// RetryUnknownOutcome resends an initiating call (CreateProcessInstance,
	// CreateDeployment, PublishMessage, BroadcastSignal) after a 502 or 504, or
	// a timeout or reset after send, within Retry.MaxAttempts. Off by default
	// (CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME). A per-call override
	// (ContextWithRetryUnknownOutcome) wins.
	RetryUnknownOutcome bool
	// RetryInitiationBackpressure retries initiating calls (CreateProcessInstance,
	// CreateDeployment, PublishMessage, BroadcastSignal) answered 429 or 503,
	// with the Retry backoff and budget. Off by default: such a call is sent
	// once and fails with a *BackpressureError
	// (CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE). A per-call override
	// (ContextWithRetryInitiationBackpressure) wins.
	RetryInitiationBackpressure bool
	// InitiationLimit caps the initiating calls in flight per client. Off by
	// default (CAMUNDA_SDK_INITIATION_MAX_IN_FLIGHT unset or 0).
	InitiationLimit InitiationLimit
	// JobCommandRetry configures retries of complete/fail/throw-error.
	JobCommandRetry JobCommandRetryConfig
	TLS             TLSConfig
	WorkerDefaults  WorkerDefaults

	// MaxIdleConns and MaxIdleConnsPerHost size the SDK's own HTTP connection
	// pool (CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS / CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS_PER_HOST,
	// or WithMaxIdleConns / WithMaxIdleConnsPerHost). They apply only when the SDK
	// builds the base transport itself — a user-supplied HTTPClient or Transport
	// is used as-is.
	//
	// Unless set explicitly, each dimension grows automatically as job workers
	// are created so it covers the sum of their MaxConcurrentJobs plus one
	// activation poll each (the configured value acts as a floor).
	MaxIdleConns        int
	MaxIdleConnsPerHost int

	// MaxIdleConnsPinned / MaxIdleConnsPerHostPinned pin the corresponding pool
	// dimension, disabling automatic growth from worker capacity. They are set
	// when the value comes from WithMaxIdleConns(PerHost) or
	// CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS(_PER_HOST).
	MaxIdleConnsPinned        bool
	MaxIdleConnsPerHostPinned bool

	// PoolOverflow decides what happens to a REST call when the kernel
	// transport pool (contract transport.pool-overflow) is at its cap: the
	// in-flight cap is MaxIdleConnsPerHost (grown with job workers unless
	// pinned). PoolOverflowFailFast (the default) fails the call at once with
	// ErrTransportPoolFull; PoolOverflowBlock waits in the kernel up to
	// PoolMaxWait and then fails (CAMUNDA_SDK_HTTP_POOL_OVERFLOW,
	// CAMUNDA_SDK_HTTP_POOL_MAX_WAIT_MS, or WithPoolOverflow).
	PoolOverflow PoolOverflow
	PoolMaxWait  time.Duration

	// HTTPClient, when set (WithHTTPClient), is used for all REST calls as-is:
	// the SDK's retry, backpressure, auth, and TLS layers are bypassed, and the
	// MaxIdleConns(PerHost) settings do not apply. Mutually exclusive with
	// Transport.
	HTTPClient *http.Client

	// Transport, when set (WithTransport), replaces the base RoundTripper at the
	// bottom of the SDK's chain (backpressure -> retry -> auth -> Transport).
	// TLS material is not applied to it, and the MaxIdleConns(PerHost) settings
	// do not apply. Mutually exclusive with HTTPClient.
	Transport http.RoundTripper

	// Clock resolves runtime cadence. Nil selects [LiveClock].
	Clock Clock

	// Random is the source jitter is drawn from. Nil selects [LiveRandom].
	Random Random
}

// LoadConfig resolves configuration from environment variables, applies opts
// (which take precedence over the environment), and validates the result.
func LoadConfig(opts ...Option) (*Config, error) {
	if err := checkUnknownRetryKeys(os.Environ()); err != nil {
		return nil, err
	}
	return loadConfig(os.Getenv, nil, opts...)
}

// loadConfig is the testable core of LoadConfig. getenv looks up an environment
// variable; overrides (highest precedence below opts) simulate env for tests.
func loadConfig(getenv func(string) string, overrides map[string]string, opts ...Option) (*Config, error) {
	cfg, err := resolveFromEnv(getenv, overrides)
	if err != nil {
		return nil, err
	}
	for _, opt := range opts {
		opt(cfg)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func resolveFromEnv(getenv func(string) string, overrides map[string]string) (*Config, error) {
	get := func(keys ...string) string {
		for _, k := range keys {
			if overrides != nil {
				if v, ok := overrides[k]; ok && v != "" {
					return v
				}
			}
			if v := getenv(k); v != "" {
				return v
			}
		}
		return ""
	}

	cfg := &Config{
		RestAddress:         normalizeRestAddress(orDefault(get("CAMUNDA_REST_ADDRESS", "ZEEBE_REST_ADDRESS"), defaultRestAddress)),
		ExactRestAddress:    isTruthy(get("CAMUNDA_REST_ADDRESS_EXACT")),
		GrpcAddress:         orDefault(get("CAMUNDA_GRPC_ADDRESS", "ZEEBE_GRPC_ADDRESS"), defaultGrpcAddress),
		ClientID:            get("CAMUNDA_CLIENT_ID", "ZEEBE_CLIENT_ID"),
		ClientSecret:        get("CAMUNDA_CLIENT_SECRET", "ZEEBE_CLIENT_SECRET"),
		OAuthURL:            get("CAMUNDA_OAUTH_URL", "ZEEBE_AUTHORIZATION_SERVER_URL"),
		TokenAudience:       get("CAMUNDA_TOKEN_AUDIENCE"),
		OAuthScope:          get("CAMUNDA_TOKEN_SCOPE"),
		OAuthCacheDir:       get("CAMUNDA_OAUTH_CACHE_DIR"),
		BasicAuthUsername:   get("CAMUNDA_BASIC_AUTH_USERNAME"),
		BasicAuthPassword:   get("CAMUNDA_BASIC_AUTH_PASSWORD"),
		BearerToken:         get("CAMUNDA_BEARER_TOKEN"),
		DefaultTenantID:     get("CAMUNDA_DEFAULT_TENANT_ID", "CAMUNDA_TENANT_ID"),
		UserAgent:           get("CAMUNDA_USER_AGENT"),
		EventualPollDefault: defaultEventualPollDefault,
		TLS: TLSConfig{
			Cert:          get("CAMUNDA_MTLS_CERT"),
			Key:           get("CAMUNDA_MTLS_KEY"),
			CA:            get("CAMUNDA_MTLS_CA"),
			CertPath:      get("CAMUNDA_MTLS_CERT_PATH"),
			KeyPath:       get("CAMUNDA_MTLS_KEY_PATH"),
			CAPath:        get("CAMUNDA_MTLS_CA_PATH"),
			KeyPassphrase: get("CAMUNDA_MTLS_KEY_PASSPHRASE"),
		},
	}

	// Auth strategy: explicit value, else inferred from supplied credentials.
	if raw := get("CAMUNDA_AUTH_STRATEGY"); raw != "" {
		s, err := ParseAuthStrategy(raw)
		if err != nil {
			return nil, err
		}
		cfg.AuthStrategy = s
	} else {
		cfg.AuthStrategy = inferAuthStrategy(cfg)
	}

	profile, err := ParseBackpressureProfile(get("CAMUNDA_SDK_BACKPRESSURE_PROFILE"))
	if err != nil {
		return nil, err
	}
	cfg.BackpressureProfile = profile

	level, err := ParseLogLevel(get("CAMUNDA_SDK_LOG_LEVEL"))
	if err != nil {
		return nil, err
	}
	cfg.LogLevel = level

	// FALCON (nanobpmn command-stream) transport toggles. Enabled by default;
	// disabled by an explicitly falsy CAMUNDA_FALCON or a truthy CAMUNDA_FORCE_REST.
	if raw := get("CAMUNDA_FALCON"); raw == "" {
		cfg.Falcon = true
	} else {
		cfg.Falcon = !isFalsy(raw)
	}
	cfg.ForceREST = isTruthy(get("CAMUNDA_FORCE_REST"))

	if ms, err := parseMillis(get("CAMUNDA_SDK_EVENTUAL_POLL_DEFAULT_MS"), "CAMUNDA_SDK_EVENTUAL_POLL_DEFAULT_MS"); err != nil {
		return nil, err
	} else if ms > 0 {
		cfg.EventualPollDefault = time.Duration(ms) * time.Millisecond
	}

	cfg.Retry, err = resolveRetry(get)
	if err != nil {
		return nil, err
	}
	cfg.RetryUnknownOutcome, err = resolveKernelDefault[bool]("call.retryUnknownOutcome", get)
	if err != nil {
		return nil, err
	}
	cfg.RetryInitiationBackpressure, err = resolveKernelDefault[bool]("initiation.retryBackpressure", get)
	if err != nil {
		return nil, err
	}
	cfg.InitiationLimit, err = resolveInitiation(get)
	if err != nil {
		return nil, err
	}
	cfg.JobCommandRetry, err = resolveJobCommandRetry(get)
	if err != nil {
		return nil, err
	}
	cfg.MaxIdleConns, cfg.MaxIdleConnsPerHost, err = resolveHTTPPool(get)
	cfg.MaxIdleConnsPinned = strings.TrimSpace(get("CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS")) != ""
	cfg.MaxIdleConnsPerHostPinned = strings.TrimSpace(get("CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS_PER_HOST")) != ""
	if err != nil {
		return nil, err
	}
	cfg.PoolOverflow, cfg.PoolMaxWait, err = resolvePoolOverflow(get)
	if err != nil {
		return nil, err
	}
	cfg.WorkerDefaults, err = resolveWorkerDefaults(get)
	if err != nil {
		return nil, err
	}
	return cfg, nil
}

// resolvePoolOverflow reads CAMUNDA_SDK_HTTP_POOL_OVERFLOW and
// CAMUNDA_SDK_HTTP_POOL_MAX_WAIT_MS.
func resolvePoolOverflow(get func(...string) string) (PoolOverflow, time.Duration, error) {
	o := PoolOverflowFailFast
	switch v := strings.ToUpper(strings.TrimSpace(get("CAMUNDA_SDK_HTTP_POOL_OVERFLOW"))); v {
	case "", "FAIL_FAST":
	case "BLOCK":
		o = PoolOverflowBlock
	default:
		return 0, 0, configErrorf("CAMUNDA_SDK_HTTP_POOL_OVERFLOW must be FAIL_FAST or BLOCK, got %q", v)
	}
	var wait time.Duration
	if raw := strings.TrimSpace(get("CAMUNDA_SDK_HTTP_POOL_MAX_WAIT_MS")); raw != "" {
		ms, err := strconv.Atoi(raw)
		if err != nil || ms < 0 {
			return 0, 0, configErrorf("CAMUNDA_SDK_HTTP_POOL_MAX_WAIT_MS must be a non-negative integer, got %q", raw)
		}
		wait = time.Duration(ms) * time.Millisecond
	}
	return o, wait, nil
}

// resolveHTTPPool resolves the SDK HTTP connection-pool sizing. The defaults
// (defaultMaxIdleConns / defaultMaxIdleConnsPerHost) replace Go's
// http.DefaultTransport behaviour of 2 idle connections per host, which stalls
// job workers under concurrency (camunda/orchestration-cluster-api-go#162).
func resolveHTTPPool(get func(...string) string) (maxIdle, maxIdlePerHost int, err error) {
	maxIdle, maxIdlePerHost = defaultMaxIdleConns, defaultMaxIdleConnsPerHost
	// An explicitly supplied value (including 0 and negatives) is preserved so
	// it behaves like the equivalent option and Validate can reject negatives;
	// the default applies only when the variable is absent.
	if raw := get("CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS"); strings.TrimSpace(raw) != "" {
		v, err := parseInt(raw, "CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS")
		if err != nil {
			return 0, 0, err
		}
		maxIdle = v
	}
	if raw := get("CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS_PER_HOST"); strings.TrimSpace(raw) != "" {
		v, err := parseInt(raw, "CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS_PER_HOST")
		if err != nil {
			return 0, 0, err
		}
		maxIdlePerHost = v
	}
	return maxIdle, maxIdlePerHost, nil
}

func resolveRetry(get func(...string) string) (RetryConfig, error) {
	rc := RetryConfig{
		MaxAttempts: contractDefault("call.maxAttempts"),
		BaseDelay:   contractDefaultMs("call.retryBaseMs"),
		MaxDelay:    contractDefaultMs("call.retryMaxMs"),
	}
	if v, err := parseInt(get("CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS"), "CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS"); err != nil {
		return rc, err
	} else if v > 0 {
		rc.MaxAttempts = v
	}
	if ms, err := parseMillis(get("CAMUNDA_SDK_HTTP_RETRY_BASE_DELAY_MS"), "CAMUNDA_SDK_HTTP_RETRY_BASE_DELAY_MS"); err != nil {
		return rc, err
	} else if ms > 0 {
		rc.BaseDelay = time.Duration(ms) * time.Millisecond
	}
	if ms, err := parseMillis(get("CAMUNDA_SDK_HTTP_RETRY_MAX_DELAY_MS"), "CAMUNDA_SDK_HTTP_RETRY_MAX_DELAY_MS"); err != nil {
		return rc, err
	} else if ms > 0 {
		rc.MaxDelay = time.Duration(ms) * time.Millisecond
	}
	return rc, nil
}

func resolveJobCommandRetry(get func(...string) string) (JobCommandRetryConfig, error) {
	jc := JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryOff}
	mode, err := resolveKernelDefault[string]("jobCommandRetry.unfencedFailAndError", get)
	if err != nil {
		return jc, err
	}
	if mode == "Within_Lease" {
		jc.UnfencedFailAndError = UnfencedRetryWithinLease
	}
	marginMs, err := resolveKernelDefault[int]("jobCommandRetry.leaseMarginMs", get)
	jc.LeaseMargin = time.Duration(marginMs) * time.Millisecond
	return jc, err
}

func resolveWorkerDefaults(get func(...string) string) (WorkerDefaults, error) {
	wd := WorkerDefaults{
		TimeoutMs:         defaultWorkerTimeoutMs,
		MaxConcurrentJobs: contractDefault("worker.maxJobsActive"),
		RequestTimeoutMs:  defaultWorkerRequestMs,
		Name:              defaultWorkerName,
	}
	if v, err := parseMillis(get("CAMUNDA_WORKER_TIMEOUT"), "CAMUNDA_WORKER_TIMEOUT"); err != nil {
		return wd, err
	} else if v > 0 {
		wd.TimeoutMs = v
	}
	if v, err := parseInt(get("CAMUNDA_WORKER_MAX_CONCURRENT_JOBS", "CAMUNDA_WORKER_MAX_JOBS_ACTIVE"), "CAMUNDA_WORKER_MAX_CONCURRENT_JOBS"); err != nil {
		return wd, err
	} else if v > 0 {
		wd.MaxConcurrentJobs = v
	}
	if v, err := parseMillis(get("CAMUNDA_WORKER_REQUEST_TIMEOUT"), "CAMUNDA_WORKER_REQUEST_TIMEOUT"); err != nil {
		return wd, err
	} else if v > 0 {
		wd.RequestTimeoutMs = v
	}
	if v := get("CAMUNDA_WORKER_NAME"); v != "" {
		wd.Name = v
	}
	if v, err := parseInt(get("CAMUNDA_WORKER_STARTUP_JITTER_MAX_SECONDS"), "CAMUNDA_WORKER_STARTUP_JITTER_MAX_SECONDS"); err != nil {
		return wd, err
	} else if v > 0 {
		wd.StartupJitterMaxSeconds = v
	}
	return wd, nil
}

// isNilUnderlyingValue reports whether v holds a nil pointer, map, slice, channel or
// func. Such a value is not equal to nil as an interface, so it passes a nil check
// while having no usable underlying value. The pointer case is the one that bites --
// it is how nearly every Go type satisfies an interface, and the first method call
// touching a field panics. The others are included because none of them can be a
// working Clock, not because every use of them panics.
func isNilUnderlyingValue(v any) bool {
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func, reflect.UnsafePointer:
		return rv.IsNil()
	default:
		return false
	}
}

// Validate performs fail-fast validation, returning an actionable error (wrapping
// ErrConfig) when the configuration cannot support the selected strategy.
func (c *Config) Validate() error {
	// A nil pointer inside a non-nil interface passes an `!= nil` check but panics on
	// the first method call, far from WithClock and long after New returned.
	if c.Clock != nil && isNilUnderlyingValue(c.Clock) {
		return configErrorf("WithClock was given a nil %T", c.Clock)
	}
	if c.Random != nil && isNilUnderlyingValue(c.Random) {
		return configErrorf("WithRandom was given a nil %T", c.Random)
	}
	u, err := url.Parse(c.RestAddress)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return configErrorf("CAMUNDA_REST_ADDRESS %q is not a valid http(s) URL", c.RestAddress)
	}
	switch c.AuthStrategy {
	case AuthOAuth:
		var missing []string
		if c.ClientID == "" {
			missing = append(missing, "CAMUNDA_CLIENT_ID")
		}
		if c.ClientSecret == "" {
			missing = append(missing, "CAMUNDA_CLIENT_SECRET")
		}
		if c.OAuthURL == "" {
			missing = append(missing, "CAMUNDA_OAUTH_URL")
		}
		if len(missing) > 0 {
			return configErrorf("OAuth strategy requires %s", strings.Join(missing, ", "))
		}
		if _, err := url.Parse(c.OAuthURL); err != nil {
			return configErrorf("CAMUNDA_OAUTH_URL %q is not a valid URL", c.OAuthURL)
		}
	case AuthBasic:
		if c.BasicAuthUsername == "" || c.BasicAuthPassword == "" {
			return configErrorf("Basic strategy requires CAMUNDA_BASIC_AUTH_USERNAME and CAMUNDA_BASIC_AUTH_PASSWORD")
		}
	case AuthBearer:
		if strings.TrimSpace(c.BearerToken) == "" {
			return configErrorf("Bearer strategy requires CAMUNDA_BEARER_TOKEN (or WithBearerToken)")
		}
	}
	if c.Retry.MaxAttempts < 1 {
		return configErrorf("retry max attempts must be >= 1, got %d", c.Retry.MaxAttempts)
	}
	if c.Retry.MaxAttempts > contract.MaxAttemptCount {
		return configErrorf("retry max attempts must be <= %d, got %d", contract.MaxAttemptCount, c.Retry.MaxAttempts)
	}
	switch c.JobCommandRetry.UnfencedFailAndError {
	case "", UnfencedRetryOff, UnfencedRetryWithinLease:
	default:
		return configErrorf("unknown job command unfenced retry mode %q (expected off/within-lease)", c.JobCommandRetry.UnfencedFailAndError)
	}
	if c.JobCommandRetry.LeaseMargin < 0 {
		return configErrorf("job command lease margin must be >= 0, got %s", c.JobCommandRetry.LeaseMargin)
	}
	if c.InitiationLimit.MaxInFlight < 0 || c.InitiationLimit.MaxWait < 0 {
		return configErrorf("initiation limit must be >= 0, got max in flight %d, max wait %s", c.InitiationLimit.MaxInFlight, c.InitiationLimit.MaxWait)
	}
	if c.Transport != nil && isNilUnderlyingValue(c.Transport) {
		return configErrorf("HTTP transport must not be a typed-nil value")
	}
	if c.HTTPClient != nil && c.Transport != nil {
		return configErrorf("WithHTTPClient and WithTransport are mutually exclusive; set only one")
	}
	if c.MaxIdleConns < 0 {
		return configErrorf("max idle conns must be >= 0, got %d", c.MaxIdleConns)
	}
	if c.MaxIdleConnsPerHost < 0 {
		return configErrorf("max idle conns per host must be >= 0, got %d", c.MaxIdleConnsPerHost)
	}
	if c.PoolOverflow != PoolOverflowFailFast && c.PoolOverflow != PoolOverflowBlock {
		return configErrorf("unknown transport pool overflow %d", c.PoolOverflow)
	}
	if c.PoolMaxWait < 0 {
		return configErrorf("transport pool max wait must be >= 0, got %s", c.PoolMaxWait)
	}
	if c.EventualPollDefault <= 0 {
		return configErrorf("eventual poll default must be > 0")
	}
	// A default tenant that violates the TenantId constraints would otherwise
	// surface far from configuration as a panic in MustTenantId the first time a
	// tenant-accepting operation injects it — fail fast here instead.
	if c.DefaultTenantID != "" {
		if _, err := camundaapi.NewTenantId(c.DefaultTenantID); err != nil {
			return configErrorf("invalid default tenant id (WithDefaultTenantID / CAMUNDA_DEFAULT_TENANT_ID) %q: %v", c.DefaultTenantID, err)
		}
	}
	return nil
}

// FalconEnabled reports whether the FALCON command-stream transport may be used:
// it must be enabled (CAMUNDA_FALCON) and not force-disabled (CAMUNDA_FORCE_REST).
// It only engages when the gateway actually advertises FALCON support; against
// stock Camunda the SDK stays on REST regardless.
func (c *Config) FalconEnabled() bool { return c.Falcon && !c.ForceREST }

func inferAuthStrategy(c *Config) AuthStrategy {
	switch {
	case c.ClientID != "" && c.ClientSecret != "":
		return AuthOAuth
	case c.BasicAuthUsername != "" && c.BasicAuthPassword != "":
		return AuthBasic
	case c.BearerToken != "":
		return AuthBearer
	default:
		return AuthNone
	}
}

// isFalsy reports whether v is an explicit falsy toggle value.
func isFalsy(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "", "0", "off", "false", "no":
		return true
	default:
		return false
	}
}

// isTruthy reports whether v is a non-empty, non-falsy toggle value.
func isTruthy(v string) bool { return strings.TrimSpace(v) != "" && !isFalsy(v) }

func normalizeRestAddress(addr string) string {
	return strings.TrimRight(strings.TrimSpace(addr), "/")
}

func orDefault(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

func parseInt(v, key string) (int, error) {
	if v == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return 0, configErrorf("%s must be an integer, got %q", key, v)
	}
	return n, nil
}

func parseMillis(v, key string) (int64, error) {
	if v == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil {
		return 0, configErrorf("%s must be an integer number of milliseconds, got %q", key, v)
	}
	return n, nil
}
