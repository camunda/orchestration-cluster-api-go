package camunda

import (
	"strings"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/diag"
)

// ConfigField documents a single environment variable the SDK reads while
// resolving configuration. It carries the variable's alias precedence, default,
// and whether it holds credential material.
type ConfigField struct {
	// Keys are the environment variable names checked in precedence order; the
	// first non-empty value wins. The first entry is the canonical CAMUNDA_* name;
	// later entries are accepted aliases (e.g. legacy ZEEBE_* names).
	Keys []string
	// Default is the value applied when none of Keys is set. Empty means the field
	// has no built-in default (it stays unset / zero).
	Default string
	// Secret marks credential material that must be redacted in diagnostics.
	Secret bool
	// Description is a one-line human-readable summary.
	Description string
}

// ConfigSchema is the canonical registry of every environment variable the SDK
// consumes during configuration resolution (see loadConfig in config.go). It is
// the single source of truth for the SDK's configuration surface: it documents
// the accepted variables, their aliases, and their defaults, and it is kept in
// lock-step with the actual resolution code by TestConfigSchemaMatchesReads
// (configschema_test.go), which fails if a variable is read but unregistered or
// registered but never read.
//
// It intentionally mirrors the JS SDK's configSchema so the SDKs expose the same
// configuration contract.
var ConfigSchema = []ConfigField{
	{Keys: []string{"CAMUNDA_REST_ADDRESS", "ZEEBE_REST_ADDRESS"}, Default: defaultRestAddress, Description: "Orchestration Cluster REST base address."},
	{Keys: []string{"CAMUNDA_REST_ADDRESS_EXACT"}, Description: "Use CAMUNDA_REST_ADDRESS exactly as provided, without appending the /v2 suffix (for gateway/reverse-proxy fronted deployments)."},
	{Keys: []string{"CAMUNDA_GRPC_ADDRESS", "ZEEBE_GRPC_ADDRESS"}, Default: defaultGrpcAddress, Description: "Zeebe gRPC gateway address (host:port) for the streaming job worker."},

	{Keys: []string{"CAMUNDA_AUTH_STRATEGY"}, Description: "Authentication strategy: OAUTH, BASIC, BEARER, or NONE. Inferred from credentials when unset."},
	{Keys: []string{"CAMUNDA_CLIENT_ID", "ZEEBE_CLIENT_ID"}, Description: "OAuth 2.0 client id (client-credentials grant)."},
	{Keys: []string{"CAMUNDA_CLIENT_SECRET", "ZEEBE_CLIENT_SECRET"}, Secret: true, Description: "OAuth 2.0 client secret."},
	{Keys: []string{"CAMUNDA_OAUTH_URL", "ZEEBE_AUTHORIZATION_SERVER_URL"}, Description: "OAuth 2.0 token endpoint URL."},
	{Keys: []string{"CAMUNDA_TOKEN_AUDIENCE"}, Description: "OAuth token audience."},
	{Keys: []string{"CAMUNDA_TOKEN_SCOPE"}, Description: "OAuth token scope."},
	{Keys: []string{"CAMUNDA_OAUTH_CACHE_DIR"}, Description: "Directory for the on-disk OAuth token cache."},
	{Keys: []string{"CAMUNDA_BASIC_AUTH_USERNAME"}, Description: "HTTP Basic authentication username."},
	{Keys: []string{"CAMUNDA_BASIC_AUTH_PASSWORD"}, Secret: true, Description: "HTTP Basic authentication password."},
	{Keys: []string{"CAMUNDA_BEARER_TOKEN"}, Secret: true, Description: "Static bearer token sent as Authorization: Bearer <token> (BEARER strategy, e.g. a remote Nano >= 0.16.0 with NANOBPM_API_TOKEN). Never refreshed."},

	{Keys: []string{"CAMUNDA_DEFAULT_TENANT_ID", "CAMUNDA_TENANT_ID"}, Description: "Default tenant id applied to operations that accept one."},

	{Keys: []string{"CAMUNDA_USER_AGENT"}, Description: "Application identifier appended after the SDK's camunda-orchestration-sdk-go/<version> User-Agent token (never replaces it)."},

	{Keys: []string{"CAMUNDA_FALCON"}, Default: "true", Description: "Enable the FALCON (nanobpmn command-stream) transport upgrade when the gateway advertises it."},
	{Keys: []string{"CAMUNDA_FORCE_REST"}, Description: "Force the pure-REST path even when the gateway advertises FALCON (e.g. where WebSockets are blocked)."},

	{Keys: []string{"CAMUNDA_MTLS_CERT"}, Secret: true, Description: "Inline client certificate PEM for mutual TLS."},
	{Keys: []string{"CAMUNDA_MTLS_KEY"}, Secret: true, Description: "Inline client private key PEM for mutual TLS."},
	{Keys: []string{"CAMUNDA_MTLS_CA"}, Description: "Inline CA certificate PEM for verifying the server."},
	{Keys: []string{"CAMUNDA_MTLS_CERT_PATH"}, Description: "Path to the client certificate PEM for mutual TLS."},
	{Keys: []string{"CAMUNDA_MTLS_KEY_PATH"}, Description: "Path to the client private key PEM for mutual TLS."},
	{Keys: []string{"CAMUNDA_MTLS_CA_PATH"}, Description: "Path to the CA certificate PEM for verifying the server."},
	{Keys: []string{"CAMUNDA_MTLS_KEY_PASSPHRASE"}, Secret: true, Description: "Passphrase for an encrypted client private key. Not supported yet — setting it fails client construction."},

	{Keys: []string{"CAMUNDA_SDK_BACKPRESSURE_PROFILE"}, Default: "BALANCED", Description: "Adaptive backpressure profile: BALANCED (gates) or LEGACY (observe-only)."},
	{Keys: []string{"CAMUNDA_SDK_LOG_LEVEL"}, Default: "info", Description: "SDK log level: off/error/warn/info/debug/trace."},
	{Keys: []string{"CAMUNDA_SDK_EVENTUAL_POLL_DEFAULT_MS"}, Description: "Default eventual-consistency poll timeout, in milliseconds."},

	{Keys: []string{"CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS"}, Default: "3", Description: "Max transient-error retry attempts."},
	{Keys: []string{"CAMUNDA_SDK_HTTP_RETRY_BASE_DELAY_MS"}, Default: "100", Description: "Base backoff delay for retries, in milliseconds."},
	{Keys: []string{"CAMUNDA_SDK_HTTP_RETRY_MAX_DELAY_MS"}, Default: "2000", Description: "Max backoff delay for retries, in milliseconds."},
	{Keys: []string{"CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE"}, Default: "false", Description: "Retry initiating calls (createProcessInstance, deployResource, publishMessage, broadcastSignal) answered 429/503 with the retry backoff and budget: on/true/yes/1 enable it. Off: sent once, fails with a typed backpressure error."},
	{Keys: []string{"CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME"}, Default: "false", Description: "Resend createProcessInstance after an unknown outcome (500/502/504, or timeout/reset after send): on/true/yes/1 enable it."},

	{Keys: []string{"CAMUNDA_SDK_INITIATION_MAX_IN_FLIGHT"}, Default: "0", Description: "Max initiating calls (createProcessInstance, deployResource, publishMessage, broadcastSignal) in flight per client; 0 turns the limiter off."},
	{Keys: []string{"CAMUNDA_SDK_INITIATION_OVERFLOW"}, Default: "FAIL_FAST", Description: "Initiating call over CAMUNDA_SDK_INITIATION_MAX_IN_FLIGHT: FAIL_FAST (fail at once with a typed backpressure error) or BLOCK (wait up to CAMUNDA_SDK_INITIATION_MAX_WAIT_MS)."},
	{Keys: []string{"CAMUNDA_SDK_INITIATION_MAX_WAIT_MS"}, Default: "0", Description: "With BLOCK, how long an initiating call waits for a slot, in milliseconds."},

	{Keys: []string{"CAMUNDA_JOB_COMMAND_RETRY_UNFENCED"}, Default: "off", Description: "Retry of failJob/throwError sent without a job lease token after an unknown outcome: off or within-lease."},
	{Keys: []string{"CAMUNDA_JOB_COMMAND_RETRY_LEASE_MARGIN_MS"}, Default: "2000", Description: "With within-lease, stop retrying this many milliseconds before the job deadline."},

	{Keys: []string{"CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS"}, Default: "256", Description: "Max idle (keep-alive) HTTP connections across all hosts."},
	{Keys: []string{"CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS_PER_HOST"}, Default: "256", Description: "Max idle (keep-alive) HTTP connections per host. Size to at least the sum of the workers' max concurrent jobs plus pollers; raise CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS too (or set it to 0), since it caps the idle pool across all hosts."},
	{Keys: []string{"CAMUNDA_SDK_HTTP_POOL_OVERFLOW"}, Default: "FAIL_FAST", Description: "REST call over the transport pool's in-flight cap (the per-host pool size): FAIL_FAST (fail at once) or BLOCK (wait up to CAMUNDA_SDK_HTTP_POOL_MAX_WAIT_MS)."},
	{Keys: []string{"CAMUNDA_SDK_HTTP_POOL_MAX_WAIT_MS"}, Default: "0", Description: "With BLOCK, how long a REST call waits for a transport pool slot, in milliseconds."},

	{Keys: []string{"CAMUNDA_WORKER_TIMEOUT"}, Description: "Default job activation timeout, in milliseconds."},
	{Keys: []string{"CAMUNDA_WORKER_MAX_CONCURRENT_JOBS", "CAMUNDA_WORKER_MAX_JOBS_ACTIVE"}, Default: "32", Description: "Default max concurrently-activated jobs per worker."},
	{Keys: []string{"CAMUNDA_WORKER_REQUEST_TIMEOUT"}, Description: "Default activate-jobs request timeout, in milliseconds."},
	{Keys: []string{"CAMUNDA_WORKER_NAME"}, Default: defaultWorkerName, Description: "Default worker name."},
	{Keys: []string{"CAMUNDA_WORKER_STARTUP_JITTER_MAX_SECONDS"}, Description: "Max random startup delay for workers, in seconds."},
}

// envKeySecrecy maps every environment variable name ConfigSchema declares,
// aliases included and upper-cased (the way the diagnostics snapshot compares
// them), to whether it is Secret.
var envKeySecrecy = func() map[string]bool {
	m := make(map[string]bool)
	for _, f := range ConfigSchema {
		for _, k := range f.Keys {
			m[strings.ToUpper(k)] = f.Secret
		}
	}
	return m
}()

// classifyEnvKey reports whether ConfigSchema declares key as credential material
// and whether it knows the key at all.
func classifyEnvKey(key string) (secret, known bool) {
	secret, known = envKeySecrecy[strings.ToUpper(key)]
	return secret, known
}

// environmentSnapshot collects the CAMUNDA_*/ZEEBE_* environment for support
// diagnostics. Redaction is driven by the ConfigSchema Secret declarations for the
// variables it knows; the diag package's name heuristic only covers the rest.
func environmentSnapshot(environ []string) map[string]string {
	return diag.EnvironmentSnapshotWithSecrets(environ, classifyEnvKey)
}
