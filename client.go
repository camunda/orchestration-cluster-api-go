package camunda

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/auth"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/backpressure"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/diag"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/falcon"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/retry"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/transport"
)

// CamundaClient is the ergonomic entry point to the Camunda 8 Orchestration
// Cluster API. It wraps the generated REST client with configuration,
// authentication, adaptive backpressure, and transient retry. Its per-operation
// methods are generated in facade_generated.go.
type CamundaClient struct {
	// cfg is the caller's configuration as given, returned by Config(), so
	// later mutations (e.g. WorkerDefaults) still take effect.
	cfg *Config
	// tls holds the TLS material with file paths resolved to their contents
	// (read once in New); nil when unresolved. A pointer, so formatting the
	// client with %v/%+v/%#v prints an address, never the cached key PEM.
	tls    *TLSConfig
	raw    *camundaapi.APIClient
	logger *diag.Logger
	// traceScope identifies this client in job-command traces, so command
	// reservations are per cluster, job key and lease token.
	traceScope uint64
	bp         *backpressure.Manager
	limiter    *backpressure.InitiationLimiter
	clock      Clock
	random     Random
	// auth is the client-scoped kernel auth backoff shared by all workers.
	auth *authGate

	// pool is the SDK-owned base transport, sized from job-worker capacity;
	// nil when the user supplied WithTransport / WithHTTPClient.
	pool *sizedTransport
	// gate is the kernel transport pool every REST attempt is admitted
	// through; nil with WithHTTPClient.
	gate       *poolGate
	poolMu     sync.Mutex
	poolDemand int

	// cmdRetry and jobCmdRetry are copies of cfg.Retry and cfg.JobCommandRetry
	// taken when the client is built (see snapshotJobCommandConfig).
	cmdRetry    RetryConfig
	jobCmdRetry JobCommandRetryConfig

	// activations maps a job key to the newest *Job activated for it by one of
	// this client's workers (see trackActivation). A pointer keeps
	// CamundaClient comparable, which is part of its public API.
	activations *sync.Map

	// FALCON (nanobpmn command-stream) state, lazily resolved and shared for the
	// client's lifetime. falconMu guards it. falconLink is the kernel's link
	// machine for gateway discovery: up once a nano gateway is detected,
	// rest-only for good against stock Camunda, and rest-only until the kernel
	// probes again after a transient failure.
	falconMu            sync.Mutex
	falconLink          contract.FalconLink
	falconProbeDone     chan struct{} // non-nil while a probe is in flight; closed when it ends
	falconProbeCanceled bool          // last probe failed because the prober's own ctx ended
	falconCapsV         *falcon.Caps
	falconDialer        *falcon.Dialer
	// falconProd is the shared create producer, and falconProdLink its link
	// machine while there is none. falconProdMu guards both.
	falconProdMu      sync.Mutex
	falconProd        *falcon.Producer
	falconProdLink    contract.FalconLink
	falconProdProbing bool // a re-probe is in flight; creates use REST meanwhile
}

// New resolves configuration from environment variables and options, then builds
// a ready-to-use client. Options take precedence over the environment.
func New(opts ...Option) (*CamundaClient, error) {
	cfg, err := LoadConfig(opts...)
	if err != nil {
		return nil, err
	}
	return newFromConfig(cfg)
}

func newFromConfig(cfg *Config) (*CamundaClient, error) {
	userCfg := cfg
	var resolvedTLS TLSConfig
	tlsResolved := false
	if cfg.HTTPClient == nil && cfg.Transport == nil {
		// Read TLS files exactly once: every later consumer (REST transport,
		// OAuth client, gRPC dial, weak-key inspection) uses these bytes, so a
		// path that can only be read once (e.g. a FIFO) never blocks a reread.
		resolved, err := resolveTLSMaterial(cfg.TLS)
		if err != nil {
			return nil, err
		}
		resolvedTLS, tlsResolved = resolved, true
		c := *cfg
		c.TLS = resolved
		cfg = &c
	}
	// Resolve the clock before any collaborator, so they all share one timeline.
	clk := cfg.Clock
	if clk == nil {
		clk = LiveClock{}
	}
	rnd := cfg.Random
	if rnd == nil {
		rnd = LiveRandom{}
	}

	authT, err := buildAuthTransport(cfg, clk)
	if err != nil {
		return nil, err
	}
	base, err := buildBaseTransport(cfg)
	if err != nil {
		return nil, err
	}
	var pool *sizedTransport
	var gate *poolGate
	if base != nil {
		// Every REST attempt is admitted through the kernel transport pool;
		// an SDK-owned transport is also sized from it.
		// The gate times real I/O, so it uses the wall clock, never the
		// injected (possibly engine-driven) cadence clock.
		gate = newPoolGate(nil, LiveClock{}, poolCap(cfg), cfg.PoolOverflow, cfg.PoolMaxWait)
		if tr, ok := base.(*http.Transport); ok && cfg.Transport == nil {
			pool = newSizedTransport(tr, gate, cfg.MaxIdleConnsPinned, cfg.MaxIdleConnsPerHostPinned)
			base = pool
		} else if ok {
			// A caller transport keeps its settings, but admission must not
			// exceed its MaxConnsPerHost, or calls past it queue inside
			// net/http beyond the overflow policy.
			gate.bound(tr.MaxConnsPerHost)
		}
		gate.base = base
		base = gate
	}
	bp := backpressure.New(backpressureProfile(cfg.BackpressureProfile), clk)
	// The limiter's wait is real time, like the pool's.
	limiter := backpressure.NewInitiationLimiter(cfg.InitiationLimit.MaxInFlight, cfg.InitiationLimit.Block, cfg.InitiationLimit.MaxWait, LiveClock{})
	// The client is built after the transport chain, which logs through it.
	cc := &CamundaClient{logger: diag.New(logLevel(cfg.LogLevel), logOutput, clk), traceScope: retry.NewScope(), falconLink: contract.NewDefaultFalconLink(), falconProdLink: contract.NewDefaultFalconLink(), activations: new(sync.Map), auth: newAuthGate(clk)}
	if cfg.HTTPClient == nil && cfg.Transport == nil {
		// A custom HTTP client or transport bypasses SDK TLS setup for REST.
		// The gRPC stream worker still dials with the SDK TLS material, so
		// grpcConn inspects it at dial time in that case.
		logWeakTLSKeys(cc.logger, cfg.TLS)
	}

	rt := transport.New(transport.Options{
		Base:                        base,
		Auth:                        authT,
		Retry:                       retry.Config{MaxAttempts: cfg.Retry.MaxAttempts, BaseDelay: cfg.Retry.BaseDelay, MaxDelay: cfg.Retry.MaxDelay},
		Backpressure:                bp,
		Classify:                    signalClass,
		Limiter:                     limiter,
		NonIdempotent:               isJobCommand,
		RetryUnknownOutcome:         cfg.RetryUnknownOutcome,
		Initiating:                  isInitiatingCall,
		RetryInitiationBackpressure: cfg.RetryInitiationBackpressure,
		OnSettled:                   func(req *http.Request, status, attempts int) { logJobCommandSettled(cc.logger, req, status, attempts) },
	}, clk, rnd)

	oc := camundaapi.NewConfiguration()
	oc.UserAgent = userAgent(cfg)
	if cfg.HTTPClient != nil {
		// A user-supplied HTTP client is used as-is: the SDK's retry,
		// backpressure, auth, and TLS layers are bypassed (see WithHTTPClient).
		// Only the job-command trace wraps it, so a command sent through it
		// is still attributed to the command (it adds no retries or auth).
		hc := *cfg.HTTPClient
		if cfg.AuthStrategy == AuthBearer {
			// A static bearer token is applied even on a caller-supplied
			// client, so BEARER means "every request carries the token".
			inner := hc.Transport
			if inner == nil {
				inner = http.DefaultTransport
			}
			hc.Transport = &auth.Transport{Base: inner, Strategy: auth.Bearer, BearerToken: cfg.BearerToken}
		}
		// The identity layer keeps a transport error's lease identity, as in
		// the SDK chain.
		// A supplied RoundTripper may omit Response.Request; restore it so the
		// error mapping (backpressure, request identity) sees the request.
		hc.Transport = authObserver{gate: cc.auth, base: &retry.IdentityTransport{Base: &retry.TraceTransport{Base: requestRestorer{base: &retry.PreSendTracer{Base: hc.Transport}}, IsJobCommand: isJobCommand, Scope: cc.traceScope, NoRetry: true}}}
		oc.HTTPClient = &hc
	} else {
		oc.HTTPClient = &http.Client{CheckRedirect: checkRedirect, Transport: authObserver{gate: cc.auth, base: &retry.TraceTransport{Base: rt, IsJobCommand: isJobCommand, Scope: cc.traceScope}}}
	}
	oc.Servers = camundaapi.ServerConfigurations{{URL: v2BaseURL(cfg.RestAddress, cfg.ExactRestAddress)}}
	if err := rebaseOperationServers(oc, cfg); err != nil {
		return nil, err
	}

	cc.cfg = userCfg
	if tlsResolved {
		t := resolvedTLS
		cc.tls = &t
	}
	cc.snapshotJobCommandConfig()
	cc.raw = camundaapi.NewAPIClient(oc)
	cc.bp = bp
	cc.limiter = limiter
	cc.clock = clk
	cc.random = rnd
	cc.pool = pool
	cc.gate = gate
	return cc, nil
}

// Clock returns the clock this client resolves cadence through.
func (c *CamundaClient) Clock() Clock { return c.clock }

// Random returns the source this client draws jitter from.
func (c *CamundaClient) Random() Random { return c.random }

// Raw returns the underlying generated client for operations or options not yet
// surfaced on the ergonomic facade.
func (c *CamundaClient) Raw() *camundaapi.APIClient { return c.raw }

// Config returns the resolved configuration.
func (c *CamundaClient) Config() *Config {
	return c.cfg
}

// tlsMaterial returns the TLS material with file paths resolved to their
// contents, reusing the bytes New read so files are never reread.
func (c *CamundaClient) tlsMaterial() (TLSConfig, error) {
	if c.tls != nil {
		return *c.tls, nil
	}
	return resolveTLSMaterial(c.cfg.TLS)
}

// resolvedConfig returns a copy of the caller's current configuration with
// TLS file paths replaced by the material New already read.
func (c *CamundaClient) resolvedConfig() (*Config, error) {
	t, err := c.tlsMaterial()
	if err != nil {
		return nil, err
	}
	cfg := *c.cfg
	cfg.TLS = t
	return &cfg, nil
}

// wrapError maps a generated-client error and its HTTP response into the SDK's
// error taxonomy: an *APIError for non-success HTTP responses, otherwise the
// underlying transport error.
func (c *CamundaClient) wrapError(resp *http.Response, err error) error {
	if err == nil {
		return nil
	}
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	if status >= 400 {
		body := ""
		var apiErr *camundaapi.GenericOpenAPIError
		if errors.As(err, &apiErr) {
			body = string(apiErr.Body())
		} else {
			// The generated client returns the raw error when it cannot read
			// the response body (truncated or reset). Keep it: the caller
			// cannot tell what the server answered.
			rbe := &ResponseBodyError{Status: status, Err: err}
			retry.AttachResponseReadError(resp, rbe)
			return initiationError(resp, status, rbe)
		}
		mapped := &APIError{Status: status, Body: body}
		// After a redirect resp.Request is the last hop (another URL, maybe
		// another method): record the original command the caller sent, so
		// the error keeps its identity and an unknown outcome is never
		// mistaken for a handler failure.
		if orig := retry.OriginalRequest(resp.Request); orig != nil && orig.URL != nil {
			mapped.requestURL = orig.URL.String()
			mapped.requestMethod = orig.Method
			mapped.requestLeaseToken, mapped.requestTokenKnown = retry.RequestLeaseToken(orig)
			mapped.requestTrace, mapped.requestTraceKnown = retry.FromContext(orig.Context()), true
		}
		retry.AttachResponseError(resp, mapped)
		return initiationError(resp, status, mapped)
	}
	// A 2xx/3xx with an error (e.g. a truncated body): the command may have
	// been applied, so record the error and mark the traced command failed.
	// A body-read failure is wrapped in *ResponseBodyError, as for 4xx/5xx.
	if resp == nil {
		switch {
		case retry.IsUnknownOutcomeError(err):
			return &OutcomeUnknownError{Err: err}
		case errors.Is(err, backpressure.ErrInitiationLimit):
			return &BackpressureError{Err: err}
		case c.cfg != nil && c.cfg.HTTPClient != nil && lostInitiation(err):
			// A supplied client has no SDK retry layer to mark the error.
			return &OutcomeUnknownError{Err: err}
		}
		return err
	}
	var apiErr *camundaapi.GenericOpenAPIError
	if errors.As(err, &apiErr) {
		// The body arrived but did not decode: for an initiating call the
		// result is as lost as with a truncated body.
		retry.AttachResponseReadError(resp, err)
		return initiationError(resp, status, err)
	}
	rbe := &ResponseBodyError{Status: status, Err: err}
	retry.AttachResponseReadError(resp, rbe)
	return initiationError(resp, status, rbe)
}

func buildAuthTransport(cfg *Config, clk auth.Clock) (*auth.Transport, error) {
	switch cfg.AuthStrategy {
	case AuthOAuth:
		ts, err := newOAuthTokenSource(cfg, clk)
		if err != nil {
			return nil, err
		}
		return &auth.Transport{Strategy: auth.OAuth, TokenSource: ts}, nil
	case AuthBasic:
		return &auth.Transport{
			Strategy:      auth.Basic,
			BasicUsername: cfg.BasicAuthUsername,
			BasicPassword: cfg.BasicAuthPassword,
		}, nil
	case AuthBearer:
		return &auth.Transport{Strategy: auth.Bearer, BearerToken: cfg.BearerToken}, nil
	default:
		return &auth.Transport{Strategy: auth.None}, nil
	}
}

// newOAuthTokenSource builds the OAuth token source from cfg. Every token
// source in the SDK (REST, gRPC streaming, Falcon) is built here so each one
// uses oauthHTTPClient and gets the same TLS material and transport.
func newOAuthTokenSource(cfg *Config, clk auth.Clock) (*auth.TokenSource, error) {
	hc, err := oauthHTTPClient(cfg)
	if err != nil {
		return nil, err
	}
	return auth.NewTokenSource(auth.OAuthConfig{
		TokenURL:     cfg.OAuthURL,
		ClientID:     cfg.ClientID,
		ClientSecret: cfg.ClientSecret,
		Audience:     cfg.TokenAudience,
		Scope:        cfg.OAuthScope,
		CacheDir:     cfg.OAuthCacheDir,
		UserAgent:    userAgent(cfg),
		HTTPClient:   hc,
	}, clk), nil
}

// oauthHTTPClient returns the HTTP client the OAuth token source uses. The token
// endpoint gets the same TLS material (custom CA, mTLS client certificate) as
// REST, and a caller-supplied WithTransport (proxy, dialer, CA) is honoured, so
// a private-CA or mTLS deployment can fetch tokens. Under WithHTTPClient the SDK
// auth layer is bypassed for REST; the token client then falls back to the
// default.
func oauthHTTPClient(cfg *Config) (*http.Client, error) {
	const timeout = 30 * time.Second
	if cfg.HTTPClient != nil {
		return &http.Client{Timeout: timeout}, nil
	}
	if cfg.Transport != nil {
		return &http.Client{Timeout: timeout, Transport: cfg.Transport}, nil
	}
	tlsConf, err := buildTLSConfig(cfg.TLS)
	if err != nil {
		return nil, err
	}
	tr, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, configErrorf("unexpected default transport type")
	}
	clone := tr.Clone()
	if tlsConf != nil {
		clone.TLSClientConfig = tlsConf
	}
	return &http.Client{Timeout: timeout, Transport: clone}, nil
}

// systemTLSConfig is the TLS config for a secure connection without SDK TLS
// material (system roots). Like buildTLSConfig it leaves CurvePreferences,
// CipherSuites and MaxVersion unset so Go negotiates its defaults, including the
// post-quantum hybrid X25519MLKEM768 key exchange (see pqtls_test.go).
func systemTLSConfig() *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS12}
}

// buildTLSConfig builds a *tls.Config from the configured TLS material, or nil
// when no TLS material is configured. It is shared by the REST base transport
// and the gRPC streaming worker.
func buildTLSConfig(t TLSConfig) (*tls.Config, error) {
	if !t.IsConfigured() {
		return nil, nil
	}
	if t.KeyPassphrase != "" {
		return nil, configErrorf("encrypted mTLS keys (CAMUNDA_MTLS_KEY_PASSPHRASE) are not supported yet")
	}
	tlsConf := systemTLSConfig()

	certPEM, err := pemBytes(t.Cert, t.CertPath)
	if err != nil {
		return nil, err
	}
	keyPEM, err := pemBytes(t.Key, t.KeyPath)
	if err != nil {
		return nil, err
	}
	if len(certPEM) > 0 && len(keyPEM) > 0 {
		pair, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return nil, configErrorf("invalid mTLS client certificate/key: %v", err)
		}
		tlsConf.Certificates = []tls.Certificate{pair}
	}

	caPEM, err := pemBytes(t.CA, t.CAPath)
	if err != nil {
		return nil, err
	}
	if len(caPEM) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, configErrorf("invalid mTLS CA certificate")
		}
		tlsConf.RootCAs = pool
	}
	return tlsConf, nil
}

// buildBaseTransport returns the base RoundTripper at the bottom of the SDK's
// transport chain. A user-supplied Config.Transport (WithTransport) wins and is
// used as-is. Otherwise the SDK builds its own *http.Transport by cloning
// http.DefaultTransport — never using the global default directly — and sizing
// its idle-connection pool from the resolved config (default 256/256 per host,
// replacing Go's 2-per-host behaviour that stalls job workers under
// concurrency; camunda/orchestration-cluster-api-go#162). Configured TLS
// material is applied on top.
//
// When Config.HTTPClient (WithHTTPClient) is set the SDK chain is never used,
// so no base transport is built: SDK TLS material is not loaded and
// http.DefaultTransport's concrete type is irrelevant (nil, nil is returned).
func buildBaseTransport(cfg *Config) (http.RoundTripper, error) {
	if cfg.HTTPClient != nil {
		return nil, nil
	}
	if cfg.Transport != nil {
		return cfg.Transport, nil
	}
	tlsConf, err := buildTLSConfig(cfg.TLS)
	if err != nil {
		return nil, err
	}
	tr, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, configErrorf("unexpected default transport type")
	}
	clone := tr.Clone()
	clone.MaxIdleConns = cfg.MaxIdleConns
	clone.MaxIdleConnsPerHost = cfg.MaxIdleConnsPerHost
	if tlsConf != nil {
		clone.TLSClientConfig = tlsConf
	}
	return clone, nil
}

// resolveTLSMaterial returns a copy of t with every file path replaced by the
// file's contents, so the material is read from disk once and all consumers
// see the same bytes.
func resolveTLSMaterial(t TLSConfig) (TLSConfig, error) {
	var err error
	read := func(inline, path *string) {
		if err != nil || *inline != "" || *path == "" {
			*path = ""
			return
		}
		var b []byte
		if b, err = pemBytes("", *path); err == nil {
			if len(b) == 0 {
				// An empty file must not silently disable TLS (which would
				// let the gRPC dial fall back to plaintext).
				err = configErrorf("TLS material %q is empty", *path)
				return
			}
			*inline, *path = string(b), ""
		}
	}
	read(&t.Cert, &t.CertPath)
	read(&t.Key, &t.KeyPath)
	read(&t.CA, &t.CAPath)
	return t, err
}

// pemBytes returns inline PEM if set, else the contents of path, else nil.
func pemBytes(inline, path string) ([]byte, error) {
	if inline != "" {
		return []byte(inline), nil
	}
	if path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, configErrorf("reading TLS material %q: %v", path, err)
		}
		return b, nil
	}
	return nil, nil
}

// isJobCommand reports whether a request is a job command (POST
// /jobs/{key}/completion, /failure or /error). Job commands are not idempotent:
// a replay after an applied-but-lost response gets 404, so they are retried only
// when the server says the command was not applied (429, 503) or the connection
// failed before the request was sent.
func isJobCommand(req *http.Request) bool {
	if req.Method != http.MethodPost {
		return false
	}
	return isJobCommandPath(req.URL.Path)
}

// isTopLevelResource reports whether path ends in the top-level collection
// name, and not in a same-named sub-resource such as
// /process-definitions/statistics/process-instances (a read-only query).
func isTopLevelResource(p, name string) bool {
	segs := strings.Split(strings.TrimSuffix(p, "/"), "/")
	n := len(segs)
	return n >= 1 && segs[n-1] == name && (n < 2 || segs[n-2] != "statistics")
}

// isInitiatingCall matches the initiating calls: POST /process-instances,
// /deployments, /messages/publication and /signals/broadcast. On 429 / 503
// they fail fast with a *BackpressureError unless retryInitiationBackpressure
// allows a retry.
func isInitiatingCall(req *http.Request) bool {
	return req.Method == http.MethodPost && isInitiatingPath(req.URL.Path)
}

func isInitiatingPath(p string) bool {
	segs := strings.Split(strings.TrimSuffix(p, "/"), "/")
	n := len(segs)
	switch {
	case isTopLevelResource(p, "process-instances") || isTopLevelResource(p, "deployments"):
		return true
	case n >= 2 && segs[n-2] == "messages" && segs[n-1] == "publication":
		return true
	case n >= 2 && segs[n-2] == "signals" && segs[n-1] == "broadcast":
		return true
	}
	return false
}

// requestRestorer sets Response.Request when a supplied RoundTripper omits it.
type requestRestorer struct{ base http.RoundTripper }

func (r requestRestorer) RoundTrip(req *http.Request) (*http.Response, error) {
	base := r.base
	if base == nil {
		base = http.DefaultTransport
	}
	sent := req
	// A supplied client's redirect hops are followed without the SDK's
	// redirect-body tracking, so an earlier hop of an initiating POST may
	// have been applied: record the hop's outcome as unknown, so a later
	// 429/503 is never reported as a "not applied" backpressure rejection.
	if req.Response != nil && req.Method == http.MethodPost {
		if orig := retry.OriginalRequest(req); orig != nil && orig.URL != nil && isInitiatingCall(orig) {
			// Mark the caller's recorder (not a shadowing one), so the
			// facade's outcome classification sees the uncertainty too.
			if ctx := retry.MarkUnknownOutcome(req.Context()); ctx != req.Context() {
				sent = req.WithContext(ctx)
			}
		}
	}
	resp, err := base.RoundTrip(sent)
	if resp != nil && (resp.Request == nil || resp.Request == req) {
		resp.Request = sent
	}
	// The redirect that turned an initiating POST into a GET (301/302/303) does
	// not say whether the POST was applied. A GET that ends without an answer
	// leaves that unknown; one that is answered keeps its own error.
	if err != nil && !errors.Is(err, context.Canceled) && req.Response != nil && req.Method != http.MethodPost {
		if orig := retry.OriginalRequest(req); orig != nil && orig.URL != nil && isInitiatingCall(orig) {
			sent = sent.WithContext(retry.MarkUnknownOutcome(sent.Context()))
		}
	}
	// Keep the evidence of an earlier hop on the error too: this hop may have
	// failed before it was sent.
	err = retry.UnknownOutcomeErr(sent.Context(), err)
	return resp, err
}

// CloseIdleConnections forwards to the wrapped transport.
func (r requestRestorer) CloseIdleConnections() {
	base := r.base
	if base == nil {
		base = http.DefaultTransport
	}
	if c, ok := base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

// initiationError types mapped, the error for resp, when resp answers an
// initiating call: an *OutcomeUnknownError when this or an earlier attempt may
// have been applied, a *BackpressureError for a definitive 429/503 rejection.
// Every other error is returned as is.
func initiationError(resp *http.Response, status int, mapped error) error {
	req := resp.Request
	if req == nil {
		return mapped
	}
	orig := retry.OriginalRequest(req)
	if orig.URL == nil || !isInitiatingCall(orig) {
		return mapped
	}
	// A 2xx error is a lost result: the call was applied, but the caller cannot
	// tell what it created.
	unknown := retry.IsUnknownOutcomeStatus(status) || status >= 200 && status <= 299
	for r := req; r != nil && !unknown; {
		unknown = retry.UnknownOutcomeRecorded(r.Context())
		if r.Response == nil {
			break
		}
		r = r.Response.Request
	}
	switch {
	case unknown:
		return &OutcomeUnknownError{Status: status, Err: mapped}
	case retry.IsBackpressureStatus(status) && req.Method == http.MethodPost:
		// A 303 (or 301/302) turns the POST into a GET; a 429/503 from that
		// GET says nothing about whether the POST was applied.
		return &BackpressureError{Status: status, Err: mapped}
	}
	return mapped
}

// checkRedirect is net/http's default redirect policy (at most 10 requests),
// and keeps an initiating call's limiter slot for the hop it accepts. A hop to
// a job command is left out: the trace layer may refuse it before the limiter
// sees it, and the slot would never be freed.
func checkRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}
	if !isJobCommand(req) {
		transport.KeepSlotOnRedirect(req)
	}
	return nil
}

// lostInitiation reports whether err, a transport error with no response, left
// the outcome of an initiating call unknown: the call was handed to the HTTP
// client, and nothing proves that it was not sent. Cancellation by the caller
// is reported as is, as on the SDK's own transport. The evidence is also read
// from the error's request, not only from a transport marker, because
// http.Client drops the transport's error when its own Timeout expires.
func lostInitiation(err error) bool {
	if retry.IsNotSentError(err) || errors.Is(err, context.Canceled) {
		return false
	}
	var sent interface{ SDKRequest() (method, url string) }
	if !errors.As(err, &sent) {
		return false
	}
	method, rawURL := sent.SDKRequest()
	u, perr := url.Parse(rawURL)
	return perr == nil && isInitiatingCall(&http.Request{Method: method, URL: u})
}

// isJobCommandPath matches the final path segments /jobs/{key}/{command}, so a
// proxy base path containing "/jobs/" (e.g. /jobs/proxy/user-tasks/1/completion)
// is not mistaken for a job command.
func isJobCommandPath(p string) bool {
	_, ok := jobCommandRPC(p)
	return ok
}

// jobCommandRPC returns the kernel's RPC kind of a job-command path.
func jobCommandRPC(p string) (contract.RPC, bool) {
	segs := strings.Split(strings.TrimSuffix(p, "/"), "/")
	n := len(segs)
	if n < 3 || segs[n-3] != "jobs" || segs[n-2] == "" {
		return 0, false
	}
	switch segs[n-1] {
	case "completion":
		return contract.RPCComplete, true
	case "failure":
		return contract.RPCFail, true
	case "error":
		return contract.RPCThrow, true
	}
	return 0, false
}

// isUserTaskCompletionPath matches the final path segments
// /user-tasks/{key}/completion.
func isUserTaskCompletionPath(p string) bool {
	segs := strings.Split(strings.TrimSuffix(p, "/"), "/")
	n := len(segs)
	return n >= 3 && segs[n-3] == "user-tasks" && segs[n-2] != "" && segs[n-1] == "completion"
}

// exemptDrainOps reports whether a request is a drain operation (job
// completion/failure/error, user-task completion, probe activation and answers)
// that should bypass the backpressure gate.
func exemptDrainOps(req *http.Request) bool {
	p := req.URL.Path
	if rpc, ok := jobCommandRPC(p); ok {
		return !contract.UsesBackpressureGate(rpc)
	}
	if isUserTaskCompletionPath(p) {
		return true
	}
	// Probe activation and answers. createProbe holds its permit until a worker
	// answers, and an activation long poll holds one while it waits for a probe, so
	// at the limiter's one-permit floor either could starve the other, and a gated
	// answer could miss its probe's deadline and be rejected with a 404. The probe
	// could then never complete on one client. Answering finishes work a worker
	// already activated, like completing a job, and activation is what delivers the
	// work to answer. createProbe stays gated: it is the initiating call.
	if strings.HasSuffix(p, "/probes/activation") ||
		(strings.Contains(p, "/probes/") && strings.HasSuffix(p, "/answer")) {
		return true
	}
	return false
}

// signalClass is the contract's class of a request, which decides its route
// (contract.RouteOf): initiating calls answer to the caller, drains to nobody,
// and every other call uses the HTTP gate. A redirect hop keeps the class of
// the call it continues.
func signalClass(req *http.Request) contract.SignalClass {
	if orig := retry.OriginalRequest(req); orig != nil && orig.URL != nil {
		req = orig
	}
	switch {
	case isInitiatingCall(req):
		return contract.SignalInitiation
	case exemptDrainOps(req):
		return contract.SignalExempt
	}
	return contract.SignalActivation
}

// v2BaseURL ensures the REST base address targets the /v2 API root. When exact
// is true the caller has opted out of suffix normalization (see
// Config.ExactRestAddress) and the address is returned verbatim (trimmed of a
// trailing slash) so gateway/reverse-proxy fronted deployments can use a base
// path that does not follow the .../v2 convention.
func v2BaseURL(addr string, exact bool) string {
	addr = strings.TrimRight(addr, "/")
	if exact {
		return addr
	}
	if strings.HasSuffix(addr, "/v2") {
		return addr
	}
	return addr + "/v2"
}

// OperationServerOrigin derives the origin (scheme://host[:port]) that
// operation-level servers — the cluster-admin /cluster/v2/* operations, whose
// spec template is "{schema}://{host}:{port}" with no path — resolve against.
// It is the configured REST address with any base path stripped: the spec paths
// for these operations already carry their own prefix, so appending the REST
// base path (/v2, or a gateway-fronted path under ExactRestAddress) would
// double it. The origin is serialized through url.URL, not concatenated, so an
// IPv6 literal keeps its brackets and a scoped literal keeps its
// percent-escaped zone identifier (url.Parse decodes %25 in u.Host; a plain
// scheme+"://"+host join would emit an invalid URL containing a raw "%eth0").
// A REST address that is not a valid http(s) URL is an error, never a
// best-guess origin.
func OperationServerOrigin(restAddress string, exact bool) (string, error) {
	u, err := url.Parse(v2BaseURL(restAddress, exact))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", configErrorf("CAMUNDA_REST_ADDRESS %q is not a valid http(s) URL", restAddress)
	}
	return (&url.URL{Scheme: u.Scheme, Host: u.Host}).String(), nil
}

// rebaseOperationServers rewrites every operation-level server the generator
// registered on cfg (the cluster-admin operations) so it resolves against the
// configured REST address instead of the spec template defaults
// (http://localhost:8080). The URL template itself ("{schema}://{host}:{port}")
// is retained and only the variable *defaults* are rebased onto the configured
// origin, so the context-based override mechanisms — ContextServerVariables and
// ContextOperationServerVariables — keep working: a caller that supplies
// variables via context still replaces the {schema}/{host}/{port} placeholders
// at request time. An entry whose template does not carry the expected
// variables is an error (fail closed), never silently left pointing at the
// spec defaults.
func rebaseOperationServers(oc *camundaapi.Configuration, cfg *Config) error {
	if len(oc.OperationServers) == 0 {
		return nil
	}
	origin, err := OperationServerOrigin(cfg.RestAddress, cfg.ExactRestAddress)
	if err != nil {
		return err
	}
	u, err := url.Parse(origin) // OperationServerOrigin already validated it
	if err != nil {
		return err
	}
	for name, servers := range oc.OperationServers {
		for i := range servers {
			if err := rebaseServerVariables(&servers[i], u); err != nil {
				return fmt.Errorf("operation server %q: %w", name, err)
			}
		}
		oc.OperationServers[name] = servers
	}
	return nil
}

// rebaseServerVariables rewrites the schema/host/port variable defaults of one
// server entry to the components of origin. It fails closed when the entry's
// URL template does not declare all three variables: leaving such an entry
// untouched would silently keep it on the spec defaults (localhost:8080),
// which is exactly the defect this function exists to remove.
func rebaseServerVariables(server *camundaapi.ServerConfiguration, origin *url.URL) error {
	port := origin.Port()
	if port == "" {
		switch origin.Scheme {
		case "https":
			port = "443"
		default:
			port = "80"
		}
	}
	defaults := map[string]string{
		"schema": origin.Scheme,
		"host":   hostVariableDefault(origin),
		"port":   port,
	}
	for name, value := range defaults {
		v, ok := server.Variables[name]
		if !ok || !strings.Contains(server.URL, "{"+name+"}") {
			return configErrorf("URL template %q does not declare a {%s} variable; cannot rebase it onto the configured REST address", server.URL, name)
		}
		v.DefaultValue = value
		server.Variables[name] = v
	}
	return nil
}

// hostVariableDefault renders origin's host as a URL-authority host fragment
// for the {host} variable default. url.URL.Hostname strips IPv6 brackets and
// decodes every %XX escape in the zone identifier, so a raw Hostname()
// default would resolve the retained template to an invalid authority
// ("http://::1:9999", or a zone containing a raw "%"/" "). An IPv6 literal
// (identified by the colons a reg-name can never contain) is re-serialized
// through url.URL — the same escaping authority OperationServerOrigin uses —
// which re-wraps it in brackets and percent-escapes the zone delimiter *and*
// any escaped characters within the zone name; the scheme-less URL carries a
// "//" prefix that the fragment must not keep. Anything else is already a
// valid host fragment.
func hostVariableDefault(origin *url.URL) string {
	host := origin.Hostname()
	if !strings.Contains(host, ":") {
		return host
	}
	return strings.TrimPrefix((&url.URL{Host: "[" + host + "]"}).String(), "//")
}

func backpressureProfile(p BackpressureProfile) backpressure.Profile {
	if p == ProfileLegacy {
		return backpressure.Legacy
	}
	return backpressure.Balanced
}

func logLevel(l LogLevel) diag.Level {
	switch l {
	case LogOff:
		return diag.LevelOff
	case LogError:
		return diag.LevelError
	case LogWarn:
		return diag.LevelWarn
	case LogDebug:
		return diag.LevelDebug
	case LogTrace:
		return diag.LevelTrace
	default:
		return diag.LevelInfo
	}
}
