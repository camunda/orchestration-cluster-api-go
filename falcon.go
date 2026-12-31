package camunda

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"time"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/auth"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/backpressure"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/falcon"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/retry"
)

// falconDetectTimeout bounds a single topology probe.
const falconDetectTimeout = 10 * time.Second

// falconCaps probes the gateway for nanobpmn command-stream support, returning nil
// for stock Camunda or when FALCON is disabled. A definitive result (nano detected
// or confirmed stock) is cached for the client's lifetime; a transient probe
// failure is retried on a later call, once the kernel's link machine probes again. The probe
// honours the caller's context (bounded by falconDetectTimeout), so a short request
// deadline can't make it exceed the caller's budget; because a ctx-canceled probe
// is treated as transient, a brief first deadline never permanently forces REST.
// Callers that arrive while a probe is in flight wait for its result (bounded by
// falconDetectTimeout and ctx) instead of falling back to REST.
func (c *CamundaClient) falconCaps(ctx context.Context) *falcon.Caps {
	if !c.cfg.FalconEnabled() {
		return nil
	}
	// One deadline for the whole call, shared by waits and any re-probe, so
	// repeated cancelled probers can't stretch it past falconDetectTimeout.
	dctx, dcancel := context.WithTimeout(ctx, falconDetectTimeout)
	defer dcancel()
retry:
	c.falconMu.Lock()
	if c.falconResolvedLocked() {
		caps := c.falconCapsV
		c.falconMu.Unlock()
		return caps
	}
	// Another goroutine is already probing: wait for its result (bounded by
	// falconDetectTimeout and ctx) rather than returning nil, so concurrently
	// started workers don't lock themselves into REST polling (issue #240).
	if done := c.falconProbeDone; done != nil {
		c.falconMu.Unlock()
		select {
		case <-done:
		case <-dctx.Done():
			return nil
		}
		c.falconMu.Lock()
		caps, resolved, proberCanceled := c.falconCapsV, c.falconResolvedLocked(), c.falconProbeCanceled
		c.falconMu.Unlock()
		// The probe was aborted by the PROBER's own context (e.g. another
		// worker's Run ctx was cancelled) while ours is still live: that says
		// nothing about the gateway, so probe again ourselves rather than
		// inheriting the failure and staying on REST for good.
		if !resolved && proberCanceled && dctx.Err() == nil {
			goto retry
		}
		return caps // nil if the probe failed transiently or found stock Camunda
	}
	// After a transient failure the kernel says when to probe again; until
	// then, use REST.
	if c.falconLink.Phase == contract.LinkRestOnly &&
		c.stepFalconLinkLocked(contract.LinkTick).Action != contract.LinkActionDial {
		c.falconMu.Unlock()
		return nil
	}
	if c.falconDialer == nil {
		d, err := c.buildFalconDialer()
		if err != nil {
			c.logger.Warn("falcon dialer unavailable; using REST", "error", err)
			c.stepFalconLinkLocked(contract.LinkProbeUnsupported) // definitive
			c.falconMu.Unlock()
			return nil
		}
		c.falconDialer = d
	}
	done := make(chan struct{})
	c.falconProbeDone = done
	dialer := c.falconDialer
	c.falconMu.Unlock()

	// Probe WITHOUT holding the mutex; concurrent callers wait on done. Honour the
	// caller's context but cap it at falconDetectTimeout; a ctx-canceled probe is
	// transient and retried on a later call.
	caps, err := falcon.Detect(dctx, v2BaseURL(c.cfg.RestAddress, c.cfg.ExactRestAddress), c.falconProbeClient(dialer))

	c.falconMu.Lock()
	c.falconProbeDone = nil
	defer close(done)
	// Record whether the failure came from the prober's own ctx (not the
	// gateway), so waiters with a live ctx re-probe instead of inheriting it.
	c.falconProbeCanceled = err != nil && ctx.Err() != nil
	switch {
	case c.falconProbeCanceled:
		// Not a gateway failure: the machine stays probing, so a caller that
		// arrives before a waiter re-probes starts a fresh probe instead of
		// falling back to REST.
		c.falconMu.Unlock()
		return nil
	case err != nil:
		c.stepFalconLinkLocked(contract.LinkProbeRejected)
		c.falconMu.Unlock()
		c.logger.Debug("falcon detection failed; will retry", "error", err)
		return nil
	case caps == nil:
		c.stepFalconLinkLocked(contract.LinkProbeUnsupported) // confirmed stock
	default:
		c.stepFalconLinkLocked(contract.LinkProbeOk)
	}
	c.falconCapsV = caps
	c.falconMu.Unlock()
	if caps != nil {
		c.logger.Debug("falcon command stream detected", "endpoints", caps.Endpoints)
	}
	return caps
}

// stepFalconLinkLocked feeds the discovery link machine. The caller holds falconMu.
func (c *CamundaClient) stepFalconLinkLocked(ev contract.LinkEvent) contract.LinkOutput {
	out, next := c.falconLink.Step(ev, falcon.LinkNowMs(c.clock))
	c.falconLink = next
	return out
}

// falconResolvedLocked reports a definitive answer: a nano gateway or confirmed
// stock. The caller holds falconMu.
func (c *CamundaClient) falconResolvedLocked() bool {
	return c.falconLink.UsesFalcon() || c.falconStockLocked()
}

// falconStockLocked reports that the gateway will never be probed again. The
// caller holds falconMu.
func (c *CamundaClient) falconStockLocked() bool {
	return c.falconLink.Phase == contract.LinkRestOnly && !c.falconLink.Supported
}

// falconRejection is the link event for a nil answer from falconCaps.
func (c *CamundaClient) falconRejection() contract.LinkEvent {
	c.falconMu.Lock()
	defer c.falconMu.Unlock()
	if !c.cfg.FalconEnabled() || c.falconStockLocked() {
		return contract.LinkProbeUnsupported
	}
	return contract.LinkProbeRejected
}

// refreshFalconCaps probes the gateway again for a link the kernel is re-probing:
// a cached answer may name a stale path or broker endpoints.
func (c *CamundaClient) refreshFalconCaps(ctx context.Context) *falcon.Caps {
	c.falconMu.Lock()
	if c.falconProbeDone == nil && !c.falconStockLocked() {
		// Drop the old answer too: if this probe fails, callers waiting on it
		// must use REST rather than the endpoints it was meant to replace.
		c.falconLink, c.falconCapsV = contract.NewDefaultFalconLink(), nil
	}
	c.falconMu.Unlock()
	return c.falconCaps(ctx)
}

// buildFalconDialer constructs a WebSocket dialer whose HTTP client carries the
// SDK's TLS material (for wss://) and injects the configured authentication on
// both the topology probe and the WebSocket upgrade handshake.
//
// Caller-supplied plumbing is honoured so a required proxy, dialer, CA or
// custom auth is never bypassed: WithHTTPClient is honoured (the caller owns
// auth and TLS, exactly as for REST; only the User-Agent is added), and WithTransport replaces the SDK-built
// base transport underneath the SDK auth layer.
func (c *CamundaClient) buildFalconDialer() (*falcon.Dialer, error) {
	if c.cfg.HTTPClient != nil {
		// Keep the caller's client (auth, TLS, proxy, timeouts) but layer
		// the SDK User-Agent on top, on a shallow copy so the caller-owned
		// client is never mutated.
		hc := *c.cfg.HTTPClient
		base := hc.Transport
		if base == nil {
			base = http.DefaultTransport
		}
		ft := &falconAuthTransport{base: base, userAgent: userAgent(c.cfg)}
		if c.cfg.AuthStrategy == AuthBearer {
			// The static bearer token is applied on the caller's client too,
			// so the probe and WebSocket upgrade authenticate (as REST does).
			ft.header, _ = c.falconAuthHeader()
		}
		hc.Transport = ft
		return &falcon.Dialer{HTTPClient: &hc, Random: c.random, Clock: c.clock}, nil
	}
	if c.cfg.Transport != nil {
		header, err := c.falconAuthHeader()
		if err != nil {
			return nil, err
		}
		httpClient := &http.Client{Transport: &falconAuthTransport{base: c.cfg.Transport, header: header, userAgent: userAgent(c.cfg)}}
		return &falcon.Dialer{HTTPClient: httpClient, Random: c.random, Clock: c.clock}, nil
	}
	tlsMat, err := c.tlsMaterial()
	if err != nil {
		return nil, err
	}
	tlsConf, err := buildTLSConfig(tlsMat)
	if err != nil {
		return nil, err
	}
	tr, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, fmt.Errorf("camunda: cannot build falcon dialer: http.DefaultTransport is not *http.Transport")
	}
	base := tr.Clone()
	if tlsConf != nil {
		base.TLSClientConfig = tlsConf
	}

	header, err := c.falconAuthHeader()
	if err != nil {
		return nil, err
	}
	httpClient := &http.Client{Transport: &falconAuthTransport{base: base, header: header, userAgent: userAgent(c.cfg)}}
	return &falcon.Dialer{HTTPClient: httpClient, Random: c.random, Clock: c.clock}, nil
}

// falconAuthHeader returns a per-request header provider for the configured auth
// strategy, or nil when no auth is configured.
func (c *CamundaClient) falconAuthHeader() (func(context.Context) (http.Header, error), error) {
	switch c.cfg.AuthStrategy {
	case AuthOAuth:
		// Under WithHTTPClient/WithTransport the token client uses the
		// caller's plumbing and never reads SDK TLS files, so don't resolve them.
		rc := c.cfg
		if c.cfg.HTTPClient == nil && c.cfg.Transport == nil {
			var err error
			if rc, err = c.resolvedConfig(); err != nil {
				return nil, err
			}
		}
		ts, err := newOAuthTokenSource(rc, c.clock)
		if err != nil {
			return nil, err
		}
		return func(ctx context.Context) (http.Header, error) {
			tok, err := ts.Token(ctx)
			if err != nil {
				return nil, err
			}
			return http.Header{"Authorization": {"Bearer " + tok}}, nil
		}, nil
	case AuthBasic:
		cred := base64.StdEncoding.EncodeToString([]byte(c.cfg.BasicAuthUsername + ":" + c.cfg.BasicAuthPassword))
		return func(context.Context) (http.Header, error) {
			return http.Header{"Authorization": {"Basic " + cred}}, nil
		}, nil
	case AuthBearer:
		tok := c.cfg.BearerToken
		return func(context.Context) (http.Header, error) {
			return http.Header{"Authorization": {"Bearer " + tok}}, nil
		}, nil
	default:
		return nil, nil
	}
}

// falconProbeClient returns the HTTP client for the topology probe. The probe
// is a plain REST request, so whenever the SDK admits REST through its
// transport pool it goes through that same gate (cap, overflow policy and
// timing). Only the WebSocket upgrade keeps the dialer's separate client, as
// a hijacked connection must not hold a REST slot. A caller-supplied
// WithHTTPClient is used as-is, exactly as for REST.
func (c *CamundaClient) falconProbeClient(d *falcon.Dialer) *http.Client {
	if c.gate == nil || c.cfg.HTTPClient != nil {
		return d.HTTPClient
	}
	ft, ok := d.HTTPClient.Transport.(*falconAuthTransport)
	if !ok {
		return d.HTTPClient
	}
	probe := *ft
	probe.base = c.gate
	return &http.Client{Transport: &probe}
}

// falconAuthTransport injects an Authorization header (from header) onto every
// request before delegating to base. It returns base's response unchanged so the
// WebSocket library can hijack the underlying connection on a 101 upgrade.
type falconAuthTransport struct {
	base   http.RoundTripper
	header func(context.Context) (http.Header, error)
	// userAgent, when non-empty, is set as the User-Agent of every request.
	userAgent string
}

func (t *falconAuthTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if t.header != nil && !auth.SameOriginAsInitial(r) {
		// Cross-origin redirect: never forward credentials.
		r = r.Clone(r.Context())
		r.Header.Del("Authorization")
	} else if t.header != nil {
		h, err := t.header(r.Context())
		if err != nil {
			return nil, err
		}
		r = r.Clone(r.Context())
		for k, vs := range h {
			r.Header.Del(k)
			for _, v := range vs {
				r.Header.Add(k, v)
			}
		}
	}
	if t.userAgent != "" {
		r = r.Clone(r.Context())
		r.Header.Set("User-Agent", t.userAgent)
	}
	return t.base.RoundTrip(r)
}

// errFalconRestOnly reports that the kernel keeps creates on REST for now.
var errFalconRestOnly = errors.New("camunda: falcon link is down; using REST")

// falconProducer returns the shared, lazily-built create producer (one persistent,
// failover-capable link per client). When the link could not be established or was
// given up, creates use REST until the kernel's link machine probes again.
func (c *CamundaClient) falconProducer(ctx context.Context, caps *falcon.Caps) (*falcon.Producer, error) {
	c.falconProdMu.Lock()
	defer c.falconProdMu.Unlock()
	if c.falconProd != nil {
		link, gaveUp := c.falconProd.GaveUp()
		if !gaveUp {
			return c.falconProd, nil
		}
		c.logger.Info("falcon create link given up; using REST", "reprobeMs", link.ReprobeMs)
		c.falconProd.Close()
		c.falconProd, c.falconProdLink = nil, link
	}
	step := func(ev contract.LinkEvent) contract.LinkOutput {
		out, next := c.falconProdLink.Step(ev, falcon.LinkNowMs(c.clock))
		c.falconProdLink = next
		return out
	}
	if c.falconProdLink.Phase == contract.LinkRestOnly {
		if c.falconProdProbing || step(contract.LinkTick).Action != contract.LinkActionDial {
			return nil, errFalconRestOnly
		}
	} else if c.falconProdProbing {
		return nil, errFalconRestOnly
	} else {
		// First use: concurrent creates wait for the link.
		prod, err := falcon.StartProducer(caps.Endpoints, c.falconDialer, c.falconProdLink)
		if err != nil {
			step(contract.LinkProbeRejected)
			return nil, err
		}
		c.falconProd = prod
		return prod, nil
	}
	// Re-probe without the lock, so other creates carry on over REST.
	link := c.falconProdLink
	c.falconProdProbing = true
	c.falconProdMu.Unlock()
	var prod *falcon.Producer
	err := errFalconRestOnly
	rejection := contract.LinkProbeRejected
	if caps = c.refreshFalconCaps(ctx); caps != nil {
		prod, err = falcon.StartProducer(caps.Endpoints, c.falconDialer, link)
	} else {
		rejection = c.falconRejection()
	}
	c.falconProdMu.Lock()
	c.falconProdProbing = false
	if err != nil {
		step(rejection)
		return nil, err
	}
	c.falconProd = prod
	return prod, nil
}

// CreateProcessInstance creates (starts) a process instance.
//
// When the gateway advertises the FALCON command stream (a nanobpmn gateway) and
// FALCON is enabled, the create is routed over the credit-metered WebSocket
// command stream: a flood of creates queues on the client's submission-credit
// window instead of being shed with 503s. Against stock Camunda — or if the
// stream cannot be established — it falls back transparently to the REST endpoint.
//
// The variadic request-builder options apply only on the REST path.
//
// A create is not idempotent. On REST, when its outcome is unknown (HTTP 500,
// 502, 504 or another 5xx except 503, or a timeout or connection reset after
// the request was sent) it is not resent and an *OutcomeUnknownError is
// returned, so the caller can reconcile (e.g. search for the instance) before
// trying again. Failures before the send are still retried. Opt
// in to resending with Config.RetryUnknownOutcome
// (CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME, WithRetryUnknownOutcome) or per call
// with ContextWithRetryUnknownOutcome.
//
// A create answered 429 or 503 (backpressure) is not retried by default: it is
// sent once and a *BackpressureError is returned. Opt in to retrying it with
// the Retry backoff and budget with Config.RetryInitiationBackpressure
// (CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE, WithRetryInitiationBackpressure)
// or per call with ContextWithRetryInitiationBackpressure.
//
// Example:
//
//	instruction := camunda.ProcessInstanceCreationInstructionByIdAsProcessInstanceCreationInstruction(
//		camunda.NewProcessInstanceCreationInstructionById("order-process"))
//	result, err := client.CreateProcessInstance(ctx, instruction)
func (c *CamundaClient) CreateProcessInstance(ctx context.Context, body ProcessInstanceCreationInstruction, opts ...func(ApiCreateProcessInstanceRequest) ApiCreateProcessInstanceRequest) (*CreateProcessInstanceResult, error) {
	if c.cfg.HTTPClient == nil {
		// One slot covers the whole create, over the stream or REST.
		release, err := c.limiter.Acquire(ctx)
		if err != nil {
			return nil, c.wrapError(nil, err)
		}
		defer release()
		ctx = backpressure.WithInitiationAdmitted(ctx)
	}
	if caps := c.falconCaps(ctx); caps != nil {
		result, ok, err := c.createProcessInstanceFalcon(ctx, caps, body)
		if err != nil {
			return nil, err
		}
		if ok {
			return result, nil
		}
	}

	rctx, anyUnknown := retry.WithUnknownOutcomeRecorder(ctx)
	req := c.raw.ProcessInstanceAPI.CreateProcessInstance(rctx)
	req = req.ProcessInstanceCreationInstruction(body)
	for _, opt := range opts {
		req = opt(req)
	}
	// Default the tenant on the FINAL body, after the opts, so a body-replacing
	// opt (r.ProcessInstanceCreationInstruction(replacement)) cannot discard the
	// injected tenant. An explicit tenant on that final body still wins.
	if b := req.GetProcessInstanceCreationInstruction(); b != nil {
		req = req.ProcessInstanceCreationInstruction(c.withDefaultTenantProcessInstanceCreation(*b))
	}
	value, resp, err := req.Execute()
	return value, outcomeUnknownError(ctx, resp, err, c.wrapError(resp, err), anyUnknown.Load())
}

// falconCreateFields are the creation-instruction fields the command stream carries.
var falconCreateFields = map[string]bool{
	"ProcessDefinitionId":  true,
	"ProcessDefinitionKey": true,
	"TenantId":             true,
	"Variables":            true,
	"AwaitCompletion":      true,
	"FetchVariables":       true,
	"RequestTimeout":       true,
}

// falconUnsupportedField names the first set field of a creation-instruction variant
// that the command stream cannot carry, or "" if there is none. Fields a future spec
// adds are unsupported by default, so they route to REST instead of being dropped.
func falconUnsupportedField(variant any) string {
	v := reflect.ValueOf(variant).Elem()
	for i := 0; i < v.NumField(); i++ {
		f := v.Type().Field(i)
		if !f.IsExported() || falconCreateFields[f.Name] || v.Field(i).IsZero() {
			continue
		}
		// The stream always resolves the latest version, which is what -1 asks for.
		if f.Name == "ProcessDefinitionVersion" && v.Field(i).Elem().Int() == -1 {
			continue
		}
		return f.Name
	}
	return ""
}

// createProcessInstanceFalcon routes a create over the command stream. It returns
// (result, true, nil) on success, (nil, false, nil) to signal a transparent
// fall-back to REST (no producer link, or the create was not sent over it), or (nil, false, err) for
// a definitive failure (e.g. a non-2xx command result, mapped to *APIError).
func (c *CamundaClient) createProcessInstanceFalcon(ctx context.Context, caps *falcon.Caps, body camundaapi.ProcessInstanceCreationInstruction) (*camundaapi.CreateProcessInstanceResult, bool, error) {
	var (
		id      string
		key     string
		version *int32
		tenant  *string
		args    falcon.CreateArgs
	)
	switch {
	case body.ProcessInstanceCreationInstructionById != nil:
		b := body.ProcessInstanceCreationInstructionById
		if f := falconUnsupportedField(b); f != "" {
			c.logger.Debug("create sets a field the command stream cannot carry; using REST", "field", f)
			return nil, false, nil
		}
		id = b.ProcessDefinitionId.String()
		version = b.ProcessDefinitionVersion
		tenant = c.tenantIDOrDefault(b.TenantId)
		args = falcon.CreateArgs{
			ProcessDefinitionID: b.ProcessDefinitionId.String(),
			Variables:           b.Variables,
			AwaitCompletion:     b.AwaitCompletion != nil && *b.AwaitCompletion,
			FetchVariables:      b.FetchVariables,
		}
		if b.RequestTimeout != nil {
			args.RequestTimeoutMs = *b.RequestTimeout
		}
	case body.ProcessInstanceCreationInstructionByKey != nil:
		b := body.ProcessInstanceCreationInstructionByKey
		if f := falconUnsupportedField(b); f != "" {
			c.logger.Debug("create sets a field the command stream cannot carry; using REST", "field", f)
			return nil, false, nil
		}
		key = string(b.ProcessDefinitionKey)
		version = b.ProcessDefinitionVersion
		tenant = c.tenantIDOrDefault(b.TenantId)
		args = falcon.CreateArgs{
			ProcessDefinitionKey: key,
			Variables:            b.Variables,
			AwaitCompletion:      b.AwaitCompletion != nil && *b.AwaitCompletion,
			FetchVariables:       b.FetchVariables,
		}
		if b.RequestTimeout != nil {
			args.RequestTimeoutMs = *b.RequestTimeout
		}
	default:
		// Unknown union shape: let REST handle (and report) it.
		return nil, false, nil
	}
	// The effective tenant must reach the gateway, not just the result: an
	// explicit tenant always wins; with none set, the configured default applies.
	// When neither is present the tenantId is left absent so the gateway applies
	// its own default — sending the "<default>" marker would pin a literal tenant.
	if tenant != nil && *tenant != "" {
		args.TenantID = *tenant
	}

	prod, err := c.falconProducer(ctx, caps)
	if errors.Is(err, errFalconRestOnly) {
		return nil, false, nil
	}
	if err != nil {
		c.logger.Warn("falcon producer unavailable; falling back to REST", "error", err)
		return nil, false, nil
	}

	outcome, err := prod.Create(ctx, args)
	if err != nil {
		var re *falcon.RemoteError
		if errors.As(err, &re) {
			return nil, false, &APIError{Status: re.Status, Body: re.Body}
		}
		if errors.Is(err, falcon.ErrNotSent) {
			// Nothing was sent, so REST cannot create it twice.
			c.logger.Debug("falcon create not sent; using REST", "error", err)
			return nil, false, nil
		}
		return nil, false, err
	}

	// Build a REST-equivalent result by overlaying whatever the gateway's
	// commandResult body carries over request-derived defaults.
	var rb struct {
		ProcessDefinitionID      *string        `json:"processDefinitionId"`
		ProcessDefinitionKey     *string        `json:"processDefinitionKey"`
		ProcessDefinitionVersion *int32         `json:"processDefinitionVersion"`
		TenantID                 *string        `json:"tenantId"`
		Variables                map[string]any `json:"variables"`
		Tags                     []string       `json:"tags"`
		BusinessID               *string        `json:"businessId"`
	}
	_ = json.Unmarshal(outcome.Body, &rb)

	result := &camundaapi.CreateProcessInstanceResult{
		ProcessInstanceKey:   camundaapi.ProcessInstanceKey(outcome.ProcessInstanceKey),
		ProcessDefinitionId:  camundaapi.ProcessDefinitionId(id),
		ProcessDefinitionKey: camundaapi.ProcessDefinitionKey(key),
		Tags:                 []camundaapi.Tag{},
		BusinessId:           *camundaapi.NewNullableBusinessId(nil),
	}
	if rb.ProcessDefinitionID != nil && *rb.ProcessDefinitionID != "" {
		result.ProcessDefinitionId = camundaapi.ProcessDefinitionId(*rb.ProcessDefinitionID)
	}
	if rb.ProcessDefinitionKey != nil && *rb.ProcessDefinitionKey != "" {
		result.ProcessDefinitionKey = camundaapi.ProcessDefinitionKey(*rb.ProcessDefinitionKey)
	}
	switch {
	case rb.ProcessDefinitionVersion != nil:
		result.ProcessDefinitionVersion = *rb.ProcessDefinitionVersion
	case version != nil:
		result.ProcessDefinitionVersion = *version
	}
	switch {
	case rb.TenantID != nil && *rb.TenantID != "":
		result.TenantId = camundaapi.TenantId(*rb.TenantID)
	default:
		result.TenantId = camundaapi.TenantId(c.resolveTenant(tenant))
	}
	switch {
	case outcome.Variables != nil: // awaitCompletion output variables
		result.Variables = outcome.Variables
	case rb.Variables != nil:
		result.Variables = rb.Variables
	default:
		result.Variables = map[string]interface{}{}
	}
	if rb.Tags != nil {
		tags := make([]camundaapi.Tag, len(rb.Tags))
		for i, tg := range rb.Tags {
			tags[i] = camundaapi.Tag(tg)
		}
		result.Tags = tags
	}
	if rb.BusinessID != nil {
		bid := camundaapi.BusinessId(*rb.BusinessID)
		result.BusinessId = *camundaapi.NewNullableBusinessId(&bid)
	}
	return result, true, nil
}

// resolveTenant resolves the tenant shown on a synthesized create result: the
// tenant the instruction carried (already defaulted by tenantIDOrDefault), then
// the configured default, then the server-side default marker. It is only a
// display fallback for the result; the create frame always carries the
// effective default tenant.
func (c *CamundaClient) resolveTenant(provided *string) string {
	if provided != nil && *provided != "" {
		return *provided
	}
	if c.cfg.DefaultTenantID != "" {
		return c.cfg.DefaultTenantID
	}
	return "<default>"
}

// CloseIdleConnections forwards to the base transport so
// http.Client.CloseIdleConnections reaches the wrapped pool.
func (t *falconAuthTransport) CloseIdleConnections() {
	if c, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}
