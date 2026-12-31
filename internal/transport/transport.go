// Package transport assembles the SDK's http.RoundTripper chain and provides the
// backpressure-observing transport. The chain, from outermost to innermost, is:
//
//	backpressure -> retry -> auth -> base
//
// so a single backpressure permit covers a whole logical request (including its
// retries), auth is re-applied on every retry attempt, and the manager observes
// the final response to update its severity.
package transport

import (
	"net/http"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/auth"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/backpressure"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/retry"
)

// Options configures the RoundTripper chain.
type Options struct {
	// Base is the innermost RoundTripper. If nil, http.DefaultTransport is used.
	Base http.RoundTripper
	// Auth applies authentication. If nil, no auth layer is inserted.
	Auth *auth.Transport
	// Retry is the transient-error retry policy.
	Retry retry.Config

	// Backpressure is the adaptive backpressure manager. If nil, no gating layer
	// is inserted.
	Backpressure *backpressure.Manager
	// Classify gives a request its signal class, which decides through
	// contract.RouteOf whether it uses the gate. If nil, every request is an
	// activation-class call (gated).
	Classify func(*http.Request) contract.SignalClass
	// Limiter is the opt-in initiation limiter. If nil, initiating calls are
	// not limited.
	Limiter *backpressure.InitiationLimiter
	// NonIdempotent marks requests (job commands) that are retried only when
	// the server says they were not applied; see retry.Transport.NonIdempotent.
	NonIdempotent func(*http.Request) bool
	// Initiating, RetryUnknownOutcome and RetryInitiationBackpressure are passed
	// to the retry layer; see retry.Transport.Initiating.
	Initiating                  func(*http.Request) bool
	RetryUnknownOutcome         bool
	RetryInitiationBackpressure bool
	// OnSettled is passed to retry.Transport.OnSettled.
	OnSettled func(req *http.Request, status, attempts int)
}

// New builds the RoundTripper chain described in the package doc. clock and
// random are positional so a caller cannot silently omit them and leave retry
// backoff on real time or ambient randomness.
func New(o Options, clock retry.Clock, random retry.Random) http.RoundTripper {
	inner := o.Base
	if inner == nil {
		inner = http.DefaultTransport
	}
	inner = &retry.PreSendTracer{Base: inner}
	if o.Auth != nil {
		o.Auth.Base = inner
		inner = o.Auth
	}
	inner = &retry.Transport{Base: inner, Cfg: o.Retry, Clock: clock, Random: random, NonIdempotent: o.NonIdempotent, OnSettled: o.OnSettled,
		Initiating: o.Initiating, RetryUnknownOutcome: o.RetryUnknownOutcome, RetryInitiationBackpressure: o.RetryInitiationBackpressure}
	if o.Backpressure != nil {
		inner = &BackpressureTransport{Base: inner, Mgr: o.Backpressure, Classify: o.Classify, Limiter: o.Limiter}
	}
	return &retry.IdentityTransport{Base: inner}
}

// BackpressureTransport routes each request by its signal class
// (contract.RouteOf): activation-class calls are gated by the manager and feed
// it their outcome, initiating calls go through the opt-in initiation limiter
// and report to the caller only, and exempt calls (drains) do neither.
type BackpressureTransport struct {
	Base     http.RoundTripper
	Mgr      *backpressure.Manager
	Classify func(*http.Request) contract.SignalClass
	Limiter  *backpressure.InitiationLimiter
}

func (t *BackpressureTransport) base() http.RoundTripper {
	if t.Base != nil {
		return t.Base
	}
	return http.DefaultTransport
}

// RoundTrip implements http.RoundTripper.
func (t *BackpressureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	class := contract.SignalActivation
	if t.Classify != nil {
		class = t.Classify(req)
	}
	switch contract.RouteOf(class) {
	case contract.RouteHTTPGate:
		permit, err := t.Mgr.Acquire(req.Context())
		if err != nil {
			// Nothing was written yet (queue full, or the deadline or
			// cancellation hit while waiting for a permit): a not-sent
			// failure, the same stage rule as dial and pool wait.
			closeBody(req)
			return nil, retry.MarkPreSend(err)
		}
		defer t.Mgr.Release(permit)
	case contract.RouteCaller:
		release, err := t.Limiter.Acquire(req.Context())
		if err != nil {
			closeBody(req)
			return nil, retry.MarkPreSend(err)
		}
		defer release()
	}

	resp, err := t.base().RoundTrip(req)
	if err != nil {
		// A transport-level error is not itself a backpressure signal.
		return nil, err
	}
	t.Mgr.RouteOutcome(class, resp.StatusCode)
	return resp, nil
}

// closeBody closes the body of a request that is not sent, as the RoundTripper
// contract requires.
func closeBody(req *http.Request) {
	if req.Body != nil {
		_ = req.Body.Close()
	}
}
