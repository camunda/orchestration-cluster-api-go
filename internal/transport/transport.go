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
	"bytes"
	"io"
	"net/http"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/auth"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/backpressure"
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
	// Exempt marks requests (e.g. job-completion drains) that bypass the
	// backpressure gate. If nil, all requests are gated.
	Exempt func(*http.Request) bool
	// NonIdempotent marks requests (job commands) that are retried only when
	// the server says they were not applied; see retry.Transport.NonIdempotent.
	NonIdempotent func(*http.Request) bool
	// UnknownOutcomeGuarded and RetryUnknownOutcome are passed to the retry
	// layer; see retry.Transport.UnknownOutcomeGuarded.
	UnknownOutcomeGuarded func(*http.Request) bool
	RetryUnknownOutcome   bool
	// Initiating and RetryInitiationBackpressure are passed to the retry
	// layer; see retry.Transport.Initiating.
	Initiating                  func(*http.Request) bool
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
		UnknownOutcomeGuarded: o.UnknownOutcomeGuarded, RetryUnknownOutcome: o.RetryUnknownOutcome,
		Initiating: o.Initiating, RetryInitiationBackpressure: o.RetryInitiationBackpressure}
	if o.Backpressure != nil {
		inner = &BackpressureTransport{Base: inner, Mgr: o.Backpressure, Exempt: o.Exempt}
	}
	return &retry.IdentityTransport{Base: inner}
}

// BackpressureTransport gates initiating requests through a backpressure.Manager
// and observes responses to update the manager's severity.
type BackpressureTransport struct {
	Base   http.RoundTripper
	Mgr    *backpressure.Manager
	Exempt func(*http.Request) bool
}

func (t *BackpressureTransport) base() http.RoundTripper {
	if t.Base != nil {
		return t.Base
	}
	return http.DefaultTransport
}

// RoundTrip implements http.RoundTripper.
func (t *BackpressureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	gated := t.Exempt == nil || !t.Exempt(req)
	if gated {
		permit, err := t.Mgr.Acquire(req.Context())
		if err != nil {
			// Nothing was written yet (queue full, or the deadline or
			// cancellation hit while waiting for a permit): a not-sent
			// failure, the same stage rule as dial and pool wait.
			return nil, retry.MarkPreSend(err)
		}
		defer t.Mgr.Release(permit)
	}

	resp, err := t.base().RoundTrip(req)
	if err != nil {
		// A transport-level error is not itself a backpressure signal.
		return nil, err
	}

	t.observe(resp)
	return resp, nil
}

// observe classifies the response and updates the manager. It buffers the body
// only for the 5xx statuses that require inspecting it for RESOURCE_EXHAUSTED,
// restoring it so the caller still sees a readable body.
func (t *BackpressureTransport) observe(resp *http.Response) {
	status := resp.StatusCode
	body := ""
	if status == 500 || status == 503 {
		body = drainAndRestore(resp)
	}
	switch {
	case backpressure.IsBackpressureResponse(status, body):
		t.Mgr.RecordBackpressure()
	case status < 500:
		// Server had capacity to serve (or reject) the request.
		t.Mgr.RecordHealthyHint()
	default:
		// 5xx without a backpressure signal: neither escalate nor recover.
	}
}

// drainAndRestore reads resp.Body (capped) and replaces it with an equivalent
// readable reader, returning the read contents.
func drainAndRestore(resp *http.Response) string {
	if resp.Body == nil {
		return ""
	}
	orig := resp.Body
	data, err := io.ReadAll(io.LimitReader(orig, 1<<20))
	var body io.Reader = bytes.NewReader(data)
	if err != nil {
		// Replay the read error after the buffered bytes, so a truncated
		// response still reads as truncated to whoever consumes it.
		_ = orig.Close()
		resp.Body = io.NopCloser(io.MultiReader(body, errReader{err}))
		return string(data)
	}
	// Only the first 1 MiB is inspected; the rest of the body (and any error
	// reading it) stays with the response instead of being silently dropped,
	// so an oversized body is never mistaken for a complete one.
	resp.Body = readCloser{Reader: io.MultiReader(body, orig), Closer: orig}
	return string(data)
}

// readCloser pairs a Reader with the Closer of the body it reads from.
type readCloser struct {
	io.Reader
	io.Closer
}

// errReader returns err from every Read.
type errReader struct{ err error }

func (r errReader) Read([]byte) (int, error) { return 0, r.err }
