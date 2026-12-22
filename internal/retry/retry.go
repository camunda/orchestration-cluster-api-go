// Package retry provides a transient-error HTTP retry layer implemented as an
// http.RoundTripper. Requests that fail with a retryable signal (HTTP
// 429/502/503/504, or a network-level error; a 504 that reports a probe as over is
// not) are retried up to Config.MaxAttempts
// times with exponentially increasing, fully-jittered delays. Non-retryable
// responses and errors are returned immediately.
package retry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

// Config is the transient-error retry policy.
type Config struct {
	// MaxAttempts is the maximum number of attempts (1 disables retries).
	MaxAttempts int
	// BaseDelay is the base backoff delay.
	BaseDelay time.Duration
	// MaxDelay caps the backoff delay.
	MaxDelay time.Duration
}

// DefaultConfig returns the SDK's default retry policy.
func DefaultConfig() Config {
	return Config{MaxAttempts: 4, BaseDelay: 100 * time.Millisecond, MaxDelay: 5 * time.Second}
}

// Transport is an http.RoundTripper that retries transient failures.
type Transport struct {
	// Base is the underlying RoundTripper. If nil, http.DefaultTransport is used.
	Base http.RoundTripper
	// Cfg is the retry policy.
	Cfg Config

	// Clock resolves the backoff wait. Required; transport.New always sets it.
	Clock Clock

	// Random draws the jitter. Required; transport.New always sets it.
	Random Random

	// NonIdempotent marks job commands (completion, failure, error). They follow
	// the job-command retry rule instead of the default policy: not-applied
	// failures (429, 503, a connection failure before send) are always retried;
	// unknown outcomes (502, 504, a transport error after send) are retried for
	// completions and for commands carrying a jobLeaseToken, and for unfenced
	// failure/error only as a JobCommandPolicy on the request context allows. A
	// 404 on a retry, or a 409 on a retry of a fenced command, means the command
	// is done and is returned as 204. If nil, every request follows the default
	// policy.
	NonIdempotent func(*http.Request) bool

	// UnknownOutcomeGuarded marks non-idempotent requests (process-instance
	// creation) that are not resent after an unknown outcome (500, 502, 504 or
	// another 5xx except 503, or a transport error after the request was sent),
	// unless RetryUnknownOutcome (or the per-call override on the request
	// context, see WithRetryUnknownOutcome) allows it. Not-applied failures
	// (429, 503, a failure before send) are retried as usual.
	UnknownOutcomeGuarded func(*http.Request) bool
	// RetryUnknownOutcome is the client-wide opt-in to resend guarded requests
	// after an unknown outcome, within the normal attempt budget.
	RetryUnknownOutcome bool

	// Initiating marks initiating calls (createProcessInstance, deployResource,
	// publishMessage, broadcastSignal). On 429 / 503 they fail fast: they are
	// sent once and the backpressure answer is returned (decision
	// initiate.fail-fast), unless RetryInitiationBackpressure (or the per-call
	// override, see WithRetryInitiationBackpressure) opts in to retrying them
	// with the normal backoff and budget (initiate.retry-backpressure).
	Initiating func(*http.Request) bool
	// RetryInitiationBackpressure is the client-wide opt-in to retry initiating
	// calls on 429 / 503.
	RetryInitiationBackpressure bool

	// OnSettled, if set, is called when a job-command retry got status (404, or
	// 409 on a fenced command) and was treated as done after attempts requests.
	OnSettled func(req *http.Request, status, attempts int)
}

// IsNotAppliedStatus reports whether a status code means the server did not
// apply the command (backpressure or unavailable), so replaying it is safe even
// for a non-idempotent command.
func IsNotAppliedStatus(status int) bool {
	return contract.IsJobCommandRetryable(status, true)
}

// Random is the part of the SDK random source this package needs, declared here
// for the same reason as Clock.
type Random interface {
	Float64() float64
}

// Clock is the part of the SDK clock this package needs. Declared here rather than
// imported so retry stays a leaf package (see architecture_test.go); the injected
// clock satisfies it structurally.
type Clock interface {
	Sleep(ctx context.Context, d time.Duration) error
}

func (t *Transport) base() http.RoundTripper {
	if t.Base != nil {
		return t.Base
	}
	return http.DefaultTransport
}

func (t *Transport) doSleep(ctx context.Context, d time.Duration) error {
	return t.Clock.Sleep(ctx, d)
}

// terminalGatewayTimeouts are the titles of a 504 that report the end of a probe rather
// than a transient failure: a worker collected it and did not answer by its deadline, or
// it still waited for the values of its secrets then. Retrying would create the probe
// again, and run the worker again, only to fail the same way after another full timeout.
// A 504 titled DEADLINE_EXCEEDED (the gateway timed out, for example after a leader
// change) stays retryable.
var terminalGatewayTimeouts = map[string]bool{
	"WORKER_DID_NOT_ANSWER":     true,
	"SECRET_RESOLUTION_TIMEOUT": true,
}

// maxProblemPeek bounds how much of a 504 body is read to find its problem title.
const maxProblemPeek = 64 << 10

// isTerminalGatewayTimeout reports whether resp is a 504 whose problem title says the
// operation ended. It reads the body and puts an equivalent reader back, so the caller
// still receives the problem detail. A body that is missing, not a problem document, or
// that fails while being read is not terminal: a read failure has not shown what the
// title was, and the error is kept on the replayed body so the final response still
// reports it.
func isTerminalGatewayTimeout(resp *http.Response) bool {
	if resp.StatusCode != http.StatusGatewayTimeout || resp.Body == nil {
		return false
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxProblemPeek))
	if err != nil {
		_ = resp.Body.Close()
		resp.Body = io.NopCloser(io.MultiReader(bytes.NewReader(data), errReader{err}))
		return false
	}
	rest := resp.Body
	resp.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(data), rest), rest}
	var problem struct {
		Title string `json:"title"`
	}
	if json.Unmarshal(data, &problem) != nil {
		return false
	}
	return terminalGatewayTimeouts[problem.Title]
}

// errReader yields err on every read, after the buffered bytes of a failed peek.
type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

// IsRetryableStatus reports whether an HTTP status code is a transient failure.
// It is the kernel's classifier (contract.IsRetryableStatus) for a received
// response: 429, 502, 503 and 504.
func IsRetryableStatus(status int) bool {
	return status != 0 && contract.IsRetryableStatus(status)
}

// IsPreSendError reports whether err proves the request never reached the
// server: a DNS failure, a failed dial, or an error marked pre-send
// (MarkPreSend, or any error with a PreSend() bool method, e.g. an OAuth token-fetch failure or a failed TLS handshake). Any other transport error (including
// one from a custom RoundTripper) may have happened after the request was sent,
// so a non-idempotent request must not be retried on it.
func IsPreSendError(err error) bool {
	var marked preSendMarker
	if errors.As(err, &marked) && marked.PreSend() {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

// isRetryableErr reports whether a transport-level error is transient. Context
// cancellation/deadline errors are terminal and never retried.
func isRetryableErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return true
}

// delayCeiling is the kernel's backoff (contract.RetryDelay) for the
// zero-based attempt index: min(maxDelay, base * 2^attempt). A non-positive
// base waits the full maxDelay.
func (t *Transport) delayCeiling(attempt int) time.Duration {
	base, maxDelay := int64(t.Cfg.BaseDelay), int64(t.Cfg.MaxDelay)
	if base <= 0 || base > maxDelay {
		base = maxDelay
	}
	return time.Duration(contract.RetryDelay(attempt+1, base, maxDelay))
}

// backoff computes the full-jitter delay for a zero-based attempt index:
// random(0, delayCeiling(attempt)). The jitter draw stays in the adapter.
func (t *Transport) backoff(attempt int) time.Duration {
	return t.jitter(t.delayCeiling(attempt))
}

func (t *Transport) jitter(ceiling time.Duration) time.Duration {
	return time.Duration(float64(ceiling) * t.Random.Float64())
}

// stepConfig fills the per-call fields of a kernel Step from the policy.
func (t *Transport) stepInput(class contract.CallClass, attempt, max, status int, sent bool) contract.StepInput {
	base, maxDelay := int64(t.Cfg.BaseDelay), int64(t.Cfg.MaxDelay)
	if base <= 0 || base > maxDelay {
		base = maxDelay
	}
	return contract.StepInput{Class: class, Attempt: attempt + 1, Status: status, RequestSent: sent,
		MaxAttempts: max, BaseDelay: base, MaxDelay: maxDelay}
}

// RoundTrip implements http.RoundTripper.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	max := t.Cfg.MaxAttempts
	if max < 1 {
		max = 1
	}
	ctx := req.Context()
	if singleAttemptRequested(ctx) {
		max = 1
	}

	// A redirect hop of a job command (http.Client sends it with the
	// redirect as req.Response) is the same non-idempotent command, whatever
	// its method or path: it must never enter the generic retry loop.
	if t.NonIdempotent != nil && (t.NonIdempotent(req) || redirectOfJobCommand(req, t.NonIdempotent)) {
		return t.jobCommandRoundTrip(req, max)
	}

	// A redirect hop of a guarded create keeps the guard: net/http resends
	// the POST and body to the new location, whatever its path.
	unknownEligible := t.UnknownOutcomeGuarded != nil && (t.UnknownOutcomeGuarded(req) || redirectOfJobCommand(req, t.UnknownOutcomeGuarded))
	optedIn := unknownEligible && t.retryUnknown(req)
	guarded := unknownEligible && !optedIn
	// Only a POST hop is the initiating call: a redirect that turned it into a
	// GET (301/302/303) may follow an applied POST.
	failFastBackpressure := req.Method == http.MethodPost && t.Initiating != nil && (t.Initiating(req) || redirectOfJobCommand(req, t.Initiating)) &&
		!t.retryInitiationBackpressure(req)
	// An initiating call that is not a guarded create may be retried after an
	// attempt whose outcome is unknown (a sent transport error, a 500/502/504).
	// Record that on the request context so a later 429/503 is not reported
	// as a definitive "not applied" backpressure rejection.
	initiating := req.Method == http.MethodPost && t.Initiating != nil && (t.Initiating(req) || redirectOfJobCommand(req, t.Initiating))
	if initiating && !unknownEligible {
		if _, ok := ctx.Value(unknownRecorderKey{}).(*atomic.Bool); !ok {
			ctx, _ = WithUnknownOutcomeRecorder(ctx)
			req = req.WithContext(ctx)
		}
	}

	var lastResp *http.Response
	var lastErr error
	var delay time.Duration

	for attempt := 0; attempt < max; attempt++ {
		if attempt > 0 {
			// Rewind the body for replay. If we can't, we must not retry.
			if req.Body != nil {
				if req.GetBody == nil {
					break
				}
				body, err := req.GetBody()
				if err != nil {
					break
				}
				req.Body = body
			}
			if err := t.doSleep(ctx, t.jitter(delay)); err != nil {
				// The context ended between attempts: this attempt was
				// never sent. Whether an earlier attempt may have reached
				// the server is carried by the unknown-outcome recorder,
				// so the outcome is the most uncertain stage across all
				// attempts.
				return nil, MarkPreSend(err)
			}
		}

		resp, err := t.base().RoundTrip(req)
		// A supplied RoundTripper may omit Response.Request. Restore it so
		// net/http's redirect follower carries this request's context (and
		// with it the create's unknown-outcome ancestry) to the next hop.
		if resp != nil && resp.Request == nil {
			resp.Request = req
		}
		// A redirect answer to an initiating POST is drained by
		// net/http.Client before it follows: a body cut short leaves this
		// hop's outcome unknown, so a later 429/503 is not "not applied".
		if err == nil && initiating {
			watchInitiatingRedirectBody(ctx, resp)
		}
		if err != nil {
			lastErr, lastResp = err, nil
			sent := !IsPreSendError(err) && !errors.Is(err, context.Canceled)
			unknown := unknownEligible && sent
			if unknown || (initiating && sent) {
				markUnknownOutcome(ctx)
			}
			if guarded && unknown {
				return nil, err
			}
			if IsTerminalError(err) {
				return nil, err
			}
			// An opted-in create also retries a transport-local timeout
			// (one that is not the caller's context expiring).
			// A failure proven to be before send (including a dial, TLS or
			// pool-wait timeout) is not-applied and retryable unless the
			// caller's context itself is done.
			preSendRetry := IsPreSendError(err) && ctx.Err() == nil && !errors.Is(err, context.Canceled)
			if (optedIn && unknown && ctx.Err() == nil) || preSendRetry {
				// fall through to the kernel's status-0 decision
			} else if !isRetryableErr(err) {
				// Cancellation ends the call; any other transport error is
				// the kernel's status 0.
				return nil, err
			}
			d := contract.Step(t.stepInput(contract.Ordinary, attempt, max, 0, true))
			if d.Action != contract.ActionRetry {
				return nil, err
			}
			delay = time.Duration(d.Delay)
			continue
		}

		// A 504 that reports the end of a probe is terminal: the kernel sees
		// only the status, the adapter reads the problem title.
		if isTerminalGatewayTimeout(resp) {
			return resp, nil
		}
		status := resp.StatusCode
		if failFastBackpressure && IsBackpressureStatus(status) {
			return resp, nil
		}
		if initiating && !unknownEligible && IsUnknownOutcomeStatus(status) {
			markUnknownOutcome(ctx)
		}
		if unknownEligible && IsUnknownOutcomeStatus(status) {
			markUnknownOutcome(ctx)
			if guarded {
				return resp, nil
			}
			// Opted in: retry every unknown outcome (incl. 500/501) with
			// the normal budget and backoff, as for a retryable 5xx.
			status = http.StatusServiceUnavailable
		}
		d := contract.Step(t.stepInput(contract.Ordinary, attempt, max, status, true))
		if d.Action != contract.ActionRetry {
			// With unknown-outcome retries opted in, a 2xx whose body fails
			// to read is never a silent success or a raw error: an
			// idempotent request is retried, a guarded create reports an
			// unknown outcome (the replayed body keeps the read error).
			if status >= 200 && status < 300 && resp.Body != nil && (optedIn || (!unknownEligible && isIdempotent(req) && t.retryUnknown(req))) {
				data, rerr := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if rerr == nil {
					resp.Body = io.NopCloser(bytes.NewReader(data))
					return resp, nil
				}
				if unknownEligible {
					markUnknownOutcome(ctx)
					resp.Body = io.NopCloser(io.MultiReader(bytes.NewReader(data), errReader{rerr}))
					return resp, nil
				}
				if rd := contract.Step(t.stepInput(contract.Ordinary, attempt, max, http.StatusServiceUnavailable, true)); rd.Action == contract.ActionRetry && ctx.Err() == nil {
					delay = time.Duration(rd.Delay)
					lastResp, lastErr = nil, rerr
					continue
				}
				resp.Body = io.NopCloser(io.MultiReader(bytes.NewReader(data), errReader{rerr}))
			}
			return resp, nil
		}
		delay = time.Duration(d.Delay)

		// Retryable status and attempts remain: drain+close so the connection
		// can be reused, then retry.
		lastResp, lastErr = resp, nil
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}

	if lastErr != nil {
		return nil, lastErr
	}
	return lastResp, nil
}

// isIdempotent reports whether req's method is idempotent (RFC 9110).
func isIdempotent(req *http.Request) bool {
	switch req.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodPut, http.MethodDelete:
		return true
	}
	return false
}

// redirectOfJobCommand reports whether req is a redirect hop that continues a
// chain started by a request isJobCommand matches (any request predicate).
func redirectOfJobCommand(req *http.Request, isJobCommand func(*http.Request) bool) bool {
	for r := req.Response; r != nil && r.Request != nil; r = r.Request.Response {
		if isJobCommand(r.Request) {
			return true
		}
	}
	return false
}
