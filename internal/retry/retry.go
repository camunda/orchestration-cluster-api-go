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
	"time"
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

	// OnSettled, if set, is called when a job-command retry got status (404, or
	// 409 on a fenced command) and was treated as done after attempts requests.
	OnSettled func(req *http.Request, status, attempts int)

	// TraceLookup, if set, returns the CommandTraces of the handlers working
	// on jobKey. A job command whose context carries no trace is recorded in
	// the only one, so a handler's command sent with an unrelated context is
	// still seen by its worker. With more than one (overlapping activations of
	// the job) the command cannot be attributed, so every one of them records
	// it and none sends a terminal command after it.
	//
	// The returned finish func (may be nil) is called once the command ends,
	// sent or not; it returns the traces of activations of the job that began
	// while the command was in flight, which the caller has reserved with
	// Observe. The command's outcome is recorded in each of them.
	TraceLookup func(jobKey string) (traces []*CommandTrace, finish func() []*CommandTrace)

	// TraceLookupSettled, if set, registers a job command on jobKey whose
	// final outcome is already known (an error status whose body is still
	// being read) until finish is called. An activation of the job that
	// registers meanwhile is reserved with Observe and handed to deliver at
	// once, outside any registry lock, so it records the outcome without
	// waiting for the body. finish returns any activation not yet delivered.
	// When nil, TraceLookup is used and such activations record the outcome
	// when the body ends.
	TraceLookupSettled func(jobKey string, deliver func(*CommandTrace)) (finish func() []*CommandTrace)
}

// IsNotAppliedStatus reports whether a status code means the server did not
// apply the command (backpressure or unavailable), so replaying it is safe even
// for a non-idempotent command.
func IsNotAppliedStatus(status int) bool {
	return status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable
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
func IsRetryableStatus(status int) bool {
	switch status {
	case http.StatusTooManyRequests, // 429
		http.StatusBadGateway,         // 502
		http.StatusServiceUnavailable, // 503
		http.StatusGatewayTimeout:     // 504
		return true
	default:
		return false
	}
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

// backoff computes the full-jitter delay for a zero-based attempt index:
// random(0, min(maxDelay, base * 2^attempt)).
func (t *Transport) backoff(attempt int) time.Duration {
	shift := attempt
	if shift > 30 {
		shift = 30
	}
	exp := t.Cfg.BaseDelay * (1 << uint(shift))
	if exp <= 0 || exp > t.Cfg.MaxDelay {
		exp = t.Cfg.MaxDelay
	}
	return time.Duration(float64(exp) * t.Random.Float64())
}

// RoundTrip implements http.RoundTripper.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	max := t.Cfg.MaxAttempts
	if max < 1 {
		max = 1
	}
	ctx := req.Context()

	if t.NonIdempotent != nil && t.NonIdempotent(req) {
		return t.jobCommandRoundTrip(req, max)
	}

	var lastResp *http.Response
	var lastErr error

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
			if err := t.doSleep(ctx, t.backoff(attempt-1)); err != nil {
				return nil, err
			}
		}

		resp, err := t.base().RoundTrip(req)
		if err != nil {
			lastErr, lastResp = err, nil
			if !isRetryableErr(err) || attempt == max-1 {
				return nil, err
			}
			continue
		}

		retryable := IsRetryableStatus(resp.StatusCode)
		if !retryable || isTerminalGatewayTimeout(resp) || attempt == max-1 {
			return resp, nil
		}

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

// CloseIdleConnections forwards to the wrapped transport (see PreSendTracer).
func (t *Transport) CloseIdleConnections() { closeIdle(t.base()) }
