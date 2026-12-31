package retry

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

// initiationBackpressureKey carries the per-call retryInitiationBackpressure override.
type initiationBackpressureKey struct{}

// WithRetryInitiationBackpressure attaches a per-call override of the
// retryInitiationBackpressure setting to ctx. It wins over the client setting.
func WithRetryInitiationBackpressure(ctx context.Context, on bool) context.Context {
	return context.WithValue(ctx, initiationBackpressureKey{}, on)
}

// RetryInitiationBackpressureOverride returns the per-call override on ctx, if any.
func RetryInitiationBackpressureOverride(ctx context.Context) (on, ok bool) {
	on, ok = ctx.Value(initiationBackpressureKey{}).(bool)
	return on, ok
}

// IsBackpressureStatus reports whether status is a backpressure answer
// (429 or 503): the server did not apply the request.
func IsBackpressureStatus(status int) bool {
	return contract.IsBackpressureStatus(status)
}

func (t *Transport) retryInitiationBackpressure(req *http.Request) bool {
	if on, ok := RetryInitiationBackpressureOverride(req.Context()); ok {
		return on
	}
	return t.RetryInitiationBackpressure
}

// initiationRoundTrip sends an initiating call. contract.InitiationStep decides
// after every attempt; this adapter classifies the evidence, waits, rewinds the
// body and records an unknown outcome for the error mapping.
func (t *Transport) initiationRoundTrip(req *http.Request, max int) (_ *http.Response, final error) {
	ctx := req.Context()
	if _, ok := ctx.Value(unknownRecorderKey{}).(*atomic.Bool); !ok {
		// net/http builds a redirect hop from the original request's context,
		// so an earlier hop's recorder is only on that hop's own request.
		var prev *atomic.Bool
		if req.Response != nil && req.Response.Request != nil {
			prev, _ = req.Response.Request.Context().Value(unknownRecorderKey{}).(*atomic.Bool)
		}
		if prev != nil {
			ctx = context.WithValue(ctx, unknownRecorderKey{}, prev)
		} else {
			ctx, _ = WithUnknownOutcomeRecorder(ctx)
		}
		req = req.WithContext(ctx)
	}
	// A redirect that turned the POST into a GET (301/302/303) reads: its
	// 429/503 rejects the read, not the initiation, so it may be retried. The
	// read is also idempotent, so a 502, 504 or transport error may be too.
	post := req.Method == http.MethodPost
	retryBackpressure := !post || t.retryInitiationBackpressure(req)
	if !post {
		// The POST was answered with the redirect, which does not say whether it
		// was applied. A read that ends without an answer cannot tell either,
		// even when it was never sent. Mark only the final error, so the read is
		// still retried by its own rules.
		defer func() {
			if final != nil && !errors.Is(final, context.Canceled) && !IsUnknownOutcomeError(final) {
				markUnknownOutcome(ctx)
				final = UnknownOutcomeErr(ctx, final)
			}
		}()
	}

	for attempt := 0; ; attempt++ {
		resp, err := t.base().RoundTrip(req)
		status, sent := 0, true
		if err != nil {
			sent = !IsPreSendError(err)
			if errors.Is(err, context.Canceled) || IsTerminalError(err) {
				return nil, UnknownOutcomeErr(ctx, err)
			}
		} else {
			status = resp.StatusCode
			// A supplied RoundTripper may omit Response.Request. Restore it so
			// net/http's redirect follower carries this request's context (and
			// with it the unknown-outcome ancestry) to the next hop.
			if resp.Request == nil {
				resp.Request = req
			}
			if post {
				// net/http.Client drains a redirect answer before it follows:
				// a body cut short leaves this hop's outcome unknown.
				watchInitiatingRedirectBody(ctx, resp)
			}
		}
		in := t.stepInput(contract.Ordinary, attempt, max, status, sent)
		d := contract.InitiationStep(contract.InitiationStepInput{
			Attempt: in.Attempt, Status: status, RequestSent: sent,
			MaxAttempts: in.MaxAttempts, BaseDelay: in.BaseDelay, MaxDelay: in.MaxDelay,
			SawUnknown:          UnknownOutcomeRecorded(ctx),
			Idempotent:          !post,
			RetryUnknownOutcome: t.retryUnknown(req),
			RetryBackpressure:   retryBackpressure,
		})
		if contract.IsJobCommandOutcomeUnknown(status, sent) {
			markUnknownOutcome(ctx)
		}
		if d.Action != contract.ActionRetry || ctx.Err() != nil {
			return resp, UnknownOutcomeErr(ctx, err)
		}
		// Rewind before the answer is drained: a call whose body cannot be
		// replayed returns that answer.
		next, ok := rewound(req)
		if !ok {
			return resp, UnknownOutcomeErr(ctx, err)
		}
		if resp != nil {
			// Drain and close so the connection can be reused.
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		if serr := t.doSleep(ctx, t.jitter(time.Duration(d.Delay))); serr != nil {
			// The context ended between attempts: this attempt was never sent,
			// but an earlier one may have been.
			closeRequestBody(next)
			return nil, UnknownOutcomeErr(ctx, MarkPreSend(serr))
		}
		req = next
	}
}

// rewound returns req with a fresh body for a resend, or false when the body
// cannot be replayed.
func rewound(req *http.Request) (*http.Request, bool) {
	if req.Body == nil || req.Body == http.NoBody {
		return req, true
	}
	if req.GetBody == nil {
		return nil, false
	}
	body, err := req.GetBody()
	if err != nil {
		return nil, false
	}
	r := *req
	r.Body = body
	return &r, true
}

// singleAttemptKey marks a request whose caller owns retries.
type singleAttemptKey struct{}

// WithSingleAttempt marks ctx so the transport sends each request on it once,
// with no transport-level retry: the caller (for example the REST job
// worker's poll loop) owns the backoff and failure accounting.
func WithSingleAttempt(ctx context.Context) context.Context {
	return context.WithValue(ctx, singleAttemptKey{}, true)
}

func singleAttemptRequested(ctx context.Context) bool {
	on, _ := ctx.Value(singleAttemptKey{}).(bool)
	return on
}
