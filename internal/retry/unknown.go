package retry

import (
	"context"
	"net/http"
	"sync/atomic"
)

// unknownOutcomeKey carries the per-call retryUnknownOutcome override.
type unknownOutcomeKey struct{}

// WithRetryUnknownOutcome attaches a per-call override of the
// retryUnknownOutcome setting to ctx. It wins over the client setting.
func WithRetryUnknownOutcome(ctx context.Context, on bool) context.Context {
	return context.WithValue(ctx, unknownOutcomeKey{}, on)
}

// RetryUnknownOutcomeOverride returns the per-call override on ctx, if any.
func RetryUnknownOutcomeOverride(ctx context.Context) (on, ok bool) {
	on, ok = ctx.Value(unknownOutcomeKey{}).(bool)
	return on, ok
}

// IsUnknownOutcomeStatus reports whether a received status leaves the outcome
// of a non-idempotent request unknown: any 5xx except 503 (which reports the
// request was not applied). 500, 502 and 504 are the common cases.
func IsUnknownOutcomeStatus(status int) bool {
	return status >= 500 && status != http.StatusServiceUnavailable
}

// retryUnknown reports whether a guarded request may be resent after an
// unknown outcome: the per-call override, else the client setting.
func (t *Transport) retryUnknown(req *http.Request) bool {
	if on, ok := RetryUnknownOutcomeOverride(req.Context()); ok {
		return on
	}
	return t.RetryUnknownOutcome
}

type unknownRecorderKey struct{}

// WithUnknownOutcomeRecorder returns a context whose calls record whether any
// attempt of a guarded request had an unknown outcome, and the flag.
func WithUnknownOutcomeRecorder(ctx context.Context) (context.Context, *atomic.Bool) {
	var b atomic.Bool
	return context.WithValue(ctx, unknownRecorderKey{}, &b), &b
}

// MarkUnknownOutcome records an unknown outcome on ctx's existing recorder,
// so callers that read that recorder see it; when ctx has no recorder it
// returns a context carrying a new, already-marked one.
func MarkUnknownOutcome(ctx context.Context) context.Context {
	if b, ok := ctx.Value(unknownRecorderKey{}).(*atomic.Bool); ok {
		b.Store(true)
		return ctx
	}
	c, b := WithUnknownOutcomeRecorder(ctx)
	b.Store(true)
	return c
}

func markUnknownOutcome(ctx context.Context) {
	if b, ok := ctx.Value(unknownRecorderKey{}).(*atomic.Bool); ok {
		b.Store(true)
	}
}

// UnknownOutcomeRecorded reports whether ctx carries an unknown-outcome
// recorder that recorded an attempt whose outcome is unknown.
func UnknownOutcomeRecorded(ctx context.Context) bool {
	b, ok := ctx.Value(unknownRecorderKey{}).(*atomic.Bool)
	return ok && b.Load()
}
