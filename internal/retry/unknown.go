package retry

import (
	"context"
	"net/http"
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
