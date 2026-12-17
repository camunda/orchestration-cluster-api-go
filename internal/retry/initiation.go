package retry

import (
	"context"
	"net/http"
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
	return status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable
}

func (t *Transport) retryInitiationBackpressure(req *http.Request) bool {
	if on, ok := RetryInitiationBackpressureOverride(req.Context()); ok {
		return on
	}
	return t.RetryInitiationBackpressure
}
