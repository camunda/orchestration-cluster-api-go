package camunda

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/retry"
)

// ErrOutcomeUnknown matches (errors.Is) every *OutcomeUnknownError.
var ErrOutcomeUnknown = errors.New("camunda: outcome unknown")

// OutcomeUnknownError is returned by an initiating call (CreateProcessInstance,
// CreateDeployment, PublishMessage, BroadcastSignal) whose outcome is unknown:
// the server answered a 5xx other than 503, or the request timed out or the
// connection was reset after it was sent. The operation may have been applied
// (the process instance may exist), so the SDK does not resend it unless
// retryUnknownOutcome is on, and then only after a 502, a 504 or a lost
// response. Reconcile, e.g. by searching for the instance, before trying again.
//
// It is distinct from *APIError, but still unwraps to the *APIError for Status
// (when a response arrived) and to the transport error, so errors.As and
// StatusCode keep working. Its Kind is "outcome-unknown".
type OutcomeUnknownError struct {
	// Status is the HTTP status received, 0 when no response arrived.
	Status int
	// Err is the underlying error (an *APIError, *ResponseBodyError or transport error).
	Err error
}

// Kind returns "outcome-unknown".
func (e *OutcomeUnknownError) Kind() string { return "outcome-unknown" }

func (e *OutcomeUnknownError) Error() string {
	if e.Status != 0 {
		return fmt.Sprintf("camunda: outcome unknown (HTTP %d); the operation may have been applied: %v", e.Status, e.Err)
	}
	return fmt.Sprintf("camunda: outcome unknown (request sent, no response); the operation may have been applied: %v", e.Err)
}

// Unwrap returns the underlying error and ErrOutcomeUnknown.
func (e *OutcomeUnknownError) Unwrap() []error { return []error{e.Err, ErrOutcomeUnknown} }

// ContextWithRetryUnknownOutcome returns a context that overrides the client's
// retryUnknownOutcome setting (and CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME) for calls
// made with it.
func ContextWithRetryUnknownOutcome(ctx context.Context, on bool) context.Context {
	return retry.WithRetryUnknownOutcome(ctx, on)
}

// outcomeUnknownError wraps mapped (the error for resp/err) in an
// *OutcomeUnknownError when the evidence leaves the outcome unknown.
// Pre-send failures and cancellation by the caller are reported as is; a
// deadline or client timeout after the request was sent leaves the outcome
// unknown.
//
// The outcome is the most uncertain stage across all attempts. anyUnknown
// reports that an earlier attempt may have reached the server (it was sent,
// or its response was lost): a later not-applied answer (e.g. 503 on the last
// retry) or a later failure before send (e.g. a dial error) cannot resolve
// it. Only when every attempt failed before sending is the error not-sent.
func outcomeUnknownError(ctx context.Context, resp *http.Response, err, mapped error, anyUnknown bool) error {
	if mapped == nil {
		return nil
	}
	if ou := (*OutcomeUnknownError)(nil); errors.As(mapped, &ou) {
		return mapped
	}
	if be, ok := mapped.(*BackpressureError); ok && anyUnknown {
		// An earlier attempt may have been applied: the outcome is unknown,
		// not a backpressure rejection.
		mapped = be.Err
	}
	if resp != nil {
		status := resp.StatusCode
		switch {
		case retry.IsUnknownOutcomeStatus(status), anyUnknown:
			return &OutcomeUnknownError{Status: status, Err: mapped}
		case status >= 200 && status < 300:
			// The create succeeded but its result was lost in transit
			// (e.g. the connection reset while reading the body).
			return &OutcomeUnknownError{Status: status, Err: mapped}
		}
		return mapped
	}
	if anyUnknown {
		return &OutcomeUnknownError{Err: mapped}
	}
	if errors.Is(err, ErrBackpressureQueueFull) {
		// Rejected locally before anything was sent.
		return mapped
	}
	if retry.IsPreSendError(err) || errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
		return mapped
	}
	return &OutcomeUnknownError{Err: mapped}
}
