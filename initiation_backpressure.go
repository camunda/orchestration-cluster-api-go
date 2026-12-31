package camunda

import (
	"context"
	"errors"
	"fmt"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/retry"
)

// ErrBackpressure matches (errors.Is) every *BackpressureError.
var ErrBackpressure = errors.New("camunda: backpressure")

// BackpressureError is returned by an initiating call (CreateProcessInstance,
// CreateDeployment, PublishMessage, BroadcastSignal) that the server answered
// 429 (too many requests) or 503 (unavailable), or that Config.InitiationLimit
// rejected before it was sent. The server did not apply it.
//
// By default the SDK sends an initiating call once and does not retry it on
// backpressure, so no hidden queue builds up on the producer path: slow down
// or retry in the application. Opt in to SDK retries with
// Config.RetryInitiationBackpressure (CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE,
// WithRetryInitiationBackpressure) or per call with
// ContextWithRetryInitiationBackpressure; a spent retry budget still returns
// a *BackpressureError.
//
// It is distinct from *OutcomeUnknownError and from a terminal *APIError, but
// unwraps to the *APIError, so errors.As and StatusCode keep working. Its
// Kind is "backpressure".
type BackpressureError struct {
	// Status is the HTTP status received (429 or 503), 0 when the initiation
	// limiter rejected the call and nothing was sent.
	Status int
	// Err is the underlying *APIError, or a *ResponseBodyError when the
	// response body could not be read.
	Err error
}

// Kind returns "backpressure".
func (e *BackpressureError) Kind() string { return "backpressure" }

func (e *BackpressureError) Error() string {
	if e.Status == 0 {
		return fmt.Sprintf("camunda: backpressure; the request was not sent: %v", e.Err)
	}
	return fmt.Sprintf("camunda: backpressure (HTTP %d); the request was not applied: %v", e.Status, e.Err)
}

// Unwrap returns the underlying error and ErrBackpressure.
func (e *BackpressureError) Unwrap() []error { return []error{e.Err, ErrBackpressure} }

// ContextWithRetryInitiationBackpressure returns a context that overrides the
// client's retryInitiationBackpressure setting (and
// CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE) for calls made with it.
func ContextWithRetryInitiationBackpressure(ctx context.Context, on bool) context.Context {
	return retry.WithRetryInitiationBackpressure(ctx, on)
}
