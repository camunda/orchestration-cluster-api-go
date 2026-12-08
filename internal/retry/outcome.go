package retry

import (
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

// Outcome is what is known about whether a job command was applied. Every job
// command path (the retry layer, the trace transport, the body-read boundary
// and the SDK's error logging) classifies through Classify, so the same
// evidence always yields the same outcome
// (camunda/orchestration-cluster-api-go#279).
type Outcome int

const (
	// OutcomeApplied means the server answered 2xx and the body was read in full.
	OutcomeApplied Outcome = iota + 1
	// OutcomeNotApplied means the command was never processed (429, 503, or a
	// failure before the request was sent). Replaying it is safe.
	OutcomeNotApplied
	// OutcomeUnknown means the command may have been applied (502, 504, any other
	// 5xx, a transport error after send, or a response body that failed or hit
	// a size limit while being read).
	OutcomeUnknown
	// OutcomeRejected means the server answered with a definite 4xx rejection; the
	// command was not applied. Evidence.Status carries the status.
	OutcomeRejected
)

func (o Outcome) String() string {
	switch o {
	case OutcomeApplied:
		return "APPLIED"
	case OutcomeNotApplied:
		return "NOT_APPLIED"
	case OutcomeUnknown:
		return "UNKNOWN"
	case OutcomeRejected:
		return "DEFINITE_REJECTION"
	}
	return fmt.Sprintf("Outcome(%d)", int(o))
}

// ErrResponseTooLarge is the body-read error returned when an error response
// body exceeds the size the SDK buffers. For a job command the server's answer
// was not seen in full, so the outcome is unknown, never not-applied.
var ErrResponseTooLarge = errors.New("camunda: error response body exceeds the size limit")

// Evidence is what one attempt of a job command produced.
type Evidence struct {
	// Status is the HTTP status received, 0 when no response arrived.
	Status int
	// Err is the transport error, if the attempt produced no response.
	Err error
	// BodyErr is an error reading (or size-limiting) the response body.
	BodyErr error
}

// Classify is the single job-command outcome classifier. It maps the evidence
// onto the kernel's job-command classifiers (contract.IsJobCommandRetryable,
// contract.IsJobCommandOutcomeUnknown); a transport error is the kernel's
// status 0, sent unless it is a proven pre-send error.
func Classify(e Evidence) Outcome {
	status, sent := e.Status, true
	if e.Err != nil {
		status, sent = 0, !IsPreSendError(e.Err)
	} else if e.BodyErr != nil {
		// Whatever the status line said, the answer was not read in full.
		return OutcomeUnknown
	}
	switch {
	case status >= 200 && status < 300 || (status > 0 && status < 200):
		return OutcomeApplied
	case contract.IsJobCommandRetryable(status, sent):
		return OutcomeNotApplied
	case contract.IsJobCommandOutcomeUnknown(status, sent):
		return OutcomeUnknown
	}
	return OutcomeRejected
}

// readLimited reads at most limit bytes of r. A body longer than limit yields
// ErrResponseTooLarge with the data read so far, so a size limit is never
// mistaken for a complete body.
func readLimited(r io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return data, err
	}
	if int64(len(data)) > limit {
		return data[:limit], ErrResponseTooLarge
	}
	return data, nil
}

// statusOf returns the status of resp, 0 for nil.
func statusOf(resp *http.Response) int {
	if resp == nil {
		return 0
	}
	return resp.StatusCode
}
