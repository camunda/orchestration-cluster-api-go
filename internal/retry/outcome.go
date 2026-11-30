package retry

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
)

// Outcome is what a job command did on the server, as far as the client can
// tell. Every job-command path (the transport's retry loop, the generated
// client, the light ack path, the *ActivatedJob helpers, the worker's automatic
// acknowledgement and the gRPC stream worker) decides it with Classify, so one
// response or error is never read two ways
// (camunda/orchestration-cluster-api-go#279).
type Outcome int

const (
	// OutcomeApplied means the server accepted the command (2xx with a fully read body).
	OutcomeApplied Outcome = iota + 1
	// OutcomeNotApplied means the command was certainly not applied (429, 503, or an
	// error before the request was sent). Replaying it is safe.
	OutcomeNotApplied
	// OutcomeUnknown means the command may have been applied (502, 504, 500 and any
	// other 5xx but 503, a transport error after send, or a response body that
	// could not be read in full, including one cut off by a size limit).
	OutcomeUnknown
	// OutcomeRejected means the server definitely rejected the command with a 4xx
	// other than 429 (Classification.Status holds it). It was not applied.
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
	return "INVALID"
}

// Classification is an Outcome plus the HTTP status of a definite rejection.
type Classification struct {
	Outcome Outcome
	// Status is the HTTP status of the response, 0 when there was none.
	Status int
}

// ErrBodyTooLarge reports a response body that exceeded the SDK's read limit.
// The rest of the body was not read, so the response's meaning is unknown.
var ErrBodyTooLarge = errors.New("camunda: response body exceeds the read limit")

// BodyReadError is a failure to read a response body in full (a connection
// reset mid-body, a deadline, or ErrBodyTooLarge). Its Status is the response
// status. Classify always treats it as OutcomeUnknown: the status line arrived,
// but the client cannot show what the rest of the response said.
type BodyReadError struct {
	Status int
	Err    error
}

func (e *BodyReadError) Error() string {
	return fmt.Sprintf("camunda: reading the HTTP %d response body: %v", e.Status, e.Err)
}

func (e *BodyReadError) Unwrap() error { return e.Err }

// Classify decides the outcome of one job command from the status of its final
// response (0 when there was none) and the error it ended in (nil when the
// response was read in full).
//
// The decision table:
//
//	body read failed or size limit hit        UNKNOWN (whatever the status)
//	error before send (IsPreSendError, JSON)  NOT_APPLIED
//	other transport error                     UNKNOWN
//	2xx                                       APPLIED
//	429, 503                                  NOT_APPLIED
//	other 4xx                                 DEFINITE_REJECTION (status)
//	other 5xx, 1xx/3xx                        UNKNOWN
func Classify(status int, err error) Classification {
	var bre *BodyReadError
	if errors.As(err, &bre) {
		if status == 0 {
			status = bre.Status
		}
		return Classification{Outcome: OutcomeUnknown, Status: status}
	}
	if status == 0 {
		if err == nil {
			// Nothing was sent and nothing failed: no outcome to report.
			return Classification{Outcome: OutcomeNotApplied}
		}
		if IsPreSendError(err) || isEncodeError(err) {
			return Classification{Outcome: OutcomeNotApplied}
		}
		return Classification{Outcome: OutcomeUnknown}
	}
	switch {
	case status >= 200 && status < 300:
		if err != nil {
			// A 2xx whose body failed to read without a BodyReadError
			// (e.g. the generated client's io.ReadAll error).
			return Classification{Outcome: OutcomeUnknown, Status: status}
		}
		return Classification{Outcome: OutcomeApplied, Status: status}
	case IsNotAppliedStatus(status):
		return Classification{Outcome: OutcomeNotApplied, Status: status}
	case status >= 400 && status < 500:
		return Classification{Outcome: OutcomeRejected, Status: status}
	}
	return Classification{Outcome: OutcomeUnknown, Status: status}
}

func isEncodeError(err error) bool {
	var unsupType *json.UnsupportedTypeError
	var unsupVal *json.UnsupportedValueError
	var marshalErr *json.MarshalerError
	return errors.As(err, &unsupType) || errors.As(err, &unsupVal) || errors.As(err, &marshalErr)
}

// ReadBody reads at most limit bytes of r. A read failure, or a body longer
// than limit, returns what was read and a *BodyReadError for status: a body
// cut off at the limit is never mistaken for a complete one.
func ReadBody(r io.Reader, status int, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return data, &BodyReadError{Status: status, Err: err}
	}
	if int64(len(data)) > limit {
		return data[:limit], &BodyReadError{Status: status, Err: ErrBodyTooLarge}
	}
	return data, nil
}

// DrainBody reads and discards at most limit bytes of r, with ReadBody's
// failure rules: a read failure, or a body longer than limit, returns a
// *BodyReadError for status, so a cut-off or oversized body is never taken
// for a complete one.
func DrainBody(r io.Reader, status int, limit int64) error {
	n, err := io.Copy(io.Discard, io.LimitReader(r, limit+1))
	if err != nil {
		return &BodyReadError{Status: status, Err: err}
	}
	if n > limit {
		return &BodyReadError{Status: status, Err: ErrBodyTooLarge}
	}
	return nil
}

// MaxJobCommandBody bounds how much of a job command's response body the SDK
// reads. A longer body fails with ErrBodyTooLarge (an unknown outcome).
const MaxJobCommandBody = 1 << 20

// limitedBody fails a read past its limit with a *BodyReadError, so every
// reader of a job-command response (the generated client's io.ReadAll
// included) sees a cut-off body as a read failure, never as a complete one.
type limitedBody struct {
	rc     io.ReadCloser
	left   int64
	status int
}

func (b *limitedBody) Read(p []byte) (int, error) {
	if b.left <= 0 {
		// Probe one byte: a body that ends exactly at the limit is complete.
		var one [1]byte
		n, err := b.rc.Read(one[:])
		if n > 0 {
			return 0, &BodyReadError{Status: b.status, Err: ErrBodyTooLarge}
		}
		return 0, b.wrap(err)
	}
	if int64(len(p)) > b.left {
		p = p[:b.left]
	}
	n, err := b.rc.Read(p)
	b.left -= int64(n)
	return n, b.wrap(err)
}

func (b *limitedBody) wrap(err error) error {
	if err == nil || err == io.EOF {
		return err
	}
	var bre *BodyReadError
	if errors.As(err, &bre) {
		return err
	}
	return &BodyReadError{Status: b.status, Err: err}
}

func (b *limitedBody) Close() error { return b.rc.Close() }

// LimitJobCommandBody wraps body so it fails past MaxJobCommandBody bytes and
// reports any read failure as a *BodyReadError for status.
func LimitJobCommandBody(body io.ReadCloser, status int) io.ReadCloser {
	if body == nil || body == http.NoBody {
		return body
	}
	return &limitedBody{rc: body, left: MaxJobCommandBody, status: status}
}

// trackedBody is a job-command response body that reports, exactly once, when
// it has been consumed (EOF), failed to read (the error), or been closed.
type trackedBody struct {
	*limitedBody
	done func(error)
}

func (b *trackedBody) Read(p []byte) (int, error) {
	n, err := b.limitedBody.Read(p)
	switch {
	case err == io.EOF:
		b.done(nil)
	case err != nil:
		b.done(err)
	}
	return n, err
}

func (b *trackedBody) Close() error {
	err := b.limitedBody.Close()
	b.done(nil)
	return err
}
