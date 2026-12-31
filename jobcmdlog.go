package camunda

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path"
	"strings"
	"time"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/diag"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/retry"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// jobCommandOutcome classifies why a job command (complete, fail, throw error)
// failed, so the worker can log it at the right level.
type jobCommandOutcome int

const (
	// jobCommandFailed: the server rejected the command; it was not applied.
	jobCommandFailed jobCommandOutcome = iota
	// jobCommandNotFound: the job no longer exists (already completed, failed
	// or timed out) — for example a replay of a command that was applied.
	jobCommandNotFound
	// jobCommandUnknown: the command may have been applied (504, 502, 500, or a
	// transport error after the request was sent). The retry rule
	// decides whether it is resent (never for a job delivered over FALCON), and
	// no failJob follows; if it was not applied, the job times out and is
	// re-activated.
	jobCommandUnknown
)

// classifyRESTJobCommandErr classifies the error of a REST job command.
func classifyRESTJobCommandErr(err error) jobCommandOutcome {
	// An unreadable response body: what the server answered is unknown.
	var rbe *ResponseBodyError
	if errors.As(err, &rbe) {
		return jobCommandUnknown
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return classifyRESTJobCommandStatus(apiErr.Status)
	}
	// A raw generated-client error (for example a handler returning
	// CompleteJob(...).Execute()'s error) carries no *APIError, but the
	// generated client attributes it to the response status it got. That
	// status is what the server answered only when the body was read in full,
	// which the generated client signals with a *GenericOpenAPIError. A raw
	// body-read failure (truncated or reset body) is returned bare, not as a
	// *ResponseBodyError, so a status without a *GenericOpenAPIError is an
	// unknown outcome.
	var st interface{ SDKResponseStatus() int }
	if errors.As(err, &st) && st.SDKResponseStatus() >= 400 {
		var genErr *camundaapi.GenericOpenAPIError
		if !errors.As(err, &genErr) {
			return jobCommandUnknown
		}
		return classifyRESTJobCommandStatus(st.SDKResponseStatus())
	}
	// A request body that could not be serialized was never sent.
	var unsupType *json.UnsupportedTypeError
	var unsupVal *json.UnsupportedValueError
	var marshalErr *json.MarshalerError
	if errors.As(err, &unsupType) || errors.As(err, &unsupVal) || errors.As(err, &marshalErr) {
		return jobCommandFailed
	}
	// A connection that was never established (connect refused, DNS, failed
	// TLS handshake) or a failed OAuth token fetch means
	// the command was not sent; any other transport error (timeout, reset,
	// truncated response) may have happened after it was applied.
	if retry.Classify(retry.Evidence{Err: err}) == retry.OutcomeNotApplied {
		return jobCommandFailed
	}
	return jobCommandUnknown
}

// classifyGRPCJobCommandErr classifies the error of a gRPC job command.
func classifyGRPCJobCommandErr(err error) jobCommandOutcome {
	st, ok := status.FromError(err)
	if !ok {
		return jobCommandUnknown
	}
	switch st.Code() {
	case codes.NotFound:
		return jobCommandNotFound
	case codes.DeadlineExceeded, codes.Unavailable, codes.Unknown, codes.Internal, codes.Canceled:
		return jobCommandUnknown
	}
	return jobCommandFailed
}

// logJobCommandFailure logs a failed job command. command is the API name
// ("completeJob", "failJob" or "throwError"); attempts is the number of requests
// sent for it. A job-command error is only logged: it never leads to failJob.
func (c *CamundaClient) logJobCommandFailure(command, jobKey string, outcome jobCommandOutcome, attempts int, err error) {
	switch outcome {
	case jobCommandNotFound:
		c.logger.Warn(command+" failed: job not found (already completed, failed or timed out)", "job", jobKey, "error", err)
	case jobCommandUnknown:
		if attempts < 1 {
			attempts = 1
		}
		c.logger.Warn(fmt.Sprintf("job %s: %s outcome unknown after %d attempts; the job will time out and be re-activated",
			jobKey, command, attempts), "job", jobKey, "error", err)
	default:
		c.logger.Error(command+" failed", "job", jobKey, "error", err)
	}
}

// logProvisionalUnknownJobCommand warns that an attempt of a job command had
// an unknown outcome while the command may still be retrying: it predicts
// nothing about the final outcome, which a later retry may still settle.
func (c *CamundaClient) logProvisionalUnknownJobCommand(command, jobKey string, attempts int) {
	if attempts < 1 {
		attempts = 1
	}
	c.logger.Warn(fmt.Sprintf("job %s: %s outcome unknown after attempt %d; it may still be retried and succeed",
		jobKey, command, attempts), "job", jobKey, "error", errUnknownJobCommandOutcome)
}

// snapshotJobCommandConfig copies the retry settings job commands read on the
// hot path out of cfg, so a later change to the *Config (Config() returns it)
// neither races with in-flight acks nor leaks into workers already built.
func (c *CamundaClient) snapshotJobCommandConfig() {
	c.cmdRetry = c.cfg.Retry
	c.jobCmdRetry = c.cfg.JobCommandRetry
	if c.jobCmdRetry.UnfencedFailAndError == "" {
		c.jobCmdRetry.UnfencedFailAndError = UnfencedRetryOff
	}
}

// jobCommandName maps a REST job-command path segment to its API name.
func jobCommandName(segment string) string {
	switch segment {
	case "completion":
		return "completeJob"
	case "failure":
		return "failJob"
	case "error":
		return "throwError"
	}
	return segment
}

// logJobCommandSettled logs a job-command retry that got 404 (debug) or 409 on a
// fenced command (info) and was treated as done.
func logJobCommandSettled(logger *diag.Logger, req *http.Request, status, attempts int) {
	p := strings.TrimSuffix(req.URL.Path, "/")
	command := jobCommandName(path.Base(p))
	jobKey := path.Base(path.Dir(p))
	logJobCommandSettledFor(logger, command, jobKey, status, attempts)
}

func logJobCommandSettledFor(logger *diag.Logger, command, jobKey string, status, attempts int) {
	if status == http.StatusConflict {
		logger.Info(fmt.Sprintf("job %s: %s retry rejected; the job was re-activated (stale lease token), treating it as superseded",
			jobKey, command), "job", jobKey, "attempts", attempts)
		return
	}
	logger.Debug(fmt.Sprintf("job %s: %s retry found no job; an earlier attempt landed or the job is gone, treating it as done",
		jobKey, command), "job", jobKey, "attempts", attempts)
}

// resolveJobCommandRetry returns the job-command retry configuration for a
// worker: its own override when set, else the client's.
func (c *CamundaClient) resolveJobCommandRetry(override *JobCommandRetryConfig) JobCommandRetryConfig {
	jc := c.jobCmdRetry
	if jc.UnfencedFailAndError == "" {
		jc.UnfencedFailAndError = UnfencedRetryOff
	}
	if override != nil {
		if override.UnfencedFailAndError != "" {
			jc.UnfencedFailAndError = override.UnfencedFailAndError
		}
		if override.LeaseMargin > 0 {
			jc.LeaseMargin = override.LeaseMargin
		}
	}
	return jc
}

// validateJobCommandRetry checks a worker's effective job-command retry
// configuration with the same rules as Config.Validate, so a worker override
// cannot slip an unsupported mode past them (it would act as off).
func validateJobCommandRetry(jc JobCommandRetryConfig) error {
	switch jc.UnfencedFailAndError {
	case "", UnfencedRetryOff, UnfencedRetryWithinLease:
	default:
		return configErrorf("unknown job command unfenced retry mode %q (expected off/within-lease)", jc.UnfencedFailAndError)
	}
	if jc.LeaseMargin < 0 {
		return configErrorf("job command lease margin must be >= 0, got %s", jc.LeaseMargin)
	}
	return nil
}

// jobCommandPolicy builds the retry policy for a command on job.
func (c *CamundaClient) jobCommandPolicy(job *Job, jc JobCommandRetryConfig) retry.JobCommandPolicy {
	return retry.JobCommandPolicy{
		UnfencedWithinLease: jc.UnfencedFailAndError == UnfencedRetryWithinLease,
		Deadline:            job.deadline,
		Margin:              jc.LeaseMargin,
		Now:                 c.clock.Now,
		Superseded:          func() bool { return c.jobSuperseded(job) },
		Result:              &retry.JobCommandResult{},
	}
}

// aggregateOutcome reports an unknown outcome when any attempt was unknown and
// retries then ended with a not-applied failure: the command may still have
// been applied by the earlier attempt.
func aggregateOutcome(final jobCommandOutcome, sawUnknown bool) jobCommandOutcome {
	if sawUnknown && final == jobCommandFailed {
		return jobCommandUnknown
	}
	return final
}

// jobCommandMaxBackoff is the upper bound of jobCommandBackoff for attempt.
func (c *CamundaClient) jobCommandMaxBackoff(attempt int) time.Duration {
	// Same kernel calculation (and base clamp) as the REST retry layer, so
	// REST and streaming workers back off identically for one policy.
	base, maxDelay := int64(c.cmdRetry.BaseDelay), int64(c.cmdRetry.MaxDelay)
	if base <= 0 || base > maxDelay {
		base = maxDelay
	}
	return time.Duration(contract.RetryDelay(max(attempt, 0)+1, base, maxDelay))
}

// jobCommandBackoff is the full-jitter delay before retry attempt+1, using the
// client's retry policy (the same backoff as the REST retry layer).
func (c *CamundaClient) jobCommandBackoff(attempt int) time.Duration {
	return time.Duration(float64(c.jobCommandMaxBackoff(attempt)) * c.random.Float64())
}

// classifyRESTJobCommandStatus classifies a job command answered with an
// error HTTP status.
// It maps the single job-command classifier (retry.Classify) onto the log
// levels: a definite 404 rejection means the job is gone.
func classifyRESTJobCommandStatus(status int) jobCommandOutcome {
	switch retry.Classify(retry.Evidence{Status: status}) {
	case retry.OutcomeUnknown:
		return jobCommandUnknown
	case retry.OutcomeRejected:
		if status == http.StatusNotFound {
			return jobCommandNotFound
		}
	}
	// Not applied (retries exhausted) or rejected.
	return jobCommandFailed
}
