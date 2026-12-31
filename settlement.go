package camunda

import (
	"context"
	"errors"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/falcon"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/retry"
)

// handlerDecision is the terminal command a worker sends for its handler's
// outcome, as the kernel decided it (contract.DecideHandler).
type handlerDecision struct {
	contract.HandlerDecision
	// bpmn is set for HandlerThrow, failure for HandlerFail.
	bpmn    *BpmnError
	failure *JobFailure
	// unknownIsFinal is set for a job delivered over FALCON: its command is never
	// resent after an unknown outcome, on any transport.
	unknownIsFinal bool
}

// decideHandler maps what the handler returned onto the kernel's outcomes and
// lets the kernel decide the terminal command:
//   - no error is a completion;
//   - a *BpmnError throws, and a *JobFailure fails with the retries it asks for;
//   - any other error, a panic included, is a raised outcome;
//   - an error of the handler's own command on this job is never answered with
//     another command.
//
// A command the handler sent itself that may have been applied has already
// settled this activation, so its lease no longer permits a second one.
func (c *CamundaClient) decideHandler(job *Job, handlerErr error) handlerDecision {
	lease := contract.LeaseHeld
	outcome, kind, asked := contract.Returned, contract.KindComplete, -1
	var d handlerDecision
	jce, own := ownJobCommandErr(handlerErr, job)
	switch {
	case own:
		outcome = contract.CommandError
		if jce.possiblyApplied {
			_, lease = lease.Settle()
		}
	case handlerErr != nil:
		if d.bpmn = handlerBpmnError(handlerErr); d.bpmn != nil {
			kind = contract.KindThrow
			break
		}
		d.failure = asJobFailure(handlerErr)
		outcome = contract.Raised
		if _, ok := firstJobOutcomeError(handlerErr).(*JobFailure); ok {
			outcome, kind, asked = contract.Returned, contract.KindFail, d.failure.askedRetries()
		}
	}
	d.HandlerDecision = contract.DecideHandler(outcome, kind, !lease.MaySettle(), int(job.Retries()), asked)
	if own {
		// The handler's own command decides the job: only log it.
		c.logOwnJobCommandErr(job, jce)
	}
	return d
}

// restSettle sends the decided command over REST and logs its failure. first,
// when set, is the commandResult the command already got over the FALCON
// stream; it counts as the first attempt.
func (c *CamundaClient) restSettle(ctx context.Context, job *Job, d handlerDecision, vars map[string]any,
	result *JobResult, jc JobCommandRetryConfig, first *falcon.CommandError) error {
	if d.Command == contract.HandlerNone {
		return nil
	}
	policy := c.jobCommandPolicy(job, jc)
	policy.UnknownIsFinal = d.unknownIsFinal
	if first != nil {
		policy.FirstStatus, policy.FirstBody = first.Status, first.Body
	}
	ctx = retry.WithJobCommandPolicy(ctx, policy)
	var err error
	switch d.Command {
	case contract.HandlerThrow:
		err = c.restThrowError(ctx, job, d.bpmn)
	case contract.HandlerFail:
		err = c.restFailJob(ctx, job, d.failure)
	default:
		err = c.restCompleteJob(ctx, job, vars, result)
	}
	if err != nil {
		c.logJobCommandFailure(handlerCommandName(d.Command), job.Key(),
			aggregateOutcome(classifyRESTJobCommandErr(err), policy.Result.Unknown), policy.Result.Attempts, err)
	}
	return err
}

// handlerCommandName is the API name of the kernel's command.
func handlerCommandName(cmd contract.HandlerCommand) string {
	switch cmd {
	case contract.HandlerFail:
		return "failJob"
	case contract.HandlerThrow:
		return "throwError"
	}
	return "completeJob"
}

// falconAck settles the job over the command stream and returns the settled
// error (nil on success). The stream carries one attempt, whose settle state
// decides what follows: a command that was not sent, or that the gateway did
// not apply (429, 503), goes to REST under the job-command retry rule; every
// other answer is final, and an unknown outcome is never resent.
func (c *CamundaClient) falconAck(ctx context.Context, sw *falcon.StreamWorker, job *Job, vars map[string]any,
	handlerErr error, jc JobCommandRetryConfig) error {
	if handlerErr == nil && job.result != nil {
		c.logger.Error("job result not sent: "+falconJobResultUnsupported, "job", job.Key())
		handlerErr = errors.New(falconJobResultUnsupported)
	}
	d := c.decideHandler(job, handlerErr)
	d.unknownIsFinal = true
	var settle contract.CommandSettle
	var err error
	kind := contract.KindComplete
	switch d.Command {
	case contract.HandlerNone:
		return nil
	case contract.HandlerThrow:
		kind = contract.KindThrow
		settle, err = sw.ThrowError(ctx, job.Key(), d.bpmn.Code, d.bpmn.Message, d.bpmn.Variables)
	case contract.HandlerFail:
		kind = contract.KindFail
		if len(d.failure.Variables) > 0 {
			// The FALCON FailJob frame has no variables field
			// (https://github.com/nanobpm/nano-bpm/issues/2614), so fail the
			// job over REST, which carries the whole failure, rather than send
			// a partial command that drops the handler's variables.
			return c.restSettle(ctx, job, d, nil, nil, jc, nil)
		}
		settle, err = sw.Fail(ctx, job.Key(), int32(d.Retries), d.failure.errorMessage(),
			falcon.FailOptions{RetryBackOffMs: d.failure.retryBackOffMillis()})
	default:
		var businessID *string
		if job.businessID != nil {
			bid := string(*job.businessID)
			businessID = &bid
		}
		settle, err = sw.Complete(ctx, job.Key(), vars, businessID)
	}
	var answer *falcon.CommandError
	errors.As(err, &answer)
	switch {
	case settle.CountsAsCompleted():
		return nil
	case settle.MaySend():
		return c.restSettle(ctx, job, d, vars, nil, jc, answer)
	}
	outcome := jobCommandUnknown
	if settle.Phase == contract.Rejected {
		outcome = jobCommandFailed
		if answer != nil {
			outcome = classifyRESTJobCommandStatus(answer.Status)
		}
	} else {
		// Nothing is resent; this only tells an operator whether sending the
		// command again by hand could apply it twice.
		c.logger.Debug("falcon job command outcome unknown; not resending it", "job", job.Key(),
			"resendSafe", contract.RestResendSafe(kind, job.Key() != ""))
	}
	c.logJobCommandFailure(handlerCommandName(d.Command), job.Key(), outcome, 1, err)
	return err
}

// grpcCommandStatus maps a gRPC job-command error to the HTTP status the kernel
// classifies: 0 stands for an unknown outcome.
func grpcCommandStatus(err error) int {
	switch classifyGRPCJobCommandErr(err) {
	case jobCommandNotFound:
		return http.StatusNotFound
	case jobCommandUnknown:
		return 0
	}
	switch status.Code(err) {
	case codes.ResourceExhausted:
		return http.StatusServiceUnavailable
	case codes.FailedPrecondition:
		return http.StatusConflict
	}
	return http.StatusBadRequest
}

// runGRPCJobCommand sends a worker's gRPC job command under the job-command
// retry rule (contract.Step and the settle machine) and logs its outcome. It
// never fails the job.
func (c *CamundaClient) runGRPCJobCommand(ctx context.Context, job *Job, command string, jc JobCommandRetryConfig,
	send func(context.Context) error) {
	policy := c.jobCommandPolicy(job, jc)
	settle := retry.NewSettlement(false)
	fenced := job.leaseToken != ""
	kind := contract.CommandComplete
	switch command {
	case "failJob":
		kind = contract.CommandFail
	case "throwError":
		kind = contract.CommandThrow
	}
	sawUnknown := false
	for attempt := 1; ; attempt++ {
		err := send(ctx)
		if err == nil {
			return
		}
		outcome := classifyGRPCJobCommandErr(err)
		st := grpcCommandStatus(err)
		settle.Observe(st, true)
		d := contract.Step(contract.StepInput{Class: contract.Job, Attempt: attempt, Status: st, RequestSent: true,
			MaxAttempts: max(c.cmdRetry.MaxAttempts, 1), Command: kind, Fenced: fenced, SawUnknown: sawUnknown,
			// Judged with the longest backoff, as the draw is not known yet.
			WithinCutoff: policy.MayRetry(kind, fenced, true, c.jobCommandMaxBackoff(attempt-1))})
		sawUnknown = sawUnknown || outcome == jobCommandUnknown
		if d.Action == contract.ActionDone {
			logJobCommandSettledFor(c.logger, command, job.key, st, attempt)
			return
		}
		if ctx.Err() == nil && status.Code(err) != codes.Canceled && settle.MayResend(d) &&
			c.waitCommandRetry(ctx, policy, kind, fenced, sawUnknown, attempt) {
			continue
		}
		c.logJobCommandFailure(command, job.key, aggregateOutcome(outcome, sawUnknown), attempt, err)
		return
	}
}

// waitCommandRetry backs off before a command is sent again. It reports false
// when the policy no longer allows the resend before or after the wait (the
// backoff may wake late), or when ctx ends.
func (c *CamundaClient) waitCommandRetry(ctx context.Context, policy retry.JobCommandPolicy,
	kind contract.Command, fenced, sawUnknown bool, attempt int) bool {
	delay := c.jobCommandBackoff(attempt - 1)
	return policy.MayRetry(kind, fenced, sawUnknown, delay) &&
		c.clock.Sleep(ctx, delay) == nil &&
		policy.MayRetry(kind, fenced, sawUnknown, 0)
}
