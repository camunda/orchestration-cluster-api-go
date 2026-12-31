package retry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

// JobCommandPolicy carries the per-call parts of the job-command retry rule
// (camunda/orchestration-cluster-api-go#249) that the transport cannot derive
// from the request: whether unfenced fail/throw-error may be retried after an
// unknown outcome, and the job deadline that bounds such retries.
//
// The rule, by command and lease token:
//
//	command      token present           no token
//	completion   not-applied + unknown   not-applied + unknown
//	failure      not-applied + unknown   not-applied; unknown only when UnfencedWithinLease
//	error        not-applied + unknown   same as failure
//
// not-applied is 429, 503 or a connection failure before send; unknown is any
// other 5xx (500, 502, 504…) or a transport error after the request was sent.
type JobCommandPolicy struct {
	// UnfencedWithinLease retries unfenced failure/error commands after an
	// unknown outcome while Now() is before Deadline - Margin. It has no effect
	// when Deadline is zero.
	UnfencedWithinLease bool
	// Deadline is the job's activation deadline.
	Deadline time.Time
	// Margin is subtracted from Deadline.
	Margin time.Duration
	// Now reports the current time. Required when UnfencedWithinLease is set.
	Now func() time.Time
	// Superseded, if non-nil, reports whether a newer activation of the job is
	// known. After an unknown outcome an unfenced failure/error is not retried
	// while it reports true: the retry could land on the newer activation.
	Superseded func() bool
	// Result, if non-nil, receives what happened to the command.
	Result *JobCommandResult
	// JobKey, when set, limits the policy to commands for that job: a worker
	// attaches its job's policy to the handler context, so a generated-client
	// command for the job follows the worker's retry rule and lease deadline,
	// while commands for other jobs sent with the same context do not.
	JobKey string
	// Scope, when non-zero, limits the policy to commands sent through the
	// SDK client with that trace scope (see NewScope): a same-numbered job on
	// another cluster, sent with the same context, does not inherit this job's
	// deadline or supersession state. A command whose sending client cannot be
	// determined does not inherit a scoped policy either.
	Scope uint64
	// UnknownIsFinal is set for the command that settles a job delivered over
	// FALCON: an unknown outcome is never resent, on any transport. Every other
	// command follows the job-command retry rule (contract.Step).
	UnknownIsFinal bool
	// FirstStatus, when non-zero, is the answer the command already got on
	// another transport (a FALCON commandResult), with its body in FirstBody.
	// It stands for the first attempt, so nothing is sent for that one.
	FirstStatus int
	FirstBody   string
}

// JobCommandResult records the attempts of one job command.
type JobCommandResult struct {
	// Attempts is the number of requests sent (or tried) for the command.
	Attempts int
	// Settled is non-zero when a retry got 404 (or 409 on a fenced command) and
	// was treated as done; it holds that status.
	Settled int
	// Unknown is set when any attempt had an unknown outcome (the command may
	// have been applied), even if later attempts only got not-applied errors.
	Unknown bool
}

type policyKey struct{}

// WithJobCommandPolicy attaches p to ctx for the job command sent with it.
func WithJobCommandPolicy(ctx context.Context, p JobCommandPolicy) context.Context {
	return context.WithValue(ctx, policyKey{}, p)
}

func policyFrom(ctx context.Context) JobCommandPolicy {
	p, _ := ctx.Value(policyKey{}).(JobCommandPolicy)
	return p
}

// leaseDeadline returns the instant after which an unfenced retry must not be
// sent, and whether the policy allows such retries at all.
func (p JobCommandPolicy) leaseDeadline() (time.Time, bool) {
	if !p.UnfencedWithinLease || p.Deadline.IsZero() || p.Now == nil {
		return time.Time{}, false
	}
	return p.Deadline.Add(-p.Margin), true
}

// appliesTo reports whether the policy attached to req's context governs req:
// it must target req's job and, when scoped, be sent through the policy's own
// SDK client. Anything else fails closed to the default policy.
func (p JobCommandPolicy) appliesTo(req *http.Request, jobKey string) bool {
	if p.JobKey != "" && p.JobKey != jobKey {
		return false
	}
	if p.Scope != 0 {
		inv := activeInvocation(req.Context())
		if inv == nil || inv.res.scope != p.Scope {
			return false
		}
	}
	return true
}

// lease is the kernel's lease state of the job's activation after delay: lost
// once a newer activation is known or, when bound is set, once the lease cutoff
// (deadline - margin) has been reached.
func (p JobCommandPolicy) lease(bound bool, delay time.Duration) contract.Lease {
	l := contract.LeaseHeld
	if p.superseded() {
		return l.Expire()
	}
	if stopAt, ok := p.leaseDeadline(); bound && ok && !p.Now().Add(delay).Before(stopAt) {
		return l.Expire()
	}
	return l
}

// MayRetry reports whether a command may be sent again after delay; unknown is
// set once an attempt may have been applied. In within-lease mode every retry of
// an unfenced failure/error is bounded by the lease cutoff: another worker may
// hold the job after it. After an unknown outcome such a command is retried only
// in that mode, and only while no newer activation is known.
func (p JobCommandPolicy) MayRetry(command contract.Command, fenced, unknown bool, delay time.Duration) bool {
	if fenced || command == contract.CommandComplete {
		return true
	}
	stopAt, bound := p.leaseDeadline()
	if unknown {
		return bound && p.lease(true, delay).MaySettle()
	}
	return !bound || p.Now().Add(delay).Before(stopAt)
}

// superseded reports whether a newer activation of the job is known.
func (p JobCommandPolicy) superseded() bool {
	return p.Superseded != nil && p.Superseded()
}

// jobCommandKind returns the final path segment of a job command
// ("completion", "failure" or "error").
func jobCommandKind(req *http.Request) string {
	return path.Base(strings.TrimSuffix(req.URL.Path, "/"))
}

// maxBodySniff caps how much of a job-command response body is read when
// sniffing it for the outcome; request bodies are read in full.
const maxBodySniff = 8 << 20

// leaseTokenOf returns the request body's jobLeaseToken, or "" when it has
// none or the body cannot be re-read.
func leaseTokenOf(req *http.Request) string {
	if req.GetBody == nil {
		return ""
	}
	body, err := req.GetBody()
	if err != nil || body == nil {
		return ""
	}
	defer func() { _ = body.Close() }()
	// Stream the replayable body instead of buffering it: a completion's
	// variables have no SDK size limit, and any truncation would drop the
	// token and turn this activation's reservation into an unfenced wildcard.
	return topLevelLeaseToken(body)
}

// commandIdentity returns the job key, kind and lease token of the logical
// command req belongs to: the TraceTransport invocation's when one is active
// (it keeps the first hop's identity across a redirect chain), else the first
// request of req's redirect chain.
func commandIdentity(req *http.Request) (jobKey, kind, token string) {
	if inv := activeInvocation(req.Context()); inv != nil {
		return inv.res.jobKey, inv.kind, inv.res.token
	}
	first := req
	for r := req.Response; r != nil && r.Request != nil; r = r.Request.Response {
		first = r.Request
	}
	return jobKeyOf(first), jobCommandKind(first), leaseTokenOf(first)
}

// settledResponse replaces a 404/409 received on a retry: the command was
// applied by an earlier attempt, the job is gone, or (fenced) it has been
// re-activated. All of these mean the command is done.
func settledResponse(req *http.Request) *http.Response {
	return &http.Response{
		Status:        "204 No Content",
		StatusCode:    http.StatusNoContent,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        http.Header{},
		Body:          http.NoBody,
		ContentLength: 0,
		Request:       req,
	}
}

// firstAnswer is the answer p.FirstStatus stands for, as a response to req.
func firstAnswer(req *http.Request, p JobCommandPolicy) *http.Response {
	closeRequestBody(req)
	resp := settledResponse(req)
	resp.StatusCode = p.FirstStatus
	resp.Status = fmt.Sprintf("%d %s", p.FirstStatus, http.StatusText(p.FirstStatus))
	resp.Body = io.NopCloser(strings.NewReader(p.FirstBody))
	resp.ContentLength = int64(len(p.FirstBody))
	return resp
}

// jobCommandRoundTrip applies the job-command retry rule.
func (t *Transport) jobCommandRoundTrip(req *http.Request, max int) (resp *http.Response, err error) {
	ctx := req.Context()
	// Retry and policy decisions follow the original command of a redirect
	// chain, not the hop's destination: a redirect must neither loosen the
	// retry rule (an unfenced failure redirected to ".../completion") nor
	// drop the job-bound lease policy (a hop off the job-command path).
	jobKey, kind, token := commandIdentity(req)
	prior := priorHopEvidence(req)
	if prior != nil {
		// A hop to another activation (camunda/orchestration-cluster-api-go#279),
		// job or route is refused: nothing is sent. The refusal keeps an
		// earlier hop's unknown outcome (see RefusedAfterUnknown).
		if rerr := checkHopTarget(req, jobKey, kind, token, prior.unknown); rerr != nil {
			closeRequestBody(req)
			return nil, rerr
		}
	}
	policy := policyFrom(ctx)
	if !policy.appliesTo(req, jobKey) {
		policy = JobCommandPolicy{}
	}
	fenced := token != ""
	retryUnknown := fenced || kind == "completion"
	stopAt, withinLease := policy.leaseDeadline()
	result := policy.Result
	if result == nil {
		result = &JobCommandResult{}
	}
	if prior != nil && prior.unknown {
		// An earlier hop of the chain may have applied the command: this hop
		// is a resend after an unknown outcome and is judged as one.
		result.Unknown = true
	}
	defer func() {
		traceJobCommand(req, result, resp, err)
		carryHopEvidence(req, resp, hopEvidence{unknown: result.Unknown})
	}()

	// canRetryUnknown reports whether an unknown outcome may be retried now,
	// after waiting delay.
	canRetryUnknown := func(delay time.Duration) bool {
		if retryUnknown {
			return true
		}
		return withinLease && policy.lease(true, delay).MaySettle()
	}

	// pastCutoff reports whether an unfenced fail/error retry may no longer be
	// sent because an earlier attempt's outcome is unknown and the lease cutoff
	// has been reached (or within-lease retries are off).
	// In within-lease mode every retry of an unfenced fail/error is bounded by
	// the lease, not-applied ones included: after deadline - margin another
	// worker may hold the job, whatever the previous attempt's outcome.
	leaseBound := !retryUnknown && withinLease
	pastCutoff := func() bool {
		if leaseBound {
			return !policy.Now().Before(stopAt) || (result.Unknown && policy.superseded())
		}
		if retryUnknown || !result.Unknown {
			return false
		}
		return true
	}

	if prior != nil && prior.unknown && policy.UnknownIsFinal && hopResendsCommand(req) {
		// The command is final once its outcome is unknown, on any hop: not
		// even a completion or a fenced command is resent.
		closeRequestBody(req)
		return nil, &hopRefusedErr{base: errHopUnknownIsFinal, priorUnknown: true}
	}

	if prior != nil && !fenced && req.Body != nil && req.Body != http.NoBody &&
		!policy.lease(leaseBound, 0).MaySettle() {
		// Every hop of an unfenced command re-checks the lease cutoff and the
		// activation before it is sent: once a newer activation exists (or the
		// lease cutoff has passed) the stale command could act on it, whatever
		// the earlier hops' outcome. Nothing is sent.
		closeRequestBody(req)
		return nil, &hopRefusedErr{base: errHopStaleActivation, priorUnknown: prior.unknown}
	}

	if prior != nil && prior.unknown && !retryUnknown && req.Body != nil && req.Body != http.NoBody && (pastCutoff() || !canRetryUnknown(0)) {
		// An unfenced failure/error whose earlier hop had an unknown outcome
		// may not be resent: it could land on a newer activation.
		closeRequestBody(req)
		return nil, &hopRefusedErr{base: errHopAfterUnknown, priorUnknown: true}
	}

	// publishUnknown records the command as soon as an attempt's outcome
	// becomes unknown, before any error-body read or retry backoff, so
	// OnUnknown warns without waiting for a stalled body or the retries. The
	// final record (deferred above) updates the same entry in place; only a
	// call inside a TraceTransport invocation is published early, as only
	// those are matched for that update.
	published := false
	publishUnknown := func(resp *http.Response, err error) {
		if published || activeInvocation(ctx) == nil {
			return
		}
		published = true
		traceJobCommand(req, result, resp, err)
	}

	command := contract.CommandComplete
	switch kind {
	case "failure":
		command = contract.CommandFail
	case "error":
		command = contract.CommandThrow
	}
	// mayResend asks the kernel whether this attempt is retried. The adapter
	// supplies what the kernel cannot see: whether the request was sent, an
	// unknown outcome already recorded (result.Unknown, or a truncated body),
	// and the lease clock as withinCutoff.
	// The settle machine then says whether the command may still go out.
	settle := NewSettlement(policy.UnknownIsFinal)
	mayResend := func(attempt, status int, sent, sawUnknown bool) bool {
		in := t.stepInput(contract.Job, attempt, max, status, sent)
		in.Command, in.Fenced = command, fenced
		in.SawUnknown = sawUnknown || result.Unknown
		in.WithinCutoff = canRetryUnknown(t.peekBackoff(attempt))
		if sawUnknown {
			settle.Observe(0, true)
		} else {
			settle.Observe(status, sent)
		}
		return settle.MayResend(contract.Step(in))
	}

	// Pool admission rule (checked once the blocking transport pool grants a
	// slot). For every command, fenced or not, a retry after a pool rejection
	// is bounded by the job's effective deadline. For an unfenced command the
	// first send behaves as it does without a pool, except that it is never
	// sent under the within-lease policy once the job's actual lease has expired; a retry, or a first send
	// whose cutoff passed while it was queued, is not sent.
	poolRetry := false
	// sends counts every underlying RoundTrip, pool rejections included.
	sends := 0
	supersededAtStart := policy.superseded()
	pastCutoffAtStart := leaseBound && !policy.Now().Before(stopAt)
	sendCtx := WithAdmissionCheck(ctx, func() error {
		if !hopResendsCommand(req) {
			// A redirect hop turned into a GET sends no command: it cannot
			// act on another activation, so the command rule does not apply.
			return nil
		}
		if poolRetry {
			if _, ok := t.poolDeadlineLeft(policy, leaseBound, stopAt); !ok {
				return ErrAdmissionCutoff
			}
		}
		if fenced {
			return nil
		}
		retrying := sends > 1
		// A completion may complete a reactivated job (contract.Step): its
		// ordinary retries are not stopped by a newer activation, only a
		// retry after a pool rejection is.
		supersessionApplies := kind != "completion" || poolRetry
		if (supersessionApplies && policy.superseded() && (!supersededAtStart || result.Unknown)) ||
			(leaseBound && !policy.Now().Before(stopAt) && (!pastCutoffAtStart || retrying)) {
			return ErrAdmissionCutoff
		}
		if leaseBound && !policy.Now().Before(policy.Deadline) {
			// The lease itself has expired: another activation may hold it.
			return ErrAdmissionCutoff
		}
		return nil
	})
	roundTrip := func() (*http.Response, error) {
		sends++
		result.Attempts = sends
		// Only the original request got that answer: a redirect hop inherits
		// the policy, but nothing has answered it yet.
		if prior == nil && policy.FirstStatus != 0 && sends == 1 {
			return firstAnswer(req, policy), nil
		}
		if sendCtx == ctx {
			return t.base().RoundTrip(req)
		}
		resp, err := t.base().RoundTrip(req.WithContext(sendCtx))
		if resp != nil {
			resp.Request = req
		}
		return resp, err
	}

	var lastResp *http.Response
	var lastErr error
	for attempt := 0; attempt < max; attempt++ {
		if attempt > 0 {
			if req.Body != nil && req.GetBody == nil {
				break
			}
			delay := t.backoff(attempt - 1)
			// Do not sleep into the lease cutoff only to give up after waking.
			if leaseBound && !policy.Now().Add(delay).Before(stopAt) {
				break
			}
			if err := t.doSleep(ctx, delay); err != nil {
				return nil, err
			}
			// Recheck right before sending: backoff may wake late, and a
			// not-applied attempt after an unknown one must not bypass the cutoff.
			if pastCutoff() {
				break
			}
			// Rewind only once the command is about to be sent, so no exit
			// above abandons an open body.
			if req.Body != nil {
				body, err := req.GetBody()
				if err != nil {
					break
				}
				req.Body = body
			}
		}

		resp, err := roundTrip()
		// A command the transport pool rejected locally was never sent:
		// retry it under contract.PoolRejectionStep until the job's lease
		// deadline, so a busy pool (a pending activation long poll, say)
		// cannot drop a finished handler's command without sending it.
		for rejected := 1; err != nil && IsPoolRejected(err) && ctx.Err() == nil; rejected++ {
			ok, werr := t.retryPoolRejection(req, policy, leaseBound, stopAt, fenced, rejected)
			if werr != nil {
				// Cancelled while waiting: the command was never sent.
				return nil, werr
			}
			if !ok {
				break
			}
			poolRetry = true
			resp, err = roundTrip()
		}
		poolRetry = false
		if err != nil {
			lastErr, lastResp = err, nil
			outcome := Classify(Evidence{Err: err})
			if outcome == OutcomeUnknown {
				result.Unknown = true
				publishUnknown(nil, err)
			}
			// Stop when the request itself is done; a transport-local
			// deadline (e.g. ResponseHeaderTimeout) follows the retry rule.
			if ctx.Err() != nil || errors.Is(err, context.Canceled) || IsTerminalError(err) {
				return nil, err
			}
			if !mayResend(attempt, 0, outcome == OutcomeUnknown, false) {
				return nil, err
			}
			continue
		}

		// A resend is any attempt after an earlier one, including the first
		// attempt of a redirect hop after an earlier hop's unknown outcome:
		// its 404/409 means the command already landed and settles it.
		resend := hopResendsCommand(req) && (attempt > 0 || (prior != nil && prior.unknown))
		if resend && (resp.StatusCode == http.StatusNotFound || (fenced && resp.StatusCode == http.StatusConflict)) {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			result.Settled = resp.StatusCode
			if t.OnSettled != nil {
				t.OnSettled(req, resp.StatusCode, result.Attempts)
			}
			return settledResponse(req), nil
		}

		// Any 5xx other than a not-applied status (503) may have been applied and
		// follows the unknown-outcome retry rule, matching classifyRESTJobCommandErr.
		outcome := Classify(Evidence{Status: resp.StatusCode})
		if outcome == OutcomeUnknown {
			result.Unknown = true
			publishUnknown(resp, nil)
		}
		// A 504 that reports the end of a probe is terminal: the kernel sees
		// only the status, the adapter reads the problem title.
		if isTerminalGatewayTimeout(resp) {
			return resp, nil
		}
		if !mayResend(attempt, resp.StatusCode, true, false) {
			return resp, nil
		}
		// Buffer the body so the retained response is still readable if the
		// loop ends without another send (cutoff reached, body not re-readable).
		// A read error is kept: whoever reads the retained body gets it, so a
		// truncated response is not mistaken for a complete one.
		// A body over the limit is kept as a read error (ErrResponseTooLarge):
		// it was not seen in full, so it classifies as unknown.
		data, rerr := readLimited(resp.Body, maxBodySniff)
		_ = resp.Body.Close()
		var body io.Reader = bytes.NewReader(data)
		if rerr != nil {
			body = io.MultiReader(body, errReader{rerr})
		}
		resp.Body = io.NopCloser(body)
		lastResp, lastErr = resp, nil
		if Classify(Evidence{Status: resp.StatusCode, BodyErr: rerr}) == OutcomeUnknown && rerr != nil {
			// A truncated response leaves the outcome uncertain: record it so a
			// later response cannot erase it, and retry only where an unknown
			// outcome may be retried.
			result.Unknown = true
			publishUnknown(resp, nil)
			if !mayResend(attempt, resp.StatusCode, true, true) {
				return resp, nil
			}
		}
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return lastResp, nil
}

// retryPoolRejection applies contract.PoolRejectionStep to a job command the
// transport pool rejected locally (rejected is the rejected attempt, 1-based).
// It waits the jittered delay and rewinds the body, and reports whether the
// command should be sent again. The deadline is the job's lease deadline
// (deadline - margin when the command is lease-bound); without one, or once a
// newer activation of an unfenced command's job is known, it gives up.
func (t *Transport) retryPoolRejection(req *http.Request, policy JobCommandPolicy, leaseBound bool, stopAt time.Time,
	fenced bool, rejected int) (bool, error) {
	if !fenced && policy.superseded() {
		return false, nil
	}
	left, ok := t.poolDeadlineLeft(policy, leaseBound, stopAt)
	if !ok {
		return false, nil
	}
	// The kernel's clock unit is abstract: pass nanoseconds so a
	// sub-millisecond BaseDelay keeps its precision.
	maxD := max(t.Cfg.MaxDelay, time.Nanosecond)
	baseD := t.Cfg.BaseDelay
	if baseD <= 0 || baseD > maxD {
		baseD = maxD
	}
	d := contract.PoolRejectionStep(contract.PoolCallJobCommand, min(rejected, contract.MaxAttemptCount), 0,
		int64(left), int64(baseD), int64(maxD))
	if d.Action != contract.ActionRetry {
		return false, nil
	}
	if req.Body != nil && req.Body != http.NoBody && req.GetBody == nil {
		return false, nil
	}
	if err := t.doSleep(req.Context(), t.jitter(time.Duration(d.Delay))); err != nil {
		// The command was never sent: keep that evidence so the caller does
		// not classify the cancellation as an unknown outcome.
		return false, MarkTerminalPreSend(err)
	}
	// Recheck after the wait: it may wake late, past the lease deadline, or
	// a newer activation of an unfenced command's job may have arrived.
	if !fenced && policy.superseded() {
		return false, nil
	}
	if _, ok := t.poolDeadlineLeft(policy, leaseBound, stopAt); !ok {
		return false, nil
	}
	if req.Body != nil && req.Body != http.NoBody {
		body, err := req.GetBody()
		if err != nil {
			return false, nil
		}
		if req.Body != nil {
			_ = req.Body.Close()
		}
		req.Body = body
	}
	return true, nil
}

// poolDeadlineLeft is the time left until the job's lease deadline (0 when
// there is none); ok is false once a known deadline has passed.
func (t *Transport) poolDeadlineLeft(policy JobCommandPolicy, leaseBound bool, stopAt time.Time) (time.Duration, bool) {
	if policy.Now == nil || policy.Deadline.IsZero() {
		return 0, true
	}
	deadline := policy.Deadline
	if leaseBound {
		deadline = stopAt
	}
	left := deadline.Sub(policy.Now())
	if left <= 0 {
		return 0, false
	}
	return left, true
}

// peekBackoff is the largest delay the next attempt can wait, used to decide
// whether that attempt would still land before the lease deadline.
func (t *Transport) peekBackoff(attempt int) time.Duration {
	return t.delayCeiling(attempt)
}

// TracedCommand is one job command recorded by a CommandTrace.
type TracedCommand struct {
	// JobKey is the job the command targeted (from the request path).
	JobKey string
	// Kind is the command's path segment ("completion", "failure" or "error").
	Kind string
	// Result is what happened across the command's attempts.
	Result JobCommandResult
	// Failed is set when the command ended in an error or a non-2xx response.
	Failed bool
	// Logged is set when the caller already logged the command's failure
	// (see ClaimLog), so the worker does not log it again.
	Logged bool
	// UnknownWarned is set when OnUnknown claimed the command: its
	// unknown-outcome warning was already emitted when the outcome became
	// unknown.
	UnknownWarned bool

	// err is the transport error the command ended in, if any.
	err error
	// resp is the response the command ended in, if any.
	resp *http.Response
	// mapped is the error the SDK built from resp (see AttachResponseError).
	mapped error
	// invocation identifies the TraceTransport call that sent the command (0
	// when none did), so the outer layer recognises a command an inner retry
	// layer already recorded without comparing error values.
	invocation uint64
	// scope identifies the SDK client (cluster) that sent the command, 0 when
	// unknown; token is the command's lease token. With JobKey they identify
	// the activation the command was for.
	scope uint64
	token string
	// command identifies the logical command across the hops of a redirect
	// chain (each hop is its own invocation), so every hop is attributed to
	// one command.
	command uint64
	// priorHops is the number of attempts the earlier hops of the redirect
	// chain contributed to Result.Attempts, so a later record of the current
	// hop (same invocation) adds its own attempts to them exactly once.
	priorHops int
	// helper is set for a command an activated-job helper sent: the helper
	// logs its own failure, so OnUnknown never claims it.
	helper bool
	// origin is the context the command's first hop entered the trace with:
	// the context of the generated-client call that sent it, so an error that
	// call returned can be matched to its own traced command.
	origin context.Context
}

// Outcome classifies the command with the single job-command classifier,
// folding in an unknown outcome any attempt saw.
func (c *TracedCommand) Outcome() Outcome {
	if c.Result.Unknown && c.Result.Settled == 0 {
		return OutcomeUnknown
	}
	if c.Result.Settled != 0 {
		return OutcomeApplied
	}
	if !c.Failed {
		return OutcomeApplied
	}
	if c.resp == nil {
		// Every recorder classified the transport error into Result.Unknown
		// already (with Classify, or the SDK's error classifier for a
		// request that failed before reaching the transport).
		return OutcomeNotApplied
	}
	if c.resp.StatusCode < 300 {
		// A 2xx whose body or mapping failed: the answer was not read in full.
		return OutcomeUnknown
	}
	return Classify(Evidence{Status: c.resp.StatusCode})
}

// possiblyApplied reports whether the command may have been applied.
func (c *TracedCommand) possiblyApplied() bool {
	o := c.Outcome()
	return o == OutcomeApplied || o == OutcomeUnknown
}

// reservation identifies one activation's terminal-command slot: the SDK
// client (cluster) the command goes to, the job key and the lease token.
type reservation struct {
	scope  uint64
	jobKey string
	token  string
}

// conflicts reports whether a and b may be the same activation. An empty
// token (an unfenced command) cannot be told apart from any activation of the
// same job on the same cluster, so it conflicts with all of them.
//
// A zero scope (a command recorded outside a TraceTransport, or a trace with
// no client scope) cannot be told apart from any client either.
func (a reservation) conflicts(b reservation) bool {
	return (a.scope == b.scope || a.scope == 0 || b.scope == 0) && a.jobKey == b.jobKey &&
		(a.token == "" || b.token == "" || a.token == b.token)
}

func (c *TracedCommand) reservation() reservation {
	return reservation{scope: c.scope, jobKey: c.JobKey, token: c.token}
}

// produced reports whether err is, or wraps, the error this command produced.
//
// The match is a bounded, cycle-safe walk (see boundedIs), never an unbounded
// errors.Is: err may come from a handler (for example a self-unwrapping
// adapter) and must not hang attribution. Callers run it outside t.mu.
func (c *TracedCommand) produced(err error) bool {
	return (c.err != nil && boundedIs(err, c.err)) || (c.mapped != nil && boundedIs(err, c.mapped))
}

// maxIsWalkNodes caps the nodes boundedIs visits.
const maxIsWalkNodes = 256

// boundedIs is errors.Is with a node budget and cycle detection: it follows
// Unwrap() error and Unwrap() []error (as errors.Is does) and honours an Is
// method, but visits at most maxIsWalkNodes distinct nodes. A tree it cannot
// finish walking does not match.
func boundedIs(err, target error) bool {
	if err == nil || target == nil {
		return err == target
	}
	targetComparable := reflect.ValueOf(target).Comparable()
	var seen []error
	stack := []error{err}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if cur == nil {
			continue
		}
		// Value-level comparability: a comparable struct type can still hold a
		// non-comparable value in an interface field, and == would panic.
		// A non-comparable value is treated as not seen; the budget bounds it.
		curComparable := reflect.ValueOf(cur).Comparable()
		if curComparable {
			dup := false
			for _, v := range seen {
				if reflect.TypeOf(v) == reflect.TypeOf(cur) && reflect.ValueOf(v).Comparable() && v == cur {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
		}
		if len(seen) >= maxIsWalkNodes {
			return false
		}
		seen = append(seen, cur)
		if targetComparable && curComparable && reflect.TypeOf(cur) == reflect.TypeOf(target) && cur == target {
			return true
		}
		if x, ok := cur.(interface{ Is(error) bool }); ok && x.Is(target) {
			return true
		}
		switch u := cur.(type) {
		case interface{ Unwrap() error }:
			stack = append(stack, u.Unwrap())
		case interface{ Unwrap() []error }:
			for i := len(u.Unwrap()) - 1; i >= 0; i-- {
				stack = append(stack, u.Unwrap()[i])
			}
		}
	}
	return false
}

// failedCandidates snapshots, under t.mu, the failed commands that keep
// reports, newest first, with their indices in t.commands (append-only).
func (t *CommandTrace) failedCandidates(keep func(*TracedCommand) bool) ([]int, []TracedCommand) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var idx []int
	var cmds []TracedCommand
	for i := len(t.commands) - 1; i >= 0; i-- {
		if c := &t.commands[i]; c.Failed && keep(c) {
			idx = append(idx, i)
			cmds = append(cmds, *c)
		}
	}
	return idx, cmds
}

// ErrTerminalCommandRefused is returned, without sending anything, for a job
// command on a job that already has a terminal command in flight, one that may
// have been applied, or one the worker has taken over (see CommandTrace.Seal).
// Sending it could apply a second terminal command to the same activation.
var ErrTerminalCommandRefused = errors.New("camunda: a terminal command for this job was already sent or is in flight; not sending another")

// refusedError is the ErrTerminalCommandRefused a CommandTrace returns. It
// records which trace (that is, which activation) refused the command, so a
// refusal is never attributed to another activation of the same job key.
type refusedError struct {
	trace *CommandTrace
	res   reservation
}

func (e *refusedError) Error() string        { return ErrTerminalCommandRefused.Error() }
func (e *refusedError) Is(target error) bool { return target == ErrTerminalCommandRefused }

// RefusedBy reports whether err is a terminal-command refusal that trace t
// issued for jobKey. A refusal from any other activation's trace (another
// activation of the same job key) does not count.
func RefusedBy(err error, t *CommandTrace, jobKey string) bool {
	var re *refusedError
	return t != nil && errors.As(err, &re) && re.trace == t && re.res.jobKey == jobKey
}

// RefusedByActivation is RefusedBy restricted to one activation: the refused
// command must be one that could target the activation with lease token
// token on the trace's client. A refusal of a command fenced to another
// activation (or sent through another client) does not count. An unfenced
// refused command cannot be told apart from this activation, so it counts.
func RefusedByActivation(err error, t *CommandTrace, jobKey, token string) bool {
	var re *refusedError
	if t == nil || !errors.As(err, &re) || re.trace != t || re.res.jobKey != jobKey {
		return false
	}
	return re.res.conflicts(reservation{scope: t.Scope, jobKey: jobKey, token: token})
}

// CommandTrace records every job command sent with a context, so a worker can
// recognise an error a handler got from a command on its own job even when the
// command was sent through a call that does not mark its errors. It also
// enforces at most one terminal command per activation: a command is refused
// while another for the same job is in flight, after one that may have been
// applied, and once the worker has sealed the job.
type CommandTrace struct {
	// Scope, when non-zero, is the SDK client the trace belongs to (see
	// NewScope): the queries the worker makes by job key (Seal,
	// PossiblyApplied, the log claims) then only see commands sent through
	// that client, so a same-numbered job on another cluster sharing the
	// context neither blocks nor suppresses this one's commands.
	Scope uint64
	// OnUnknown, when set, is called once for each command sent outside an
	// activated-job helper (the raw or generated client) at the moment its
	// outcome becomes unknown, so the warning never waits for the handler to
	// return. The command is claimed as logged first, so no other path warns
	// about it again. It is called without the trace's lock held.
	OnUnknown func(TracedCommand)

	mu       sync.Mutex
	commands []TracedCommand
	inFlight []reservation
	sealed   []reservation
}

// scopes numbers SDK clients; 0 is never issued.
var scopes atomic.Uint64

// NewScope returns a fresh client scope for a TraceTransport and the
// CommandTraces of the same client.
func NewScope() uint64 { return scopes.Add(1) }

// inScope reports whether c was sent through the trace's own client. A
// command with no scope (recorded outside a TraceTransport) is in every scope.
func (t *CommandTrace) inScope(c *TracedCommand) bool {
	return t.Scope == 0 || c.scope == 0 || c.scope == t.Scope
}

// matches reports whether c is an in-scope command for jobKey.
func (t *CommandTrace) matches(c *TracedCommand, jobKey string) bool {
	return c.JobKey == jobKey && t.inScope(c)
}

// jobKeyOf returns the job key of a job-command request path.
func jobKeyOf(req *http.Request) string {
	return path.Base(path.Dir(strings.TrimSuffix(req.URL.Path, "/")))
}

// begin reserves the right to send a terminal command for jobKey. It fails
// with ErrTerminalCommandRefused when the job is sealed, has a command in
// flight, or has a command that may have been applied.
//
// The slot is per activation (r): a command for another job, another lease
// token of the job, or the same job key on another cluster is not blocked.
func (t *CommandTrace) begin(r reservation) error { return t.beginCommand(r, 0) }

// beginCommand is begin for a hop of command: a redirect continuation of
// command is not refused because of command's own earlier hops (their
// possibly-applied outcome is the same logical command), but seals, other
// in-flight reservations and every other command still refuse it.
func (t *CommandTrace) beginCommand(r reservation, command uint64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, s := range t.sealed {
		if s.conflicts(r) {
			return &refusedError{trace: t, res: r}
		}
	}
	for _, f := range t.inFlight {
		if f.conflicts(r) {
			return &refusedError{trace: t, res: r}
		}
	}
	for i := range t.commands {
		if c := &t.commands[i]; (command == 0 || c.command != command) && c.reservation().conflicts(r) && c.possiblyApplied() {
			return &refusedError{trace: t, res: r}
		}
	}
	t.inFlight = append(t.inFlight, r)
	return nil
}

// Seal hands jobKey over to the worker: from now on every command for it sent
// with the trace's context is refused. It reports whether the worker may send
// its own terminal command, that is whether no command for the job is in
// flight and none may have been applied.
//
// Seal covers every activation of jobKey; SealActivation limits it to one.
func (t *CommandTrace) Seal(jobKey string) bool { return t.SealActivation(jobKey, "") }

// SealActivation is Seal for the activation of jobKey with lease token token.
// Commands for other lease tokens of the job are neither refused nor counted;
// an unfenced command (no token) cannot be told apart from this activation,
// so it still is. An empty token covers every activation.
func (t *CommandTrace) SealActivation(jobKey, token string) bool {
	if t == nil {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	r := reservation{scope: t.Scope, jobKey: jobKey, token: token}
	t.sealed = append(t.sealed, r)
	for _, f := range t.inFlight {
		if f.conflicts(r) {
			return false
		}
	}
	_, applied := t.possiblyAppliedLocked(jobKey, token)
	return !applied
}

type traceKey struct{}

// WithCommandTrace attaches t to ctx; job commands sent with ctx are recorded in it.
func WithCommandTrace(ctx context.Context, t *CommandTrace) context.Context {
	return context.WithValue(ctx, traceKey{}, t)
}

// FailedWith returns the most recent failed command for jobKey whose error err
// is or wraps. A handler error unrelated to the command (the handler caught the
// command's error and returned another one) matches nothing.
func (t *CommandTrace) FailedWith(jobKey string, err error) (TracedCommand, bool) {
	return t.FailedWithActivation(jobKey, "", err)
}

// FailedWithActivation is FailedWith for the activation of jobKey with lease
// token token (empty: any activation). A command for another lease token of
// the job is another activation's and matches nothing.
func (t *CommandTrace) FailedWithActivation(jobKey, token string, err error) (TracedCommand, bool) {
	if t == nil || err == nil {
		return TracedCommand{}, false
	}
	r := reservation{scope: t.Scope, jobKey: jobKey, token: token}
	// Match outside t.mu: err is handler-supplied.
	_, cands := t.failedCandidates(func(c *TracedCommand) bool {
		return t.matches(c, jobKey) && c.reservation().conflicts(r)
	})
	for i := range cands {
		if cands[i].produced(err) {
			return cands[i], true
		}
	}
	return TracedCommand{}, false
}

// PossiblyApplied returns the most recent command for jobKey that may have
// been applied: it succeeded, a retry found it settled (404/409), it ended in a
// 2xx the SDK could not read, or any attempt had an unknown outcome. After such
// a command the job must get no second terminal command.
func (t *CommandTrace) PossiblyApplied(jobKey string) (TracedCommand, bool) {
	return t.PossiblyAppliedActivation(jobKey, "")
}

// PossiblyAppliedActivation is PossiblyApplied for the activation of jobKey
// with lease token token (empty: any activation). A command for another lease
// token is another activation's and is ignored; an unfenced one is not.
func (t *CommandTrace) PossiblyAppliedActivation(jobKey, token string) (TracedCommand, bool) {
	if t == nil {
		return TracedCommand{}, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.possiblyAppliedLocked(jobKey, token)
}

func (t *CommandTrace) possiblyAppliedLocked(jobKey, token string) (TracedCommand, bool) {
	r := reservation{scope: t.Scope, jobKey: jobKey, token: token}
	for i := len(t.commands) - 1; i >= 0; i-- {
		c := &t.commands[i]
		if c.reservation().conflicts(r) && c.possiblyApplied() {
			return *c, true
		}
	}
	return TracedCommand{}, false
}

// ClaimLog claims, for the caller, the logging of the failed command for
// jobKey sent with ctx whose error err is or wraps. It reports false when that
// exact command's failure was already logged (for example by the worker), so
// each failure is logged exactly once. Matching on err, not on the latest
// failure for jobKey, keeps a concurrent command's outcome unclaimed. With no
// trace or no matching command the caller owns the log and it returns true.
func ClaimLog(ctx context.Context, jobKey string, err error) bool {
	t, _ := ctx.Value(traceKey{}).(*CommandTrace)
	return t.ClaimLog(jobKey, err)
}

// ClaimLog is the [ClaimLog] function for a trace held directly.
func (t *CommandTrace) ClaimLog(jobKey string, err error) bool {
	if t == nil || err == nil {
		return true
	}
	// The error identifies the command exactly, whichever client sent it:
	// no scope filter, so a command another SDK client sent with this trace
	// is claimed here and never warned about a second time. Match outside
	// t.mu (err is handler-supplied), then claim under it.
	idx, cands := t.failedCandidates(func(c *TracedCommand) bool { return c.JobKey == jobKey })
	for k := range cands {
		if cands[k].produced(err) {
			t.mu.Lock()
			defer t.mu.Unlock()
			c := &t.commands[idx[k]]
			if c.Logged {
				return false
			}
			c.Logged = true
			return true
		}
	}
	return true
}

// ClaimUnloggedUnknown atomically claims the warning for the latest failed
// command for jobKey with an unknown outcome nobody has logged. It returns that
// command and true only to the single caller that claimed it. Commands that
// succeeded or were already logged are skipped, so every independent unknown
// command (for example one per lease token) can be claimed: call it until it
// reports false to drain them all.
func (t *CommandTrace) ClaimUnloggedUnknown(jobKey string) (TracedCommand, bool) {
	if t == nil {
		return TracedCommand{}, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.commands) - 1; i >= 0; i-- {
		c := &t.commands[i]
		if !t.matches(c, jobKey) {
			continue
		}
		if c.Failed && !c.Logged && c.Outcome() == OutcomeUnknown {
			c.Logged = true
			return *c, true
		}
	}
	return TracedCommand{}, false
}

// ClaimFailedKind claims the logging of the latest failed command of kind
// for jobKey, for an error the trace could not attribute exactly (for example
// a raw generated-client error, which carries no response to attach). found
// reports whether such a command exists; claimed reports whether this caller
// now owns its log (false when it was already logged). The returned command
// carries the aggregated result to log.
func (t *CommandTrace) ClaimFailedKind(jobKey, kind string) (tc TracedCommand, found, claimed bool) {
	if t == nil {
		return TracedCommand{}, false, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.commands) - 1; i >= 0; i-- {
		if c := &t.commands[i]; t.matches(c, jobKey) && c.Kind == kind && c.Failed {
			if c.Logged {
				return *c, true, false
			}
			c.Logged = true
			return *c, true, true
		}
	}
	return TracedCommand{}, false, false
}

// ClaimFailedOrigin is ClaimFailedKind for the failed command of kind whose
// first hop's request context satisfies sentWith: the exact traced invocation
// a raw error came from (see SDKRequestSentWith). The HTTP client may wrap the
// caller's context (e.g. with its Timeout deadline) before the transport sees
// it, so the match is by a predicate rather than by identity. found is false
// when no such command was recorded.
func (t *CommandTrace) ClaimFailedOrigin(jobKey, kind string, sentWith func(context.Context) bool) (tc TracedCommand, found, claimed bool) {
	if t == nil || sentWith == nil {
		return TracedCommand{}, false, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.commands) - 1; i >= 0; i-- {
		if c := &t.commands[i]; c.origin != nil && t.matches(c, jobKey) && c.Kind == kind && c.Failed && sentWith(c.origin) {
			if c.Logged {
				return *c, true, false
			}
			c.Logged = true
			return *c, true, true
		}
	}
	return TracedCommand{}, false, false
}

// AttachResponseError records mapped as the error built from resp, so a traced
// command that ended in resp is recognised by that error.
func AttachResponseError(resp *http.Response, mapped error) {
	if resp == nil || resp.Request == nil || mapped == nil {
		return
	}
	t, _ := resp.Request.Context().Value(traceKey{}).(*CommandTrace)
	if t == nil {
		return
	}
	var claimed []TracedCommand
	defer func() { t.notifyUnknown(claimed) }()
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.commands {
		if t.commands[i].resp == resp {
			t.commands[i].mapped = mapped
			t.commands[i].Failed = true
			if tc, ok := t.claimUnknownLocked(&t.commands[i]); ok {
				claimed = append(claimed, tc)
			}
		}
	}
}

// FromContext returns the CommandTrace attached to ctx, or nil.
func FromContext(ctx context.Context) *CommandTrace {
	t, _ := ctx.Value(traceKey{}).(*CommandTrace)
	return t
}

// Len returns the number of commands recorded so far.
func (t *CommandTrace) Len() int {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.commands)
}

// RecordHelper records a job command sent by an activated-job helper that the
// transport chain did not record (for example a client built with a custom
// HTTP client), so the helper's attempt is still in the ledger. err is the
// error the helper returned (nil on success); unknown marks an outcome that
// may have been applied.
func (t *CommandTrace) RecordHelper(jobKey, kind string, result JobCommandResult, unknown bool, err error) {
	if t == nil {
		return
	}
	result.Unknown = result.Unknown || unknown
	// A fallback record never acquired a transport reservation (the command
	// may have failed before reaching the transport); record never releases
	// one, so another in-flight command for the same job stays reserved.
	t.record(TracedCommand{JobKey: jobKey, Kind: kind, Result: result, Failed: err != nil, Logged: err != nil, err: err,
		scope: t.Scope, helper: true})
}

// AttachResponseReadError records err, an error reading the body of resp, as
// the error the traced command that ended in resp produced. The command's
// outcome becomes unknown: the caller cannot tell what the server answered, so
// the error must be attributed to the command, never to a job handler.
func AttachResponseReadError(resp *http.Response, err error) {
	if resp == nil || resp.Request == nil || err == nil {
		return
	}
	t, _ := resp.Request.Context().Value(traceKey{}).(*CommandTrace)
	if t == nil {
		return
	}
	var claimed []TracedCommand
	defer func() { t.notifyUnknown(claimed) }()
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.commands {
		if t.commands[i].resp == resp {
			t.commands[i].mapped = err
			t.commands[i].Failed = true
			t.commands[i].Result.Unknown = true
			if tc, ok := t.claimUnknownLocked(&t.commands[i]); ok {
				claimed = append(claimed, tc)
			}
		}
	}
}

// record appends a traced command. It never releases a reservation: the
// TraceTransport call that acquired it releases it once the command is recorded.
//
// Nested SDK layers (an SDK HTTP client reused as another client's transport)
// share one TraceTransport invocation, so a command one of them already
// recorded is updated in place rather than recorded twice. The outer layer's
// response and error win (they are what the caller sees), but an unknown
// outcome an inner layer saw is kept.
func (t *CommandTrace) record(c TracedCommand) {
	t.mu.Lock()
	prev := t.recordLocked(c)
	tc, ok := t.claimUnknownLocked(prev)
	t.mu.Unlock()
	if ok {
		t.OnUnknown(tc)
	}
}

// recordLocked is record's update; it returns the stored command. t.mu must
// be held.
func (t *CommandTrace) recordLocked(c TracedCommand) *TracedCommand {
	if c.invocation != 0 {
		for i := range t.commands {
			if prev := &t.commands[i]; prev.invocation == c.invocation {
				c.Result.Unknown = c.Result.Unknown || prev.Result.Unknown
				c.priorHops = prev.priorHops
				c.Result.Attempts = max(c.Result.Attempts+prev.priorHops, prev.Result.Attempts)
				if c.Result.Settled == 0 {
					c.Result.Settled = prev.Result.Settled
				}
				c.Logged = c.Logged || prev.Logged
				c.helper = c.helper || prev.helper
				c.UnknownWarned = c.UnknownWarned || prev.UnknownWarned
				*prev = c
				return prev
			}
		}
	}
	if c.command != 0 {
		// A later hop of a redirect chain: one command, every hop's attempts
		// counted and an unknown outcome on any hop kept.
		for i := range t.commands {
			if prev := &t.commands[i]; prev.command == c.command {
				c.Result.Unknown = c.Result.Unknown || prev.Result.Unknown
				c.priorHops = prev.Result.Attempts
				c.Result.Attempts += prev.Result.Attempts
				c.Logged = c.Logged || prev.Logged
				c.helper = c.helper || prev.helper
				c.UnknownWarned = c.UnknownWarned || prev.UnknownWarned
				*prev = c
				return prev
			}
		}
	}
	t.commands = append(t.commands, c)
	return &t.commands[len(t.commands)-1]
}

// claimUnknownLocked claims c for OnUnknown when its outcome just became
// unknown and nobody has logged it. It returns the command to report and
// true only once per command. t.mu must be held.
func (t *CommandTrace) claimUnknownLocked(c *TracedCommand) (TracedCommand, bool) {
	if t.OnUnknown == nil || c.helper || c.Logged || !c.Failed || c.Outcome() != OutcomeUnknown {
		return TracedCommand{}, false
	}
	c.Logged = true
	c.UnknownWarned = true
	return *c, true
}

// notifyUnknown reports the claimed commands to OnUnknown, outside the lock.
func (t *CommandTrace) notifyUnknown(claimed []TracedCommand) {
	for _, c := range claimed {
		t.OnUnknown(c)
	}
}

// release frees the reservation begin acquired for r.
func (t *CommandTrace) release(r reservation) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.releaseLocked(r)
}

func (t *CommandTrace) releaseLocked(r reservation) {
	for i, f := range t.inFlight {
		if f == r {
			t.inFlight = append(t.inFlight[:i], t.inFlight[i+1:]...)
			return
		}
	}
}

type recordProbeKey struct{}

// WithRecordProbe returns a context whose job command, when the transport
// chain traces it, sets the returned flag. It tells one helper invocation
// whether its own command was recorded, independently of concurrent ones.
func WithRecordProbe(ctx context.Context) (context.Context, *atomic.Bool) {
	f := new(atomic.Bool)
	return context.WithValue(ctx, recordProbeKey{}, f), f
}

// traceJobCommand records the command sent with req in the context's trace.
func traceJobCommand(req *http.Request, result *JobCommandResult, resp *http.Response, err error) {
	t, _ := req.Context().Value(traceKey{}).(*CommandTrace)
	if t == nil {
		return
	}
	// A supplied RoundTripper may omit Response.Request; restore it so the
	// SDK's mapped error can be attached to this traced command.
	if resp != nil && resp.Request == nil {
		resp.Request = req
	}
	f, _ := req.Context().Value(recordProbeKey{}).(*atomic.Bool)
	if f != nil {
		f.Store(true)
	}
	p := strings.TrimSuffix(req.URL.Path, "/")
	tc := TracedCommand{
		JobKey: path.Base(path.Dir(p)),
		Kind:   path.Base(p),
		Result: *result,
		Failed: err != nil || resp == nil || resp.StatusCode >= 300,
		err:    err,
		resp:   resp,
		helper: f != nil,
	}
	if inv := activeInvocation(req.Context()); inv != nil {
		tc.invocation, tc.scope, tc.token, tc.command = inv.id, inv.res.scope, inv.res.token, inv.command
		tc.origin = inv.origin
		// A redirect hop may change the method or path; it is still the
		// original command for the original activation.
		tc.JobKey, tc.Kind = inv.res.jobKey, inv.kind
	} else {
		tc.token = leaseTokenOf(req)
	}
	t.record(tc)
}

// TraceTransport records job commands in the request context's CommandTrace
// and observes body-read failures at the response-body boundary. It is the
// outermost layer of every SDK HTTP client, including one supplied with
// WithHTTPClient, so a command is attributed whichever path sent it (the
// facade, the raw client, or a custom transport) and a truncated body marks
// the command's outcome unknown even when no SDK error mapping runs.
type TraceTransport struct {
	// Base sends the request; nil means http.DefaultTransport.
	Base http.RoundTripper
	// IsJobCommand selects the requests to trace.
	IsJobCommand func(*http.Request) bool
	// Scope identifies the SDK client this transport belongs to (see
	// NewScope). Reservations are per client, job key and lease token.
	Scope uint64
	// NoRetry is set when no SDK retry layer sits below (WithHTTPClient):
	// the redirect-hop resend admission the retry layer applies after an
	// unknown outcome is then applied here.
	NoRetry bool
}

// invocationKey carries the TraceTransport invocation a request belongs to.
type invocationKey struct{}

// invocation is one outermost TraceTransport call. Nested SDK layers join it
// only while it is active: a context that escapes the call (for example a
// response's Request context reused for another command) carries a finished
// invocation, so the next command through it is reserved and recorded anew
// instead of inheriting this call's ownership.
type invocation struct {
	id uint64
	// command is shared by every hop of one redirect chain.
	command uint64
	// kind is the command's kind ("completion", "failure" or "error"), from
	// the first hop of its redirect chain.
	kind   string
	trace  *CommandTrace
	res    reservation
	active atomic.Bool
	// continued is set once a redirect hop has continued this invocation:
	// continuation admission is single-use, so a resent clone of a hop's
	// request is checked like any other command.
	continued atomic.Bool
	// origin is the request context the invocation started from.
	origin context.Context
}

// activeInvocation returns the in-progress invocation ctx belongs to, or nil.
func activeInvocation(ctx context.Context) *invocation {
	inv, _ := ctx.Value(invocationKey{}).(*invocation)
	if inv == nil || !inv.active.Load() {
		return nil
	}
	return inv
}

// invocations numbers TraceTransport calls; 0 is never issued.
var invocations atomic.Uint64

// RoundTrip implements http.RoundTripper.
func (t *TraceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.roundTrip(req)
	return capErrorBody(resp), err
}

// capErrorBody bounds the body of an error response (status >= 400) that is
// not already capped by a tracedBody, so every request through the SDK client
// (automatic worker acknowledgements, untraced commands, any other operation)
// reads at most maxBodySniff bytes of an error body; past that the read fails
// with ErrResponseTooLarge.
func capErrorBody(resp *http.Response) *http.Response {
	if resp == nil || resp.StatusCode < 400 || resp.Body == nil || resp.Body == http.NoBody {
		return resp
	}
	switch resp.Body.(type) {
	case *tracedBody, *cappedBody:
		return resp
	}
	resp.Body = &cappedBody{ReadCloser: resp.Body}
	return resp
}

// cappedBody limits an error-response body to maxBodySniff bytes. A body of
// exactly the limit still ends cleanly.
type cappedBody struct {
	io.ReadCloser
	read int64
}

func (b *cappedBody) Read(p []byte) (int, error) {
	if b.read >= maxBodySniff {
		var one [1]byte
		n, err := b.ReadCloser.Read(one[:])
		if n == 0 && err != nil {
			return 0, err
		}
		return 0, ErrResponseTooLarge
	}
	if rem := maxBodySniff - b.read; int64(len(p)) > rem {
		p = p[:rem]
	}
	n, err := b.ReadCloser.Read(p)
	b.read += int64(n)
	return n, err
}

// sendJobCommandHop sends a job-command request (or a redirect hop of one)
// and restores a Response.Request a supplied RoundTripper omitted. Without it
// redirect admission would mistake the next hop for the original command, and
// error mapping would lose the command's identity.
//
// A 307/308 answer to a command whose body cannot be replayed (GetBody nil)
// is never followed by net/http.Client, and the 3xx would otherwise reach the
// caller as an ordinary rejection. The server's handling of the sent body is
// not known, so the answer fails closed with ErrUnreplayableRedirect, which
// classifies as an unknown outcome.
func sendJobCommandHop(base http.RoundTripper, req *http.Request) (*http.Response, error) {
	resp, err := base.RoundTrip(req)
	if resp != nil && resp.Request == nil {
		resp.Request = req
	}
	if err == nil && unreplayableRedirect(req, resp) {
		if resp.Body != nil {
			_, _ = io.CopyN(io.Discard, resp.Body, redirectSlurpLimit)
			_ = resp.Body.Close()
		}
		return nil, fmt.Errorf("%w (HTTP %d to %s)", ErrUnreplayableRedirect, resp.StatusCode, resp.Header.Get("Location"))
	}
	return resp, err
}

// ErrUnreplayableRedirect reports a 307/308 redirect of a job command whose
// body cannot be re-sent. The command's outcome is unknown.
var ErrUnreplayableRedirect = errors.New("job command redirected with a body that cannot be re-sent")

// unreplayableRedirect reports whether resp is a 307/308 redirect that
// net/http.Client cannot follow because req's body has no GetBody.
func unreplayableRedirect(req *http.Request, resp *http.Response) bool {
	if resp == nil || (resp.StatusCode != http.StatusTemporaryRedirect && resp.StatusCode != http.StatusPermanentRedirect) {
		return false
	}
	if resp.Header.Get("Location") == "" {
		return false
	}
	return req.GetBody == nil && req.Body != nil && req.Body != http.NoBody
}

func (t *TraceTransport) roundTrip(req *http.Request) (*http.Response, error) {
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	tr, _ := req.Context().Value(traceKey{}).(*CommandTrace)
	if tr == nil {
		// No worker trace (e.g. context.Background()): a redirect hop of a
		// job command is still held to the command's route and activation,
		// and a redirect body cut short still marks the outcome unknown.
		first := chainFirst(req)
		if t.IsJobCommand == nil || !t.IsJobCommand(first) {
			return base.RoundTrip(req)
		}
		if req.Response != nil {
			if rerr := t.admitHop(req, jobKeyOf(first), jobCommandKind(first), leaseTokenOf(first)); rerr != nil {
				closeRequestBody(req)
				return nil, rerr
			}
		}
		settle := t.noRetrySettlement(req, first)
		resp, err := sendJobCommandHop(base, req)
		if code := settle(resp, err); code != 0 {
			resp = settledResponse(req)
		}
		watchRedirectBody(req, resp)
		return resp, err
	}
	// http.Client follows a redirect by sending a new request whose Response
	// is the redirect it follows: that hop belongs to the same command, even
	// when it changes the method (POST to GET) or leaves the job-command
	// path, so it is detected before the job-command filter.
	var prev *invocation
	if req.Response != nil && req.Response.Request != nil {
		if p, _ := req.Response.Request.Context().Value(invocationKey{}).(*invocation); p != nil && p.trace == tr {
			prev = p
		}
	}
	if prev == nil && (t.IsJobCommand == nil || !t.IsJobCommand(req)) {
		return base.RoundTrip(req)
	}
	// At most one terminal command per activation: refuse, before anything is
	// sent, a command on an activation that already has one in flight, one
	// that may have been applied, or one the worker has sealed. The outermost
	// TraceTransport owns the reservation; a nested one (an SDK HTTP client
	// reused as another client's transport) joins its active invocation, so
	// the command is reserved and recorded once. The reservation is released
	// once the command's outcome is final: when its response body is finished
	// (read to the end, failed, or closed), so a body-read failure is recorded
	// before another terminal command may be sent.
	if outer := activeInvocation(req.Context()); outer != nil && outer.trace == tr {
		resp, err := sendJobCommandHop(base, req)
		if !tr.hasInvocation(outer.id) || errors.Is(err, ErrUnreplayableRedirect) {
			traceJobCommand(req, singleAttempt(resp, err), resp, err)
		}
		return resp, err
	}
	inv := &invocation{id: invocations.Add(1), trace: tr,
		res: reservation{scope: t.Scope, jobKey: jobKeyOf(req), token: leaseTokenOf(req)}, kind: jobCommandKind(req)}
	inv.command = inv.id
	inv.origin = req.Context()
	continuation := uint64(0)
	if prev != nil {
		// Keep the original command's activation: the hop's own path and
		// body need not name the job. A hop whose body names another
		// activation is refused, whichever transport sits below.
		if rerr := t.admitHop(req, prev.res.jobKey, prev.kind, prev.res.token); rerr != nil {
			closeRequestBody(req)
			return nil, rerr
		}
		inv.res, inv.kind = prev.res, prev.kind
		// Only the single admitted continuation keeps the command's
		// identity; a resent clone is a new send with its own ID, so its
		// outcome is never merged into an already-logged record.
		if prev.continued.CompareAndSwap(false, true) {
			inv.command = prev.command
			continuation = inv.command
		}
	}
	if berr := tr.beginCommand(inv.res, continuation); berr != nil {
		// A RoundTripper must close the request body even on error.
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, berr
	}
	inv.active.Store(true)
	req = req.WithContext(context.WithValue(req.Context(), invocationKey{}, inv))
	resp, err := t.roundTripOwned(base, req, inv)
	return resp, err
}

// noRetrySettlement returns, for a TraceTransport with no SDK retry layer
// below (NoRetry), a check run on the hop's answer: a redirect hop sent after
// an earlier hop's unknown outcome that is answered 404 (or 409 on a fenced
// command) means the command already landed, as the retry layer settles it.
// The check drains and closes such a response and returns its status; it
// returns 0 otherwise. The prior evidence is read before the hop is sent.
func (t *TraceTransport) noRetrySettlement(req, first *http.Request) func(*http.Response, error) int {
	if !t.NoRetry {
		return func(*http.Response, error) int { return 0 }
	}
	prior := priorHopEvidence(req)
	if prior == nil || !prior.unknown || !hopResendsCommand(req) {
		// No unknown prior hop: settlement cannot run, so skip the
		// payload-sized lease-token scan of the body.
		return func(*http.Response, error) int { return 0 }
	}
	fenced := leaseTokenOf(first) != ""
	return func(resp *http.Response, err error) int {
		if err != nil || resp == nil {
			return 0
		}
		if resp.StatusCode != http.StatusNotFound && (!fenced || resp.StatusCode != http.StatusConflict) {
			return 0
		}
		if resp.Body != nil {
			_, _ = io.CopyN(io.Discard, resp.Body, maxBodySniff)
			_ = resp.Body.Close()
		}
		return resp.StatusCode
	}
}

// singleAttempt classifies one unretried attempt with the job-command
// classifier, so an uncertain outcome is never treated as not applied.
func singleAttempt(resp *http.Response, err error) *JobCommandResult {
	result := &JobCommandResult{Attempts: 1}
	if Classify(Evidence{Status: statusOf(resp), Err: err}) == OutcomeUnknown && (err != nil || resp != nil) {
		result.Unknown = true
	}
	return result
}

// roundTripOwned sends req for the invocation that holds its reservation.
func (t *TraceTransport) roundTripOwned(base http.RoundTripper, req *http.Request, inv *invocation) (*http.Response, error) {
	tr := inv.trace
	defer inv.active.Store(false)
	settle := t.noRetrySettlement(req, chainFirst(req))
	resp, err := sendJobCommandHop(base, req)
	if code := settle(resp, err); code != 0 {
		// A resend after an unknown outcome answered 404 (or 409 when
		// fenced): the command is done, as the retry layer would settle it.
		resp = settledResponse(req)
		traceJobCommand(req, &JobCommandResult{Attempts: 1, Unknown: true, Settled: code}, resp, nil)
	} else if !tr.hasInvocation(inv.id) || errors.Is(err, ErrUnreplayableRedirect) {
		// No inner retry layer recorded it (e.g. WithHTTPClient): classify
		// the single attempt the same way the retry layer would, without
		// retrying. An unreplayable redirect the inner layer recorded as a
		// rejection is re-recorded here as the unknown outcome it is.
		traceJobCommand(req, singleAttempt(resp, err), resp, err)
	}
	if resp != nil && resp.Body != nil && resp.Body != http.NoBody {
		resp.Body = &tracedBody{ReadCloser: resp.Body, trace: tr, resp: resp, res: inv.res}
	} else {
		tr.release(inv.res)
	}
	return resp, err
}

// CloseIdleConnections forwards to Base so http.Client.CloseIdleConnections
// still reaches the underlying transport through this wrapper.
func (t *TraceTransport) CloseIdleConnections() {
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	if c, ok := base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

// hasInvocation reports whether a command sent by TraceTransport call inv is recorded.
func (t *CommandTrace) hasInvocation(inv uint64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.commands {
		if t.commands[i].invocation == inv {
			return true
		}
	}
	return false
}

// tracedBody settles the traced command that ended in resp when its body is
// finished: read to a clean end, failed, or closed. Settling records the
// command's final outcome (unknown when the body failed or was closed before
// its end) and frees the reservation in one step under the trace lock, so no
// other terminal command for the job can be admitted before the outcome is
// recorded, whichever of Read and Close (possibly concurrent) finishes first.
type tracedBody struct {
	io.ReadCloser
	trace *CommandTrace
	resp  *http.Response
	res   reservation

	mu   sync.Mutex
	done bool
	// read counts the bytes read so far: it caps an error response (see
	// Read) and tells a fully drained redirect body apart (see Close).
	read atomic.Int64
}

func (b *tracedBody) Read(p []byte) (int, error) {
	// An error response (status >= 400) is only ever read for reporting, so
	// its body is capped at maxBodySniff: past that the read fails with
	// ErrResponseTooLarge (an unknown outcome) instead of letting the
	// consumer's io.ReadAll buffer an unbounded body.
	limited := b.resp != nil && b.resp.StatusCode >= 400
	if limited {
		if b.read.Load() >= maxBodySniff {
			// Probe one byte: a body of exactly the limit still ends cleanly.
			var one [1]byte
			n, err := b.ReadCloser.Read(one[:])
			if n == 0 && err == io.EOF { //nolint:errorlint // clean-end sentinel
				b.settle(nil, false)
				return 0, io.EOF
			}
			if n == 0 && err != nil {
				b.settle(err, true)
				return 0, err
			}
			b.settle(ErrResponseTooLarge, true)
			return 0, ErrResponseTooLarge
		}
		if rem := maxBodySniff - b.read.Load(); int64(len(p)) > rem {
			p = p[:rem]
		}
	}
	n, err := b.ReadCloser.Read(p)
	b.read.Add(int64(n))
	switch err { //nolint:errorlint // bare io.EOF is the clean-end sentinel
	case nil:
	case io.EOF: // bare io.EOF is the clean-end sentinel
		// Only a bare io.EOF is a clean end of body (the io.Reader contract).
		b.settle(nil, false)
	default:
		// A wrapped EOF or io.ErrUnexpectedEOF means the body was cut short.
		b.settle(err, true)
	}
	return n, err
}

// Close settles the command (unknown if its body was not read to the end)
// before closing the body and freeing the reservation.
func (b *tracedBody) Close() error {
	// net/http.Client drains a redirect body only up to redirectSlurpLimit
	// (and closes a longer declared one unread): such a body closed after the
	// client's bounded drain is complete, not cut short (as in redirectBody).
	read := b.read.Load()
	if b.resp != nil && b.resp.StatusCode >= 300 && b.resp.StatusCode < 400 &&
		redirectDrained(b.resp.ContentLength, read) {
		b.settle(nil, false)
		return b.ReadCloser.Close()
	}
	b.settle(nil, true)
	return b.ReadCloser.Close()
}

// settle runs once per body: it records readErr (or, with unknown set, an
// unknown outcome) and releases the reservation atomically.
func (b *tracedBody) settle(readErr error, unknown bool) {
	b.mu.Lock()
	if b.done {
		b.mu.Unlock()
		return
	}
	b.done = true
	b.mu.Unlock()
	b.trace.settleBody(b.resp, b.res, readErr, unknown)
}

// settleBody records the outcome of the command that ended in resp and frees
// its reservation r, under one lock acquisition.
func (t *CommandTrace) settleBody(resp *http.Response, r reservation, readErr error, unknown bool) {
	var claimed []TracedCommand
	defer func() { t.notifyUnknown(claimed) }()
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.commands {
		if c := &t.commands[i]; c.resp == resp {
			if readErr != nil {
				c.mapped = readErr
				c.Failed = true
			}
			if unknown {
				// A body that ended before it was read to the end (cut
				// short, or closed early) leaves even a 2xx outcome
				// unknown: the command did not end in a known success.
				c.Result.Unknown = true
				c.Failed = true
			}
			if tc, ok := t.claimUnknownLocked(c); ok {
				claimed = append(claimed, tc)
			}
		}
	}
	t.releaseLocked(r)
}

// hopEvidence is what the earlier hops of a redirect chain learned about the
// command, carried to the next hop on the redirect response's Request context.
type hopEvidence struct {
	// unknown is set once any attempt of any hop had an unknown outcome.
	unknown bool
}

type hopEvidenceKey struct{}

// priorHopEvidence returns the evidence of the hops before req in its redirect
// chain, or nil when req is the chain's first request.
func priorHopEvidence(req *http.Request) *hopEvidence {
	if req.Response == nil {
		return nil
	}
	ev := &hopEvidence{}
	t, _ := req.Context().Value(traceKey{}).(*CommandTrace)
	for r := req.Response; r != nil; r = r.Request.Response {
		// A redirect body settled after the hop returned (cut short or closed
		// before its end while http.Client drained it) marks the hop's
		// outcome unknown only in the trace: consult it too.
		if t != nil && t.respUnknown(r) {
			ev.unknown = true
		}
		if r.Request == nil {
			break
		}
		if e, _ := r.Request.Context().Value(hopEvidenceKey{}).(hopEvidence); e.unknown {
			ev.unknown = true
		}
		if f, _ := r.Request.Context().Value(redirectBodyKey{}).(*atomic.Bool); f != nil && f.Load() {
			ev.unknown = true
		}
	}
	return ev
}

// respUnknown reports whether the traced command that ended in resp has an
// unknown outcome.
func (t *CommandTrace) respUnknown(resp *http.Response) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.commands {
		if c := &t.commands[i]; c.resp == resp && c.Result.Unknown {
			return true
		}
	}
	return false
}

// carryHopEvidence attaches ev, merged with the chain's earlier evidence, to
// resp's Request, so a redirect hop http.Client sends next keeps it.
func carryHopEvidence(req *http.Request, resp *http.Response, ev hopEvidence) {
	if resp == nil || resp.StatusCode < 300 || resp.StatusCode >= 400 {
		return
	}
	if p := priorHopEvidence(req); p != nil && p.unknown {
		ev.unknown = true
	}
	if !ev.unknown {
		// Nothing to carry: leave the response's Request as the caller saw it.
		return
	}
	base := resp.Request
	if base == nil {
		base = req
	}
	resp.Request = base.WithContext(context.WithValue(base.Context(), hopEvidenceKey{}, ev))
}

// hopTargetsOtherActivation reports whether a redirect hop carrying a command
// body names another activation than token, the chain's original lease token:
// a different token, or none when the command was fenced (an unfenced resend
// cannot be told apart from a newer activation). A hop without a body (a 303
// turned into GET) sends no command and names no activation.
func hopTargetsOtherActivation(req *http.Request, token string) bool {
	if req.Body == nil || req.Body == http.NoBody {
		return false
	}
	return leaseTokenOf(req) != token
}

// hopTargetsOtherRoute reports whether a redirect hop leaves the route of the
// command it continues: its path is not .../jobs/<jobKey>/<kind> for the
// chain's original job key and command kind. A redirect may move the command
// to another host or base path, but never to another job or another command
// (or off the job-command path), where it would act on, or be attributed to,
// something else.
func hopTargetsOtherRoute(req *http.Request, jobKey, kind string) bool {
	segs := strings.Split(strings.TrimSuffix(req.URL.Path, "/"), "/")
	n := len(segs)
	return n < 3 || segs[n-3] != "jobs" || segs[n-2] != jobKey || segs[n-1] != kind
}

// hopResendsCommand reports whether a redirect hop re-sends the command: it
// is still a POST. A hop http.Client turned into a GET (301/302/303) sends no
// command, so its 404/409 is no evidence that the command landed and never
// settles it. Both the retry layer and a NoRetry TraceTransport (a custom
// client) apply this one rule.
func hopResendsCommand(req *http.Request) bool {
	return req.Method == http.MethodPost
}

func closeRequestBody(req *http.Request) {
	if req.Body != nil {
		_ = req.Body.Close()
	}
}

// OriginalRequest returns the first request of req's redirect chain: the
// command the caller sent. After a redirect a response's Request is the last
// hop (another URL, possibly another method); the command's identity is the
// original request's, on every client path.
func OriginalRequest(req *http.Request) *http.Request {
	if req == nil {
		return nil
	}
	return chainFirst(req)
}

// chainFirst returns the first request of req's redirect chain.
func chainFirst(req *http.Request) *http.Request {
	first := req
	for r := req.Response; r != nil && r.Request != nil; r = r.Request.Response {
		first = r.Request
	}
	return first
}

// checkHopTarget refuses a redirect hop that names another activation than
// token, or leaves the route .../jobs/<jobKey>/<kind>. priorUnknown records
// an earlier hop's unknown outcome on the refusal.
func checkHopTarget(req *http.Request, jobKey, kind, token string, priorUnknown bool) error {
	switch {
	case hopTargetsOtherActivation(req, token):
		return &hopRefusedErr{base: errHopActivationMismatch, priorUnknown: priorUnknown}
	case hopTargetsOtherRoute(req, jobKey, kind):
		return &hopRefusedErr{base: errHopRouteMismatch, priorUnknown: priorUnknown}
	}
	return nil
}

// admitHop decides at the trace boundary whether a redirect hop of the
// command (jobKey, kind, token) may be sent. Without an SDK retry layer below
// (NoRetry), it also applies the retry layer's resend rule: after an earlier
// hop's unknown outcome only a fenced command or a completion may be resent,
// and neither under a policy with UnknownIsFinal.
func (t *TraceTransport) admitHop(req *http.Request, jobKey, kind, token string) error {
	prior := priorHopEvidence(req)
	unknown := prior != nil && prior.unknown
	if err := checkHopTarget(req, jobKey, kind, token, unknown); err != nil {
		return err
	}
	// The hop's invocation is not active yet, so the policy's scope is matched
	// against this transport's (see JobCommandPolicy.appliesTo).
	if p := policyFrom(req.Context()); t.NoRetry && unknown && p.UnknownIsFinal && hopResendsCommand(req) &&
		(p.JobKey == "" || p.JobKey == jobKey) && (p.Scope == 0 || p.Scope == t.Scope) {
		return &hopRefusedErr{base: errHopUnknownIsFinal, priorUnknown: true}
	}
	if t.NoRetry && unknown && token == "" && kind != "completion" {
		return &hopRefusedErr{base: errHopAfterUnknown, priorUnknown: true}
	}
	return nil
}

// redirectBodyKey carries, on a redirect response's Request, the flag a
// redirectBody sets when the redirect's body was cut short.
type redirectBodyKey struct{}

// watchRedirectBody wraps the body of a redirect response to a job command
// sent without a worker trace, so a body cut short (or closed before its end)
// marks the hop's outcome unknown for the next hop (see priorHopEvidence).
func watchRedirectBody(req *http.Request, resp *http.Response) {
	if resp == nil || resp.StatusCode < 300 || resp.StatusCode >= 400 || resp.Body == nil || resp.Body == http.NoBody {
		return
	}
	flag := new(atomic.Bool)
	resp.Body = &redirectBody{ReadCloser: resp.Body, flag: flag, length: resp.ContentLength}
	base := resp.Request
	if base == nil {
		base = req
	}
	resp.Request = base.WithContext(context.WithValue(base.Context(), redirectBodyKey{}, flag))
}

// watchInitiatingRedirectBody wraps the body of a redirect answer to an
// initiating call so a body cut short (or closed before net/http.Client has
// drained it) records an unknown outcome on ctx's recorder.
func watchInitiatingRedirectBody(ctx context.Context, resp *http.Response) {
	if resp == nil || resp.StatusCode < 300 || resp.StatusCode >= 400 || resp.Body == nil || resp.Body == http.NoBody {
		return
	}
	flag, ok := ctx.Value(unknownRecorderKey{}).(*atomic.Bool)
	if !ok {
		return
	}
	resp.Body = &redirectBody{ReadCloser: resp.Body, flag: flag, length: resp.ContentLength}
}

// redirectSlurpLimit mirrors net/http.Client's maxBodySlurpSize: the client
// drains at most this many bytes of a redirect body, and closes a body whose
// declared Content-Length exceeds it without reading it.
const redirectSlurpLimit = 2 << 10

// redirectBody sets flag on a read error, or when it is closed before the
// bytes net/http.Client would drain (up to redirectSlurpLimit, or the declared
// Content-Length if smaller) have arrived. A long body the client stops
// reading on purpose is not a cut-short body.
type redirectBody struct {
	io.ReadCloser
	flag   *atomic.Bool
	done   atomic.Bool
	length int64 // declared Content-Length, -1 if unknown
	read   atomic.Int64
}

func (b *redirectBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.read.Add(int64(n))
	switch err { //nolint:errorlint // bare io.EOF is the clean-end sentinel
	case nil:
	case io.EOF:
		b.done.Store(true)
	default:
		b.flag.Store(true)
		b.done.Store(true)
	}
	return n, err
}

func (b *redirectBody) Close() error {
	if !b.done.Load() && !b.complete() {
		b.flag.Store(true)
	}
	return b.ReadCloser.Close()
}

// complete reports whether the bytes read cover everything net/http.Client
// drains from a redirect body before closing it.
func (b *redirectBody) complete() bool {
	return redirectDrained(b.length, b.read.Load())
}

// redirectDrained reports whether read bytes of a redirect body with declared
// length (-1 if unknown) cover everything net/http.Client drains before
// closing it.
func redirectDrained(length, read int64) bool {
	if length > redirectSlurpLimit {
		return true // the client closes such a body unread
	}
	want := int64(redirectSlurpLimit)
	if length >= 0 {
		want = length
	}
	return read >= want
}

// hopRefusedErr is a refused redirect hop. It keeps whether an earlier hop of
// the command had an unknown outcome, so the caller does not treat the
// refusal as "nothing applied".
type hopRefusedErr struct {
	base         error
	priorUnknown bool
}

func (e *hopRefusedErr) Error() string { return e.base.Error() }
func (e *hopRefusedErr) Unwrap() error { return e.base }
func (e *hopRefusedErr) PreSend() bool { return true }

// RefusedAfterUnknown reports whether err refuses a redirect hop of a command
// an earlier hop of which had an unknown outcome: the command may have been
// applied although the refused hop sent nothing.
func RefusedAfterUnknown(err error) bool {
	var h *hopRefusedErr
	return errors.As(err, &h) && h.priorUnknown
}

// errHopActivationMismatch refuses a redirect hop whose body names another
// activation than the command it continues. Nothing is sent.
var errHopActivationMismatch = refusal("redirect hop targets another activation of the job")

// errHopRouteMismatch refuses a redirect hop to another job or another route
// than the command it continues. Nothing is sent.
var errHopRouteMismatch = refusal("redirect hop targets another job or route")

// errHopAfterUnknown refuses a redirect hop of an unfenced failure/error after
// an earlier hop's unknown outcome, where no resend is allowed. Nothing is sent.
var errHopAfterUnknown = refusal("redirect hop would resend an unfenced command after an unknown outcome")

// errHopUnknownIsFinal refuses a redirect hop of a command that is final once
// its outcome is unknown (JobCommandPolicy.UnknownIsFinal).
var errHopUnknownIsFinal = refusal("redirect hop would resend a command that is final after an unknown outcome")

// errHopStaleActivation refuses a redirect hop of an unfenced command once a
// newer activation of the job exists or the lease cutoff has passed. Nothing
// is sent.
var errHopStaleActivation = refusal("redirect hop would send an unfenced command after the job was re-activated or its lease cutoff passed")

// refusal is an ErrTerminalCommandRefused with a reason; it is pre-send.
func refusal(reason string) error { return &refusedErr{reason: reason} }

type refusedErr struct{ reason string }

func (e *refusedErr) Error() string { return ErrTerminalCommandRefused.Error() + ": " + e.reason }
func (e *refusedErr) Unwrap() error { return ErrTerminalCommandRefused }
func (e *refusedErr) PreSend() bool { return true }

// ClaimAnyUnloggedUnknown is ClaimUnloggedUnknown for every command in the
// trace, whichever job it targeted and whichever SDK client (default or
// custom transport, this cluster or another) sent it: each unknown outcome
// recorded in the shared trace is claimed exactly once.
func (t *CommandTrace) ClaimAnyUnloggedUnknown() (TracedCommand, bool) {
	if t == nil {
		return TracedCommand{}, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.commands) - 1; i >= 0; i-- {
		if c := &t.commands[i]; c.Failed && !c.Logged && c.Outcome() == OutcomeUnknown {
			c.Logged = true
			return *c, true
		}
	}
	return TracedCommand{}, false
}

// RequestLeaseToken returns the jobLeaseToken in req's body, and whether the
// body could be read at all (a body that cannot be replayed leaves the token
// unknown). A readable body without a token reports "" and true.
func RequestLeaseToken(req *http.Request) (string, bool) {
	if req == nil {
		return "", false
	}
	if req.Body == nil || req.Body == http.NoBody {
		return "", true
	}
	if req.GetBody == nil {
		return "", false
	}
	return leaseTokenOf(req), true
}

// RequestIdentityError wraps a transport error of a job command with the
// lease token its request carried, so an error saved from one activation of
// a job can be told apart from the current activation's by identity rather
// than by its URL alone.
type RequestIdentityError struct {
	// LeaseToken is the request's jobLeaseToken ("" when it carried none).
	LeaseToken string
	Err        error
}

func (e *RequestIdentityError) Error() string { return e.Err.Error() }
func (e *RequestIdentityError) Unwrap() error { return e.Err }

// Timeout forwards the wrapped error's timeout classification: *url.Error
// inspects only its immediate cause, so the wrapper must not hide it.
func (e *RequestIdentityError) Timeout() bool {
	if t, ok := e.Err.(interface{ Timeout() bool }); ok {
		return t.Timeout()
	}
	return errors.Is(e.Err, context.DeadlineExceeded)
}

// Temporary forwards the wrapped error's temporary classification.
func (e *RequestIdentityError) Temporary() bool {
	if t, ok := e.Err.(interface{ Temporary() bool }); ok {
		return t.Temporary()
	}
	return e.Timeout()
}

// IdentityTransport wraps the transport error of every POST to a job-command
// path in a *RequestIdentityError carrying the request's lease token.
type IdentityTransport struct {
	Base http.RoundTripper
}

// RoundTrip implements http.RoundTripper.
func (t *IdentityTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.Base.RoundTrip(req)
	if err == nil || req.Method != http.MethodPost || !strings.Contains(req.URL.Path, "/jobs/") {
		return resp, err
	}
	token, known := RequestLeaseToken(req)
	if !known {
		return resp, err
	}
	return resp, &RequestIdentityError{LeaseToken: token, Err: err}
}

// CloseIdleConnections forwards to Base so http.Client.CloseIdleConnections
// still reaches the underlying transport through this wrapper.
func (t *IdentityTransport) CloseIdleConnections() {
	if c, ok := t.Base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

// UnknownActivation reports whether the trace holds a command for the
// activation of jobKey with lease token token (empty: any activation) whose
// outcome is unknown. A command that definitely did not apply (for example an
// HTTP 400) leaves the job active, so a business outcome can still be sent.
func (t *CommandTrace) UnknownActivation(jobKey, token string) bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	r := reservation{scope: t.Scope, jobKey: jobKey, token: token}
	for i := range t.commands {
		c := &t.commands[i]
		if t.matches(c, jobKey) && c.reservation().conflicts(r) && c.Outcome() == OutcomeUnknown {
			return true
		}
	}
	return false
}
