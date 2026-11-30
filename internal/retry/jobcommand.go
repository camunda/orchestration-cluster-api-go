package retry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path"
	"strings"
	"sync"
	"time"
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
// not-applied is 429, 503 or a connection failure before send; unknown is 502,
// 504 or a transport error after the request was sent.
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
	// Result, if non-nil, receives what happened to the command.
	Result *JobCommandResult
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

func policyFrom(ctx context.Context) (JobCommandPolicy, bool) {
	p, ok := ctx.Value(policyKey{}).(JobCommandPolicy)
	return p, ok
}

// leaseDeadline returns the instant after which an unfenced retry must not be
// sent, and whether the policy allows such retries at all.
func (p JobCommandPolicy) leaseDeadline() (time.Time, bool) {
	if !p.UnfencedWithinLease || p.Deadline.IsZero() || p.Now == nil {
		return time.Time{}, false
	}
	return p.Deadline.Add(-p.Margin), true
}

// jobCommandKind returns the final path segment of a job command
// ("completion", "failure" or "error").
func jobCommandKind(req *http.Request) string {
	return path.Base(strings.TrimSuffix(req.URL.Path, "/"))
}

// maxBodySniff bounds how much of a job-command body is read to find its token.
const maxBodySniff = 8 << 20

// hasLeaseToken reports whether the request body carries a non-empty
// jobLeaseToken. The body is read from a fresh GetBody copy, so the request
// itself is left untouched; a body that cannot be re-read counts as unfenced.
func hasLeaseToken(req *http.Request) bool {
	if req.GetBody == nil {
		return false
	}
	body, err := req.GetBody()
	if err != nil || body == nil {
		return false
	}
	defer func() { _ = body.Close() }()
	data, err := io.ReadAll(io.LimitReader(body, maxBodySniff))
	if err != nil || !bytes.Contains(data, []byte(`"jobLeaseToken"`)) {
		return false
	}
	var b struct {
		JobLeaseToken *string `json:"jobLeaseToken"`
	}
	if json.Unmarshal(data, &b) != nil || b.JobLeaseToken == nil {
		return false
	}
	return *b.JobLeaseToken != ""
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

// jobCommandRoundTrip applies the job-command retry rule.
func (t *Transport) jobCommandRoundTrip(req *http.Request, max int) (resp *http.Response, err error) {
	ctx := req.Context()
	// observers are the traces of every handler running for this job key when
	// there is more than one: the command cannot be attributed to one of them,
	// so each records it (see observe).
	var observers []*CommandTrace
	// finishPending ends the registration TraceLookup made for this command,
	// returning the traces of activations that started while it was in
	// flight (late observers); they must record its outcome too.
	var finishPending func() []*CommandTrace
	// raw is set for a command sent outside any handler's context: every
	// trace recording it shares it, so its unknown outcome is warned about
	// once, as soon as it is known, whatever the observing handlers do.
	var raw *rawUnknownWarning
	takeLate := func() []*CommandTrace {
		if finishPending == nil {
			return nil
		}
		f := finishPending
		finishPending = nil
		return f()
	}
	if traceFrom(ctx) == nil && t.TraceLookup != nil {
		// A command sent outside a handler's context (context.Background(),
		// the raw client) for a job a worker handler is working on is still
		// that handler's command: record it in the handler's trace, so its
		// outcome is known to the worker however the caller reports it.
		trs, fin := t.TraceLookup(jobKeyOf(req))
		finishPending = fin
		raw = &rawUnknownWarning{}
		switch len(trs) {
		case 0:
		case 1:
			req = req.WithContext(WithCommandTrace(ctx, trs[0]))
			ctx = req.Context()
		default:
			observers = trs
		}
	}
	// refuse releases every reservation taken for a command that is not sent.
	refuse := func(err error) (*http.Response, error) {
		for _, l := range takeLate() {
			l.Unobserve(jobKeyOf(req))
		}
		// A RoundTripper must close the request body even on error.
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	policy, ok := policyFrom(ctx)
	if !ok {
		// A command sent through a call that sets no policy (the generated
		// CompleteJob, FailJob, ThrowJobError) for a job a worker handler is
		// working on follows that worker's policy: its unfenced-retry mode
		// and its job's lease deadline.
		policy = traceFrom(ctx).jobPolicy(jobKeyOf(req))
	}
	fenced := hasLeaseToken(req)
	kind := jobCommandKind(req)
	retryUnknown := fenced || kind == "completion"
	stopAt, withinLease := policy.leaseDeadline()
	result := policy.Result
	if result == nil {
		result = &JobCommandResult{}
	}
	// At most one terminal command per activation: refuse, before anything is
	// sent, a command on a job that already has one in flight, one that may
	// have been applied, or one the worker has taken over.
	if trace := traceFrom(ctx); trace != nil {
		if berr := trace.begin(jobKeyOf(req)); berr != nil {
			return refuse(berr)
		}
	}
	// Reserve the command in every observer atomically with respect to Seal:
	// if any of them has already handed the job to its worker (a handler that
	// returned after TraceLookup snapshotted its trace), refuse the raw send,
	// so it cannot race the worker's own acknowledgement.
	for i, o := range observers {
		if !o.Observe(jobKeyOf(req)) {
			for _, r := range observers[:i] {
				r.Unobserve(jobKeyOf(req))
			}
			return refuse(ErrTerminalCommandRefused)
		}
	}
	defer func() {
		if resp != nil && resp.Request == nil {
			// A custom RoundTripper may leave Request unset; AttachResponseError
			// needs it to reconcile the response with the traces.
			resp.Request = req
		}
		capture := captureErrorBody(resp)
		traced := traceFrom(ctx) != nil
		// recipients collects every observer trace recording the command,
		// so an error the SDK maps from resp is attached to each of them.
		var recipients *responseObservers
		if resp != nil && raw != nil {
			recipients = &responseObservers{}
			resp.Request = resp.Request.WithContext(context.WithValue(resp.Request.Context(), responseObserversKey{}, recipients))
		}
		observe := func(trs []*CommandTrace, lres *JobCommandResult, lerr error, warned bool) {
			recipients.add(trs)
			observeJobCommand(trs, req, lres, resp, lerr, capture, warned, raw)
		}
		traceJobCommand(req, result, resp, err, capture, raw)
		observe(observers, result, err, traced)
		warned := traced || len(observers) > 0
		// seen holds the late observers already given the outcome; one that
		// registered in more than one window records the command once and
		// releases its extra reservation.
		var seenMu sync.Mutex
		seen := map[*CommandTrace]bool{}
		deliver := func(ls []*CommandTrace, lres *JobCommandResult, lerr error, w bool) {
			var trs []*CommandTrace
			seenMu.Lock()
			for _, l := range ls {
				if seen[l] {
					l.Unobserve(jobKeyOf(req))
					continue
				}
				seen[l] = true
				trs = append(trs, l)
			}
			seenMu.Unlock()
			observe(trs, lres, lerr, w)
		}
		if resp != nil && resp.StatusCode >= 300 && finishPending != nil && t.TraceLookup != nil {
			// An error status is the command's final outcome: activations
			// that registered while it was in flight record it now, not
			// when the caller finishes the body (which may stall). A fresh
			// registration, taken before the first ends, keeps the command
			// in flight for activations starting while the body is read;
			// with TraceLookupSettled they receive the known outcome as
			// they register instead of when the body ends.
			var next func() []*CommandTrace
			if t.TraceLookupSettled != nil {
				next = t.TraceLookupSettled(jobKeyOf(req), func(l *CommandTrace) {
					deliver([]*CommandTrace{l}, result, err, true)
				})
			} else {
				_, next = t.TraceLookup(jobKeyOf(req))
			}
			now := takeLate()
			finishPending = next
			deliver(now, result, err, warned)
			warned = warned || len(now) > 0
		}
		late := func(rerr error) {
			// An activation that started while the body was read records
			// the command's final outcome: a failed read of a success body
			// leaves it unknown, as it does for the earlier recipients.
			lres, lerr := result, err
			if rerr != nil && rerr != io.EOF && resp.StatusCode < 300 {
				r := *result
				if r.Settled == 0 {
					r.Unknown = true
				}
				lres, lerr = &r, rerr
			}
			deliver(takeLate(), lres, lerr, warned)
		}
		if resp == nil || resp.Body == nil || resp.Body == http.NoBody {
			late(nil)
			return
		}
		// The command stays in flight until its body is consumed: an
		// activation that starts while the caller still reads it must see
		// it too.
		resp.Body = &lateBody{ReadCloser: resp.Body, done: late}
	}()

	// canRetryUnknown reports whether an unknown outcome may be retried now,
	// after waiting delay.
	canRetryUnknown := func(delay time.Duration) bool {
		if retryUnknown {
			return true
		}
		return withinLease && policy.Now().Add(delay).Before(stopAt)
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
			return !policy.Now().Before(stopAt)
		}
		if retryUnknown || !result.Unknown {
			return false
		}
		return true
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
				// Every earlier attempt was not applied, so the command is
				// certainly not applied: keep that certainty (errors.Is still
				// sees the cancellation).
				if !result.Unknown {
					return nil, MarkPreSend(err)
				}
				return nil, err
			}
			// Recheck right before sending: backoff may wake late, and a
			// not-applied attempt after an unknown one must not bypass the cutoff.
			if pastCutoff() {
				break
			}
			// Take a fresh body only once the attempt is certain to be sent,
			// so no path between here and RoundTrip leaves one unclosed.
			if req.Body != nil {
				body, err := req.GetBody()
				if err != nil {
					break
				}
				req.Body = body
			}
		}

		result.Attempts = attempt + 1
		resp, err := t.base().RoundTrip(req)
		last := attempt == max-1
		if err != nil {
			lastErr, lastResp = err, nil
			if !IsPreSendError(err) {
				result.Unknown = true
			}
			// Stop when the request itself is done; a transport-local
			// deadline (e.g. ResponseHeaderTimeout) follows the retry rule.
			if ctx.Err() != nil || errors.Is(err, context.Canceled) || last {
				return nil, err
			}
			if !IsPreSendError(err) && !canRetryUnknown(t.peekBackoff(attempt)) {
				return nil, err
			}
			continue
		}

		if attempt > 0 && (resp.StatusCode == http.StatusNotFound || (fenced && resp.StatusCode == http.StatusConflict)) {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			result.Settled = resp.StatusCode
			if t.OnSettled != nil {
				t.OnSettled(req, resp.StatusCode, attempt+1)
			}
			return settledResponse(req), nil
		}

		// Any 5xx except 503 may have been applied, whether or not it is
		// retried (500, 501, 505… are not), matching classifyRESTJobCommandErr.
		if resp.StatusCode >= 500 && resp.StatusCode != http.StatusServiceUnavailable {
			result.Unknown = true
		}
		var retryable bool
		switch {
		case IsNotAppliedStatus(resp.StatusCode):
			retryable = true
		case resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusGatewayTimeout:
			// Check the cheap conditions first: the body is read only when
			// a retry is otherwise possible, so a stalled body never delays
			// returning (and warning about) a final 502/504.
			retryable = !last && canRetryUnknown(t.peekBackoff(attempt)) && !isTerminalGatewayTimeout(resp)
		}
		if !retryable || last {
			return resp, nil
		}
		// Buffer the body so the retained response is still readable if the
		// loop ends without another send (cutoff reached, body not re-readable).
		data, _ := io.ReadAll(io.LimitReader(resp.Body, maxBodySniff))
		_ = resp.Body.Close()
		resp.Body = io.NopCloser(bytes.NewReader(data))
		lastResp, lastErr = resp, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return lastResp, nil
}

// peekBackoff is the largest delay the next attempt can wait, used to decide
// whether that attempt would still land before the lease deadline.
func (t *Transport) peekBackoff(attempt int) time.Duration {
	shift := attempt
	if shift > 30 {
		shift = 30
	}
	exp := t.Cfg.BaseDelay * (1 << uint(shift))
	if exp <= 0 || exp > t.Cfg.MaxDelay {
		exp = t.Cfg.MaxDelay
	}
	return exp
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

	// err is the transport error the command ended in, if any.
	err error
	// resp is the response the command ended in, if any.
	resp *http.Response
	// mapped is the error the SDK built from resp (see AttachResponseError).
	mapped error
	// body holds the error response's body as the caller read it.
	body *bodyCapture
	// raw is set for a command sent outside any handler's context and shared
	// by every trace that records it: its unknown outcome is warned about
	// once, when it becomes unknown (see rawUnknownWarning).
	raw *rawUnknownWarning
}

// rawUnknownWarning emits, exactly once, the warning for a raw job command (one
// sent outside any handler's context) whose outcome is unknown. Every trace
// that records the command shares it, so the warning fires as soon as the
// outcome becomes unknown, through the first recipient with a warning hook,
// whatever the handlers observing it do afterwards: a slow or blocked handler
// cannot delay or suppress it.
type rawUnknownWarning struct {
	once sync.Once
}

// fire emits the warning for c through fn, unless it was emitted already.
func (w *rawUnknownWarning) fire(fn func(TracedCommand), c TracedCommand) {
	if w == nil || fn == nil {
		return
	}
	w.once.Do(func() { fn(c) })
}

// unknownOutcome reports whether c ended with an outcome nobody can know.
func (c *TracedCommand) unknownOutcome() bool {
	return c.Failed && c.Result.Unknown && c.Result.Settled == 0
}

// produced reports whether err is, or wraps, the error this command produced.
func (c *TracedCommand) produced(err error) bool {
	return (c.err != nil && errors.Is(err, c.err)) || (c.mapped != nil && errors.Is(err, c.mapped))
}

// ErrTerminalCommandRefused is returned, without sending anything, for a job
// command on a job that already has a terminal command in flight, one that may
// have been applied, or one the worker has taken over (see CommandTrace.Seal).
// Sending it could apply a second terminal command to the same activation.
var ErrTerminalCommandRefused = errors.New("camunda: a terminal command for this job was already sent or is in flight; not sending another")

// CommandTrace records every job command sent with a context, so a worker can
// recognise an error a handler got from a command on its own job even when the
// command was sent through a call that does not mark its errors. It also
// enforces at most one terminal command per activation: a command is refused
// while another for the same job is in flight, after one that may have been
// applied, and once the worker has sealed the job.
type CommandTrace struct {
	mu       sync.Mutex
	commands []TracedCommand
	inFlight map[string]int
	sealed   map[string]bool
	policies map[string]func() JobCommandPolicy
	// onLateUnknown is called, once, for a command on a sealed job that ends
	// with an unknown outcome nobody has logged yet.
	onLateUnknown func(TracedCommand)
	// onRawUnknown is called for a raw command (sent outside any handler's
	// context) recorded in this trace when its outcome becomes unknown; the
	// command's shared rawUnknownWarning makes it fire once across traces.
	onRawUnknown func(TracedCommand)
}

// OnRawUnknown sets fn to be called, as soon as its outcome becomes unknown,
// for a job command sent outside any handler's context that this trace
// records. The warning is shared with every other trace recording the same
// command and emitted exactly once, whatever the handlers do.
func (t *CommandTrace) OnRawUnknown(fn func(TracedCommand)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.onRawUnknown = fn
}

// SetJobPolicy makes fn the source of the policy for a command on jobKey sent
// with the trace's context through a call that attaches no policy of its own
// (for example a generated job command), so such a command follows the same
// retry rule and lease deadline as the worker's own helpers. fn is called once
// per command and must return a policy with a fresh Result.
func (t *CommandTrace) SetJobPolicy(jobKey string, fn func() JobCommandPolicy) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.policies == nil {
		t.policies = map[string]func() JobCommandPolicy{}
	}
	t.policies[jobKey] = fn
}

// jobPolicy returns the policy registered for jobKey, or the zero policy.
func (t *CommandTrace) jobPolicy(jobKey string) JobCommandPolicy {
	if t == nil {
		return JobCommandPolicy{}
	}
	t.mu.Lock()
	fn := t.policies[jobKey]
	t.mu.Unlock()
	if fn == nil {
		return JobCommandPolicy{}
	}
	return fn()
}

// OnLateUnknown sets fn to be called for a command that finishes after its
// job was sealed (for example one a handler left running on a goroutine) with
// an unknown outcome nobody has logged. The command is claimed as logged
// before fn runs, so its outcome is warned about exactly once.
func (t *CommandTrace) OnLateUnknown(fn func(TracedCommand)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.onLateUnknown = fn
}

func traceFrom(ctx context.Context) *CommandTrace {
	t, _ := ctx.Value(traceKey{}).(*CommandTrace)
	return t
}

// jobKeyOf returns the job key of a job-command request path.
func jobKeyOf(req *http.Request) string {
	return path.Base(path.Dir(strings.TrimSuffix(req.URL.Path, "/")))
}

// begin reserves the right to send a terminal command for jobKey. It fails
// with ErrTerminalCommandRefused when the job is sealed, has a command in
// flight, or has a command that may have been applied.
func (t *CommandTrace) begin(jobKey string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.sealed[jobKey] || t.inFlight[jobKey] > 0 {
		return ErrTerminalCommandRefused
	}
	if _, ok := t.possiblyAppliedLocked(jobKey); ok {
		return ErrTerminalCommandRefused
	}
	if t.inFlight == nil {
		t.inFlight = map[string]int{}
	}
	t.inFlight[jobKey]++
	return nil
}

// Seal hands jobKey over to the worker: from now on every command for it sent
// with the trace's context is refused. It reports whether the worker may send
// its own terminal command, that is whether no command for the job is in
// flight and none may have been applied.
func (t *CommandTrace) Seal(jobKey string) bool {
	if t == nil {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.sealed == nil {
		t.sealed = map[string]bool{}
	}
	t.sealed[jobKey] = true
	if t.inFlight[jobKey] > 0 {
		return false
	}
	_, applied := t.possiblyAppliedLocked(jobKey)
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
	if t == nil || err == nil {
		return TracedCommand{}, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.commands) - 1; i >= 0; i-- {
		if c := &t.commands[i]; c.JobKey == jobKey && c.Failed && c.produced(err) {
			return *c, true
		}
	}
	return TracedCommand{}, false
}

// PossiblyApplied returns the most recent command for jobKey that may have
// been applied: it succeeded, a retry found it settled (404/409), it ended in a
// 2xx the SDK could not read, or any attempt had an unknown outcome. After such
// a command the job must get no second terminal command.
func (t *CommandTrace) PossiblyApplied(jobKey string) (TracedCommand, bool) {
	if t == nil {
		return TracedCommand{}, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.possiblyAppliedLocked(jobKey)
}

func (t *CommandTrace) possiblyAppliedLocked(jobKey string) (TracedCommand, bool) {
	for i := len(t.commands) - 1; i >= 0; i-- {
		c := &t.commands[i]
		if c.JobKey != jobKey {
			continue
		}
		if !c.Failed || c.Result.Unknown || c.Result.Settled != 0 || (c.resp != nil && c.resp.StatusCode < 300) {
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
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.commands) - 1; i >= 0; i-- {
		if c := &t.commands[i]; c.JobKey == jobKey && c.Failed && c.produced(err) {
			if c.Logged {
				return false
			}
			c.Logged = true
			return true
		}
	}
	return true
}

// ClaimUnloggedUnknown atomically claims the warning for the possibly-applied
// command for jobKey when it failed with an unknown outcome nobody has logged.
// It returns that command and true only to the single caller that claimed it.
func (t *CommandTrace) ClaimUnloggedUnknown(jobKey string) (TracedCommand, bool) {
	if t == nil {
		return TracedCommand{}, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.commands) - 1; i >= 0; i-- {
		c := &t.commands[i]
		if c.JobKey != jobKey {
			continue
		}
		if !c.Failed || c.Result.Unknown || c.Result.Settled != 0 || (c.resp != nil && c.resp.StatusCode < 300) {
			if c.Failed && c.Result.Unknown && c.Result.Settled == 0 && !c.Logged {
				c.Logged = true
				return *c, true
			}
			return TracedCommand{}, false
		}
	}
	return TracedCommand{}, false
}

// AttachResponseError records mapped as the error built from resp, so a traced
// command that ended in resp is recognised by that error.
func AttachResponseError(resp *http.Response, mapped error) {
	if resp == nil || resp.Request == nil || mapped == nil {
		return
	}
	t, _ := resp.Request.Context().Value(traceKey{}).(*CommandTrace)
	t.attachResponseError(resp, mapped)
	// A command no single handler owned is recorded in observer traces
	// instead: attach the error there too, so each recognises it.
	if h, _ := resp.Request.Context().Value(responseObserversKey{}).(*responseObservers); h != nil {
		for _, o := range h.snapshot() {
			if o != t {
				o.attachResponseError(resp, mapped)
			}
		}
	}
}

type responseObserversKey struct{}

// responseObservers lists the observer traces that recorded a command sent
// outside any handler's context; it rides on the response's request context.
type responseObservers struct {
	mu   sync.Mutex
	list []*CommandTrace
}

func (h *responseObservers) add(trs []*CommandTrace) {
	if h == nil || len(trs) == 0 {
		return
	}
	h.mu.Lock()
	h.list = append(h.list, trs...)
	h.mu.Unlock()
}

func (h *responseObservers) snapshot() []*CommandTrace {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]*CommandTrace(nil), h.list...)
}

// attachResponseError is [AttachResponseError] for a trace held directly.
func (t *CommandTrace) attachResponseError(resp *http.Response, mapped error) {
	if t == nil {
		return
	}
	var late, raw []TracedCommand
	t.mu.Lock()
	for i := range t.commands {
		c := &t.commands[i]
		if c.resp != resp {
			continue
		}
		c.mapped = mapped
		c.Failed = true
		if resp.StatusCode < 300 && c.Result.Settled == 0 {
			// Success headers arrived but the body could not be read: the
			// command may have been applied, so its outcome is unknown.
			c.Result.Unknown = true
			if c.raw != nil {
				// A raw command's outcome is warned about now, once
				// across every trace recording it.
				c.Logged = true
				raw = append(raw, *c)
			} else if t.sealed[c.JobKey] && !c.Logged && t.onLateUnknown != nil {
				// The worker has already decided the job; nobody else
				// reconciles this outcome, so claim its warning here.
				c.Logged = true
				late = append(late, *c)
			}
		}
	}
	fn, rfn := t.onLateUnknown, t.onRawUnknown
	t.mu.Unlock()
	for _, c := range late {
		fn(c)
	}
	for _, c := range raw {
		c.raw.fire(rfn, c)
	}
}

func (t *CommandTrace) record(c TracedCommand) {
	t.mu.Lock()
	rawUnknown := c.raw != nil && c.unknownOutcome()
	if rawUnknown {
		// A raw command's unknown outcome is warned about through its
		// shared warning, never by a worker reconciling its own handler's
		// commands. A definite failure stays unlogged, so the worker's
		// normal error logging reports it.
		c.Logged = true
	}
	late := t.sealed[c.JobKey] && !c.Logged && c.unknownOutcome() && t.onLateUnknown != nil
	if late {
		// The worker has already decided the job; nobody else reconciles
		// this outcome, so claim its warning here.
		c.Logged = true
	}
	t.commands = append(t.commands, c)
	if t.inFlight[c.JobKey] > 0 {
		t.inFlight[c.JobKey]--
	}
	fn, rfn := t.onLateUnknown, t.onRawUnknown
	t.mu.Unlock()
	if late {
		fn(c)
	}
	if rawUnknown {
		c.raw.fire(rfn, c)
	}
}

// traceJobCommand records the command sent with req in the context's trace.
func traceJobCommand(req *http.Request, result *JobCommandResult, resp *http.Response, err error, capture *bodyCapture, raw *rawUnknownWarning) {
	t, _ := req.Context().Value(traceKey{}).(*CommandTrace)
	if t == nil {
		return
	}
	if resp != nil && resp.StatusCode < 300 && resp.Body != nil && resp.Body != http.NoBody {
		// A caller that reads the body itself (the raw generated client)
		// returns a read error without mapping it: reconcile it here, so a
		// truncated success response is an unknown outcome however it is read.
		resp.Body = &tracedBody{ReadCloser: resp.Body, onErr: func(err error) { AttachResponseError(resp, err) }}
	}
	p := strings.TrimSuffix(req.URL.Path, "/")
	t.record(TracedCommand{
		JobKey: path.Base(path.Dir(p)),
		Kind:   path.Base(p),
		Result: *result,
		Failed: err != nil || resp == nil || resp.StatusCode >= 300,
		err:    err,
		resp:   resp,
		body:   capture,
		raw:    raw,
	})
}

// TraceFrom returns the CommandTrace carried by ctx, or nil.
func TraceFrom(ctx context.Context) *CommandTrace { return traceFrom(ctx) }

// tracedBody reports a failed read of a traced command's success body to its
// trace, so the command's outcome becomes unknown.
type tracedBody struct {
	io.ReadCloser
	onErr func(error)
	once  sync.Once
}

func (b *tracedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && err != io.EOF {
		b.once.Do(func() { b.onErr(err) })
	}
	return n, err
}

// Observe counts a command on jobKey, sent while handlers for more than one
// activation of the job were running, as in flight in t, and reports true. The
// command belongs to one of those activations, not necessarily to t's, but
// until it ends t's worker must not send its own terminal command. It reports
// false, counting nothing, when t's trace for jobKey is already sealed; the
// caller then refuses the command.
func (t *CommandTrace) Observe(jobKey string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.sealed[jobKey] {
		return false
	}
	if t.inFlight == nil {
		t.inFlight = map[string]int{}
	}
	t.inFlight[jobKey]++
	return true
}

// Unobserve releases a reservation taken by Observe for a command that is not
// sent.
func (t *CommandTrace) Unobserve(jobKey string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.inFlight[jobKey] > 0 {
		t.inFlight[jobKey]--
	}
}

// observeJobCommand records a command that could not be attributed to one
// handler in every observer's trace, so none of those activations gets a
// second terminal command after one that may have been applied, and none is
// failed (decrementing its retries) after an unknown outcome. Only the first
// observer may warn about an unknown outcome, and none when warned is set (an
// earlier recipient already may), so it is warned about once.
func observeJobCommand(observers []*CommandTrace, req *http.Request, result *JobCommandResult, resp *http.Response, err error, capture *bodyCapture, warned bool, raw *rawUnknownWarning) {
	if len(observers) == 0 {
		return
	}
	if resp != nil && resp.StatusCode < 300 && resp.Body != nil && resp.Body != http.NoBody {
		// The raw client reads the body itself: a failed read makes the
		// command's outcome unknown in every observer.
		resp.Body = &tracedBody{ReadCloser: resp.Body, onErr: func(rerr error) {
			for _, o := range observers {
				o.attachResponseError(resp, rerr)
			}
		}}
	}
	p := strings.TrimSuffix(req.URL.Path, "/")
	for i, o := range observers {
		o.record(TracedCommand{
			JobKey: path.Base(path.Dir(p)),
			Kind:   path.Base(p),
			Result: *result,
			Failed: err != nil || resp == nil || resp.StatusCode >= 300,
			// A raw command's unknown outcome is marked logged by record
			// (its shared warning covers it); a definite raw failure stays
			// claimable in every recipient, so whichever worker sees the
			// error still logs it.
			Logged: raw == nil && (warned || i > 0),
			err:    err,
			resp:   resp,
			body:   capture,
			raw:    raw,
		})
	}
}

// bodyCapture keeps a copy of an error response's body as its reader reads
// it, so the error the generated client builds from that body (which carries
// no request URL) can be matched to the command. The copy is final once the
// reader stops: at EOF, at a read error, or at Close. A layer that reads only
// a prefix (the backpressure layer caps what it buffers) or hits a truncated
// body hands its own reader exactly the bytes it read, so the copy still
// equals the body the caller's error carries.
//
// end additionally records where the final read ended in the reader's buffer:
// io.ReadAll returns that buffer uncopied for small bodies, so it identifies
// the very response a body slice was read from, telling apart responses with
// equal bodies when it is available.
type bodyCapture struct {
	mu       sync.Mutex
	data     []byte
	complete bool
	overflow bool
	end      *byte
}

func (c *bodyCapture) bytes() ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.data, c.complete && !c.overflow
}

// readInto reports whether body is the very buffer this response's body was
// read into.
func (c *bodyCapture) readInto(body []byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.end == nil || len(body) >= cap(body) {
		return false
	}
	return &body[:len(body)+1][len(body)] == c.end
}

type capturingBody struct {
	io.ReadCloser
	c *bodyCapture
}

func (b *capturingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.c.mu.Lock()
	if !b.c.complete {
		if len(b.c.data)+n > maxBodySniff {
			b.c.overflow = true
		} else {
			b.c.data = append(b.c.data, p[:n]...)
		}
		if err != nil {
			b.c.complete = true
			if err == io.EOF && n < len(p) {
				b.c.end = &p[n]
			}
		}
	}
	b.c.mu.Unlock()
	return n, err
}

func (b *capturingBody) Close() error {
	b.c.mu.Lock()
	b.c.complete = true
	b.c.mu.Unlock()
	return b.ReadCloser.Close()
}

// captureErrorBody wraps an error response's body so what its reader reads is
// kept; it returns nil for a success response or no
// response.
func captureErrorBody(resp *http.Response) *bodyCapture {
	if resp == nil || resp.StatusCode < 300 {
		return nil
	}
	c := &bodyCapture{}
	if resp.Body == nil {
		c.complete = true
		return c
	}
	resp.Body = &capturingBody{ReadCloser: resp.Body, c: c}
	return c
}

// lateBody runs done once its body is read to EOF, fails, or is closed: a
// command stays in flight until its response body is consumed. done receives
// the read error that ended the body (io.EOF, a failure, or nil at Close).
type lateBody struct {
	io.ReadCloser
	once sync.Once
	done func(error)
}

func (b *lateBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		b.once.Do(func() { b.done(err) })
	}
	return n, err
}

func (b *lateBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(func() { b.done(nil) })
	return err
}

// AttachRawError matches err, an error a caller built from a failed command's
// response without a request URL (the generated client's error), to the
// failed command for jobKey whose error response body, as read, equals body
// and that no SDK error was built from yet. It fails closed on ambiguity: when
// another unmatched failed command in the trace (for any job) has the same
// body, only a command whose response was read into body itself (see
// readInto) matches. On a match err is recorded as that command's error (so
// FailedWith and ClaimLog see it) and it reports true.
func (t *CommandTrace) AttachRawError(jobKey string, body []byte, err error) bool {
	if t == nil || err == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	var match *TracedCommand
	candidates := 0
	for i := len(t.commands) - 1; i >= 0; i-- {
		c := &t.commands[i]
		if !c.Failed || c.resp == nil || c.body == nil || c.mapped != nil {
			continue
		}
		data, ok := c.body.bytes()
		if !ok || !bytes.Equal(data, body) {
			continue
		}
		if c.body.readInto(body) {
			// The very response body err was built from.
			if c.JobKey != jobKey {
				return false
			}
			c.mapped = err
			return true
		}
		candidates++
		if c.JobKey == jobKey && match == nil {
			match = c
		}
	}
	if match == nil || candidates != 1 {
		return false
	}
	match.mapped = err
	return true
}

// FailedWithBody returns a failed command for jobKey whose error response body
// equals body, for an error [CommandTrace.AttachRawError] could not attribute
// to exactly one command (two of the job's commands answered with the same
// body). A matching command for another job makes it report false. The
// error is then known to come from one of the job's commands, just not which:
// it must never be taken for a handler failure, which would fail the job and
// consume a retry after a command error. Among several matches it prefers one
// whose outcome is unknown, so the caller stays conservative.
func (t *CommandTrace) FailedWithBody(jobKey string, body []byte) (TracedCommand, bool) {
	if t == nil {
		return TracedCommand{}, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	var match *TracedCommand
	for i := len(t.commands) - 1; i >= 0; i-- {
		c := &t.commands[i]
		if !c.Failed || c.resp == nil || c.body == nil {
			continue
		}
		data, ok := c.body.bytes()
		if !ok || !bytes.Equal(data, body) {
			continue
		}
		if c.JobKey != jobKey {
			// The error may be another job's command failing: the
			// handler's own failure, as far as this job goes.
			return TracedCommand{}, false
		}
		if match == nil || (c.Result.Unknown && !match.Result.Unknown) {
			match = c
		}
	}
	if match == nil {
		return TracedCommand{}, false
	}
	return *match, true
}
