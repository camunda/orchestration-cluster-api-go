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
	"sync/atomic"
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
// 504 or a transport error after the request was sent. Any other 5xx (e.g. 500)
// is also unknown (possibly applied) but is not retried.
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
	// Fenced marks the command as carrying a jobLeaseToken. Callers that know
	// the job's lease (the SDK's own acks) set it, so fencing never depends on
	// inspecting the request body. When unset the body is scanned instead.
	Fenced bool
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

// superseded reports whether a newer activation of the job is known.
func (p JobCommandPolicy) superseded() bool {
	return p.Superseded != nil && p.Superseded()
}

// jobCommandKind returns the final path segment of a job command
// ("completion", "failure" or "error").
func jobCommandKind(req *http.Request) string {
	return path.Base(strings.TrimSuffix(req.URL.Path, "/"))
}

// maxBodySniff bounds how much of a response body is buffered for inspection.
const maxBodySniff = 8 << 20

// hasLeaseToken reports whether the request body carries a non-empty top-level
// jobLeaseToken. The body is read from a fresh GetBody copy, so the request
// itself is left untouched, and it is decoded as a stream: the answer does not
// depend on the body's size. A body that cannot be re-read or decoded counts
// as unfenced.
func hasLeaseToken(req *http.Request) bool {
	if req.GetBody == nil {
		return false
	}
	body, err := req.GetBody()
	if err != nil || body == nil {
		return false
	}
	defer func() { _ = body.Close() }()
	dec := json.NewDecoder(body)
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return false
	}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return false
		}
		if k, _ := key.(string); k == "jobLeaseToken" {
			var v *string
			if dec.Decode(&v) != nil || v == nil {
				return false
			}
			return *v != ""
		}
		var skip json.RawMessage
		if dec.Decode(&skip) != nil {
			return false
		}
	}
	return false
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
	policy := policyFrom(ctx)
	fenced := policy.Fenced || hasLeaseToken(req)
	kind := jobCommandKind(req)
	retryUnknown := fenced || kind == "completion"
	stopAt, withinLease := policy.leaseDeadline()
	result := policy.Result
	if result == nil {
		result = &JobCommandResult{}
	}
	defer func() { traceJobCommand(req, result, resp, err) }()

	// canRetryUnknown reports whether an unknown outcome may be retried now,
	// after waiting delay.
	canRetryUnknown := func(delay time.Duration) bool {
		if retryUnknown {
			return true
		}
		return withinLease && !policy.superseded() && policy.Now().Add(delay).Before(stopAt)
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

	var lastResp *http.Response
	var lastErr error
	for attempt := 0; attempt < max; attempt++ {
		if attempt > 0 {
			if req.Body != nil {
				if req.GetBody == nil {
					break
				}
				body, err := req.GetBody()
				if err != nil {
					break
				}
				req.Body = body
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

		// Any 5xx other than a not-applied status (503) may have been applied, whether or not it is
		// retried (500, 501, 505… are not), matching classifyRESTJobCommandErr.
		if resp.StatusCode >= 500 && !IsNotAppliedStatus(resp.StatusCode) {
			result.Unknown = true
		}
		var retryable bool
		switch {
		case IsNotAppliedStatus(resp.StatusCode):
			retryable = true
		case resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusGatewayTimeout:
			retryable = canRetryUnknown(t.peekBackoff(attempt))
		}
		if !retryable || last {
			return resp, nil
		}
		// Buffer the body so the retained response is still readable if the
		// loop ends without another send (cutoff reached, body not re-readable).
		// A read error is kept: whoever reads the retained body gets it, so a
		// truncated response is not mistaken for a complete one.
		data, rerr := io.ReadAll(io.LimitReader(resp.Body, maxBodySniff))
		_ = resp.Body.Close()
		var body io.Reader = bytes.NewReader(data)
		if rerr != nil {
			body = io.MultiReader(body, errReader{rerr})
		}
		resp.Body = io.NopCloser(body)
		lastResp, lastErr = resp, nil
		if rerr != nil {
			// A truncated response leaves the outcome uncertain: record it so a
			// later response cannot erase it, and retry only where an unknown
			// outcome may be retried.
			result.Unknown = true
			if !canRetryUnknown(t.peekBackoff(attempt)) {
				return resp, nil
			}
		}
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
	// invocation identifies the TraceTransport call that sent the command (0
	// when none did), so the outer layer recognises a command an inner retry
	// layer already recorded without comparing error values.
	invocation uint64
}

// produced reports whether err is, or wraps, the error this command produced.
func (c *TracedCommand) produced(err error) bool {
	return (c.err != nil && errors.Is(err, c.err)) || (c.mapped != nil && errors.Is(err, c.mapped))
}

// ErrTerminalCommandRefused is returned, without sending anything, for a job
// command on a job that already has a terminal command in flight, one that may
// have been applied, or one the worker has taken over (see CommandTrace.Seal).
// Sending it could apply a second terminal command to the same activation.
// The returned value is a *refusedError that matches this sentinel: test it with
// errors.Is (or RefusedBy), never with ==.
var ErrTerminalCommandRefused = errors.New("camunda: a terminal command for this job was already sent or is in flight; not sending another")

// refusedError is the ErrTerminalCommandRefused a CommandTrace returns. It
// records which trace (that is, which activation) refused the command, so a
// refusal is never attributed to another activation of the same job key.
type refusedError struct {
	trace  *CommandTrace
	jobKey string
}

func (e *refusedError) Error() string        { return ErrTerminalCommandRefused.Error() }
func (e *refusedError) Is(target error) bool { return target == ErrTerminalCommandRefused }

// RefusedBy reports whether err is a terminal-command refusal that trace t
// issued for jobKey. A refusal from any other activation's trace (another
// activation of the same job key) does not count.
func RefusedBy(err error, t *CommandTrace, jobKey string) bool {
	var re *refusedError
	return t != nil && errors.As(err, &re) && re.trace == t && re.jobKey == jobKey
}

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
		return &refusedError{trace: t, jobKey: jobKey}
	}
	if _, ok := t.possiblyAppliedLocked(jobKey); ok {
		return &refusedError{trace: t, jobKey: jobKey}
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

// traceOwnedKey marks a request whose job command an outer TraceTransport has
// already reserved, so a nested TraceTransport (an SDK HTTP client reused as
// another client's transport) does not reserve it again.
type traceOwnedKey struct{}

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
		if c := &t.commands[i]; c.JobKey == jobKey && c.Kind == kind && c.Failed {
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
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.commands {
		if t.commands[i].resp == resp {
			t.commands[i].mapped = mapped
			t.commands[i].Failed = true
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
	t.record(TracedCommand{JobKey: jobKey, Kind: kind, Result: result, Failed: err != nil, Logged: err != nil, err: err})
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
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.commands {
		if t.commands[i].resp == resp {
			t.commands[i].mapped = err
			t.commands[i].Failed = true
			t.commands[i].Result.Unknown = true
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
	defer t.mu.Unlock()
	if c.invocation != 0 {
		for i := range t.commands {
			if prev := &t.commands[i]; prev.invocation == c.invocation {
				c.Result.Unknown = c.Result.Unknown || prev.Result.Unknown
				c.Result.Attempts = max(c.Result.Attempts, prev.Result.Attempts)
				if c.Result.Settled == 0 {
					c.Result.Settled = prev.Result.Settled
				}
				c.Logged = c.Logged || prev.Logged
				*prev = c
				return
			}
		}
	}
	t.commands = append(t.commands, c)
}

// release frees the reservation begin acquired for jobKey.
func (t *CommandTrace) release(jobKey string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.inFlight[jobKey] > 0 {
		t.inFlight[jobKey]--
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
	if f, _ := req.Context().Value(recordProbeKey{}).(*atomic.Bool); f != nil {
		f.Store(true)
	}
	p := strings.TrimSuffix(req.URL.Path, "/")
	inv, _ := req.Context().Value(invocationKey{}).(uint64)
	t.record(TracedCommand{
		JobKey:     path.Base(path.Dir(p)),
		Kind:       path.Base(p),
		Result:     *result,
		Failed:     err != nil || resp == nil || resp.StatusCode >= 300,
		err:        err,
		resp:       resp,
		invocation: inv,
	})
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
}

// invocationKey carries the TraceTransport invocation a request belongs to.
type invocationKey struct{}

// invocations numbers TraceTransport calls; 0 is never issued.
var invocations atomic.Uint64

// RoundTrip implements http.RoundTripper.
func (t *TraceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	tr, _ := req.Context().Value(traceKey{}).(*CommandTrace)
	if tr == nil || t.IsJobCommand == nil || !t.IsJobCommand(req) {
		return base.RoundTrip(req)
	}
	// At most one terminal command per activation: refuse, before anything is
	// sent, a command on a job that already has one in flight, one that may
	// have been applied, or one the worker has sealed. The outermost
	// TraceTransport owns the reservation and releases it once recorded.
	// release frees this layer's reservation, if it owns one. It runs once
	// the command's outcome is final: when its response body is finished
	// (read to the end, failed, or closed), so a body-read failure is
	// recorded before another terminal command may be sent.
	owned := req.Context().Value(traceOwnedKey{}) == nil
	jobKey := jobKeyOf(req)
	if owned {
		if berr := tr.begin(jobKey); berr != nil {
			// A RoundTripper must close the request body even on error.
			if req.Body != nil {
				_ = req.Body.Close()
			}
			return nil, berr
		}
		req = req.WithContext(context.WithValue(req.Context(), traceOwnedKey{}, true))
	}
	// A nested TraceTransport joins the outer invocation, so the command is
	// recorded once however many SDK layers it passes through.
	inv, nested := req.Context().Value(invocationKey{}).(uint64)
	if !nested {
		inv = invocations.Add(1)
		req = req.WithContext(context.WithValue(req.Context(), invocationKey{}, inv))
	}
	resp, err := base.RoundTrip(req)
	if !tr.hasInvocation(inv) {
		// No inner retry layer recorded it (e.g. WithHTTPClient): classify
		// the single attempt the same way the retry layer would, without
		// retrying, so an uncertain outcome is never treated as not applied.
		result := &JobCommandResult{Attempts: 1}
		if err != nil && !IsPreSendError(err) {
			result.Unknown = true
		}
		if resp != nil && resp.StatusCode >= 500 && !IsNotAppliedStatus(resp.StatusCode) {
			result.Unknown = true
		}
		traceJobCommand(req, result, resp, err)
	}
	if resp != nil && resp.Body != nil && resp.Body != http.NoBody {
		resp.Body = &tracedBody{ReadCloser: resp.Body, trace: tr, resp: resp, jobKey: jobKey, owned: owned}
	} else if owned {
		tr.release(jobKey)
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
	trace  *CommandTrace
	resp   *http.Response
	jobKey string
	// owned reports whether this layer holds the job's reservation.
	owned bool

	mu   sync.Mutex
	done bool
}

func (b *tracedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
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
	b.trace.settleBody(b.resp, b.jobKey, b.owned, readErr, unknown)
}

// settleBody records the outcome of the command that ended in resp and, when
// owned, frees jobKey's reservation, under one lock acquisition.
func (t *CommandTrace) settleBody(resp *http.Response, jobKey string, owned bool, readErr error, unknown bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.commands {
		if c := &t.commands[i]; c.resp == resp {
			if readErr != nil {
				c.mapped = readErr
				c.Failed = true
			}
			if unknown {
				c.Result.Unknown = true
			}
		}
	}
	if owned && t.inFlight[jobKey] > 0 {
		t.inFlight[jobKey]--
	}
}

// errReader yields err on every read, after the buffered bytes of a failed peek.
type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }
