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
	policy := policyFrom(ctx)
	fenced := hasLeaseToken(req)
	kind := jobCommandKind(req)
	retryUnknown := fenced || kind == "completion"
	stopAt, withinLease := policy.leaseDeadline()
	result := policy.Result
	// A nested layer claims the forwarding slot of the outer layer's current
	// attempt exactly once; a reused context (concurrent or later) cannot.
	owned := ownedFrom(ctx, req)
	if result == nil {
		// A nested layer shares the owning layer's result, so an unknown
		// outcome seen only by the inner layer still reaches the trace.
		if owned != nil {
			result = owned.result
		} else {
			result = &JobCommandResult{}
		}
	}
	// At most one terminal command per activation: refuse, before anything is
	// sent, a command on a job that already has one in flight, one that may
	// have been applied, or one the worker has taken over.
	// A nested job-command layer (an SDK HTTP client reused inside another
	// client) sees a request an outer layer already reserved: the outer layer
	// owns reservation and recording, so the inner one only sends.
	// Ownership is live only while the owning layer's RoundTrip runs: a
	// request or response context reused for a later command (after success
	// or after the job is sealed) carries a stale marker and is reserved and
	// recorded afresh, so the trace refuses it.
	if trace := traceFrom(ctx); trace != nil && owned == nil {
		if berr := trace.begin(jobKeyOf(req)); berr != nil {
			// A RoundTripper must close the request body even on error.
			if req.Body != nil {
				_ = req.Body.Close()
			}
			return nil, berr
		}
		orig := req
		owner := &ownedCommand{result: result, jobKey: jobKeyOf(req), method: req.Method, path: req.URL.Path}
		owner.active.Store(true)
		owned = owner
		defer func() {
			owner.active.Store(false)
			owner.disarm()
			traceJobCommand(orig, result, resp, err)
		}()
		req = req.WithContext(context.WithValue(ctx, traceOwnedKey{}, owner))
		ctx = req.Context()
	}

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

	// An empty body is forwarded as an SDK-owned wrapper too, so a nested
	// handoff is bound to this exact attempt even without a payload.
	// A nested layer sees an outer layer's empty body wrapped in *fwdBody.
	emptyBody := isEmptyPayload(req.Body)
	var lastResp *http.Response
	var lastErr error
	for attempt := 0; attempt < max; attempt++ {
		if attempt > 0 {
			if emptyBody {
				req.Body = http.NoBody
			} else if req.Body != nil {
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
		if owned != nil {
			// Arm a single-use slot bound to this attempt's forwarded body,
			// wrapped so the slot closes once the body starts being sent.
			// An empty body becomes a wrapped http.NoBody: net/http probes a
			// zero-length body with one Read, which closes the slot.
			body := req.Body
			if body == nil {
				body = http.NoBody
			}
			fb := &fwdBody{rc: body, o: owned}
			req.Body = fb
			owned.forward(fb)
		}
		resp, err := t.base().RoundTrip(req)
		if owned != nil {
			owned.disarm()
		}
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
			retryable = !isTerminalGatewayTimeout(resp) && canRetryUnknown(t.peekBackoff(attempt))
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

// traceOwnedKey marks a request whose job command an outer layer has
// already reserved in its trace. Its value is an *ownedCommand.
type traceOwnedKey struct{}

// ownedCommand is the reservation an outer job-command layer holds for one
// in-flight request. It is bound to the owning layer's forwarding path: for
// each attempt the owner arms a single-use forwarding slot, and a nested layer
// may skip reservation only by claiming that slot, for the same job command
// (method and path) and the body being forwarded (middleware clones keep it).
// A claim consumes the slot, so a clone of the request, or a new request
// built with a context reused from it or its response, cannot ride on the
// owner's reservation (concurrently or after the owner returns): it is
// reserved and recorded afresh, and the trace refuses it. Forwarded bodies are
// wrapped in an SDK-owned *fwdBody, so matching never compares caller types;
// empty bodies (nil or http.NoBody) match as empty.
type ownedCommand struct {
	result *JobCommandResult
	jobKey string
	method string
	path   string
	active atomic.Bool
	mu     sync.Mutex
	armed  bool
	fwd    *fwdBody
}

// forward arms a fresh single-use forwarding slot for body.
func (o *ownedCommand) forward(body *fwdBody) {
	o.mu.Lock()
	o.armed, o.fwd = true, body
	o.mu.Unlock()
}

// disarm withdraws any unclaimed forwarding slot.
func (o *ownedCommand) disarm() {
	o.mu.Lock()
	o.armed, o.fwd = false, nil
	o.mu.Unlock()
}

// claim consumes the armed slot when body is the one being forwarded.
func (o *ownedCommand) claim(body io.ReadCloser) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.armed || o.fwd == nil || !sameBody(o.fwd, body) {
		return false
	}
	o.armed, o.fwd = false, nil
	return true
}

func isEmptyBody(b io.ReadCloser) bool { return b == nil || b == http.NoBody }

// isEmptyPayload reports whether b carries no payload, looking through the
// SDK's own *fwdBody wrappers (an outer layer's forwarded empty body).
func isEmptyPayload(b io.ReadCloser) bool {
	for {
		fb, ok := b.(*fwdBody)
		if !ok {
			return isEmptyBody(b)
		}
		b = fb.rc
	}
}

// sameBody reports whether b is the armed body fwd. fwd is always an
// SDK-owned *fwdBody, so the comparison never panics, whatever b's type, and
// an empty body (nil or http.NoBody) never matches.
func sameBody(fwd, b io.ReadCloser) bool {
	if fwd == nil || isEmptyBody(b) {
		return false
	}
	return fwd == b
}

// fwdBody is the SDK-owned wrapper of a body the owning path forwards. The
// first Read or Close (the request being sent) withdraws the forwarding slot,
// so a clone sharing the body cannot claim it once the body is on its way.
type fwdBody struct {
	rc io.ReadCloser
	o  *ownedCommand
}

func (f *fwdBody) Read(p []byte) (int, error) {
	f.o.disarmFor(f)
	return f.rc.Read(p)
}

func (f *fwdBody) Close() error {
	f.o.disarmFor(f)
	return f.rc.Close()
}

// disarmFor withdraws the slot if it is still armed for body.
func (o *ownedCommand) disarmFor(body io.ReadCloser) {
	o.mu.Lock()
	if o.armed && o.fwd == body {
		o.armed, o.fwd = false, nil
	}
	o.mu.Unlock()
}

// ownedFrom claims the live reservation an outer layer holds for req's job,
// or returns nil when there is none, it has completed, or its current
// forwarding slot is not req's (already claimed, or another request).
func ownedFrom(ctx context.Context, req *http.Request) *ownedCommand {
	o, _ := ctx.Value(traceOwnedKey{}).(*ownedCommand)
	if o == nil || !o.active.Load() || o.jobKey != jobKeyOf(req) ||
		o.method != req.Method || o.path != req.URL.Path {
		return nil
	}
	if !o.claim(req.Body) {
		return nil
	}
	return o
}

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

func (t *CommandTrace) record(c TracedCommand) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.commands = append(t.commands, c)
	if t.inFlight[c.JobKey] > 0 {
		t.inFlight[c.JobKey]--
	}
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
	p := strings.TrimSuffix(req.URL.Path, "/")
	t.record(TracedCommand{
		JobKey: path.Base(path.Dir(p)),
		Kind:   path.Base(p),
		Result: *result,
		Failed: err != nil || resp == nil || resp.StatusCode >= 300,
		err:    err,
		resp:   resp,
	})
}
