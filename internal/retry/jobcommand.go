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

// maxBodySniff bounds how much of a job-command body is read to find its token.
const maxBodySniff = 8 << 20

// leaseToken returns the request body's non-empty jobLeaseToken, or "". The
// body is read from a fresh GetBody copy, so the request itself is left
// untouched; a body that cannot be re-read counts as unfenced.
func leaseToken(req *http.Request) string {
	if req.GetBody == nil {
		return ""
	}
	body, err := req.GetBody()
	if err != nil || body == nil {
		return ""
	}
	defer func() { _ = body.Close() }()
	data, err := io.ReadAll(io.LimitReader(body, maxBodySniff))
	if err != nil || !bytes.Contains(data, []byte(`"jobLeaseToken"`)) {
		return ""
	}
	var b struct {
		JobLeaseToken *string `json:"jobLeaseToken"`
	}
	if json.Unmarshal(data, &b) != nil || b.JobLeaseToken == nil {
		return ""
	}
	return *b.JobLeaseToken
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
	token := leaseToken(req)
	fenced := token != ""
	kind := jobCommandKind(req)
	retryUnknown := fenced || kind == "completion"
	stopAt, withinLease := policy.leaseDeadline()
	result := policy.Result
	if result == nil {
		result = &JobCommandResult{}
	}
	// Reserve the command for its job and activation while it is in flight,
	// so the worker does not send its own terminal command alongside it.
	// The reservation is held until the response body is consumed or closed:
	// the caller reads the body after this returns, and a read failure there
	// still makes the outcome unknown (see trackedBody).
	release := reserveJobCommand(req, token)
	defer func() {
		id := traceJobCommand(req, token, result, resp, err)
		if resp == nil || resp.Body == nil || resp.Body == http.NoBody {
			release()
			return
		}
		t := FromContext(req.Context())
		var once sync.Once
		resp.Body = &trackedBody{limitedBody: LimitJobCommandBody(resp.Body, resp.StatusCode).(*limitedBody),
			done: func(rerr error) {
				once.Do(func() {
					if rerr != nil {
						t.markReadFailed(id, rerr)
					}
					release()
				})
			}}
	}()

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
			notApplied := Classify(0, err).Outcome == OutcomeNotApplied
			if !notApplied {
				result.Unknown = true
			}
			// Stop when the request itself is done; a transport-local
			// deadline (e.g. ResponseHeaderTimeout) follows the retry rule.
			if ctx.Err() != nil || errors.Is(err, context.Canceled) || last {
				return nil, err
			}
			if !notApplied && !canRetryUnknown(t.peekBackoff(attempt)) {
				return nil, err
			}
			continue
		}

		if attempt > 0 && (resp.StatusCode == http.StatusNotFound || (fenced && resp.StatusCode == http.StatusConflict)) {
			// Settlement is only proven by a complete response: a body that
			// fails to read, or exceeds the limit, leaves the outcome unknown.
			// Hand the response on with the read error replayed, so the shared
			// classifier reports it instead of a synthetic success.
			data, rerr := ReadBody(resp.Body, resp.StatusCode, MaxJobCommandBody)
			_ = resp.Body.Close()
			if rerr != nil {
				result.Unknown = true
				resp.Body = io.NopCloser(io.MultiReader(bytes.NewReader(data), errReader{rerr}))
				return resp, nil
			}
			result.Settled = resp.StatusCode
			if t.OnSettled != nil {
				t.OnSettled(req, resp.StatusCode, attempt+1)
			}
			return settledResponse(req), nil
		}

		// Classify is the single outcome rule (see outcome.go): any 5xx but
		// 503 may have been applied. Only 502/504 are retried below; a 500 is
		// terminal but still possibly applied.
		if Classify(resp.StatusCode, nil).Outcome == OutcomeUnknown {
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
		// A body that cannot be read in full (or exceeds the limit) is kept
		// with its read error: whoever reads the retained body gets it, so a
		// truncated response is not mistaken for a complete one.
		data, rerr := ReadBody(resp.Body, resp.StatusCode, MaxJobCommandBody)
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
	// LeaseToken is the activation's lease token the command carried, if any.
	LeaseToken string
	// Kind is the command's path segment ("completion", "failure" or "error").
	Kind string
	// Result is what happened across the command's attempts.
	Result JobCommandResult
	// Failed is set when the command ended in an error or a non-2xx response.
	Failed bool
	// Logged is set when the command's failure was logged (see MarkLogged and
	// ClaimUnloggedUnknown), so nobody logs it again.
	Logged bool

	// id identifies the command within its trace.
	id uint64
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

// ID identifies the command within its trace (0 when it was not recorded).
func (c TracedCommand) ID() uint64 { return c.id }

// produced reports whether err is, or wraps, the error this command produced.
func (c *TracedCommand) produced(err error) bool {
	return (c.err != nil && errors.Is(err, c.err)) || (c.mapped != nil && errors.Is(err, c.mapped))
}

// of reports whether the command targeted jobKey under the activation holding
// token. A command or activation without a token matches any activation of the
// key; two different tokens are different activations.
func (c *TracedCommand) of(jobKey, token string) bool {
	return c.JobKey == jobKey && (c.LeaseToken == "" || token == "" || c.LeaseToken == token)
}

// possiblyApplied reports whether the command may have been applied.
func (c *TracedCommand) possiblyApplied() bool {
	return !c.Failed || c.Result.Unknown || c.Result.Settled != 0 || (c.resp != nil && c.resp.StatusCode < 300)
}

// reservation scopes an in-flight command to one job key and activation.
type reservation struct{ jobKey, token string }

// CommandTrace records every job command sent with a context, so a worker can
// recognise an error a handler got from a command on its own job even when the
// command was sent through a call that does not mark its errors. It also holds
// the in-flight reservations of those commands, scoped per job key and
// activation (lease token), so a command on one job never holds back another
// job's acknowledgement.
type CommandTrace struct {
	mu       sync.Mutex
	commands []TracedCommand
	nextID   uint64
	inflight map[reservation]int
	// late, once set (see OnLateUnknown), is told of every command that
	// becomes an unlogged unknown outcome afterwards.
	late func(TracedCommand)
}

// OnLateUnknown makes t call f, exactly once per command, for every failed
// command with an unknown outcome that nobody logged yet and that becomes so
// after this call (a response body that fails to read after the handler
// returned, or a command from a goroutine the handler left running). The
// command is marked logged before f is called. Set it before claiming the
// existing unlogged commands (ClaimUnloggedUnknown), so no command falls
// between the claim and the hook.
func (t *CommandTrace) OnLateUnknown(f func(TracedCommand)) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.late = f
	t.mu.Unlock()
}

// claimLateLocked marks c logged and returns the late hook when c is an
// unlogged unknown outcome the hook must report. t.mu must be held.
func (t *CommandTrace) claimLateLocked(c *TracedCommand) func(TracedCommand) {
	if t.late == nil || !c.Failed || !c.Result.Unknown || c.Result.Settled != 0 || c.Logged {
		return nil
	}
	c.Logged = true
	return t.late
}

type traceKey struct{}

// WithCommandTrace attaches t to ctx; job commands sent with ctx are recorded in it.
func WithCommandTrace(ctx context.Context, t *CommandTrace) context.Context {
	return context.WithValue(ctx, traceKey{}, t)
}

// Reserve marks a command for jobKey under the activation holding token as in
// flight until the returned release is called. Release is idempotent.
func (t *CommandTrace) Reserve(jobKey, token string) (release func()) {
	if t == nil {
		return func() {}
	}
	r := reservation{jobKey, token}
	t.mu.Lock()
	if t.inflight == nil {
		t.inflight = map[reservation]int{}
	}
	t.inflight[r]++
	t.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			t.mu.Lock()
			if t.inflight[r]--; t.inflight[r] <= 0 {
				delete(t.inflight, r)
			}
			t.mu.Unlock()
		})
	}
}

// InFlight reports whether a command for jobKey under the activation holding
// token is still in flight. Reservations of other job keys, or of other
// activations of the same key, do not count.
func (t *CommandTrace) InFlight(jobKey, token string) bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for r, n := range t.inflight {
		if n > 0 && r.jobKey == jobKey && (r.token == "" || token == "" || r.token == token) {
			return true
		}
	}
	return false
}

// AckBlocker reports, from one snapshot taken under the trace's lock, whether
// the worker must not send its own terminal command for jobKey under the
// activation holding token: the most recent possibly-applied command (ok set),
// or a command still in flight (inFlight set). Checking both at once closes
// the window in which a command completes between two separate lookups.
func (t *CommandTrace) AckBlocker(jobKey, token string) (tc TracedCommand, ok, inFlight bool) {
	if t == nil {
		return TracedCommand{}, false, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.commands) - 1; i >= 0; i-- {
		if c := &t.commands[i]; c.of(jobKey, token) && c.possiblyApplied() {
			return *c, true, false
		}
	}
	for r, n := range t.inflight {
		if n > 0 && r.jobKey == jobKey && (r.token == "" || token == "" || r.token == token) {
			return TracedCommand{}, false, true
		}
	}
	return TracedCommand{}, false, false
}

// markReadFailed records that the response body of command id failed to read
// in full: the command failed and its outcome is unknown.
func (t *CommandTrace) markReadFailed(id uint64, err error) {
	if t == nil || id == 0 {
		return
	}
	var notify func(TracedCommand)
	var late TracedCommand
	t.mu.Lock()
	for i := range t.commands {
		if c := &t.commands[i]; c.id == id {
			c.Failed = true
			c.Result.Unknown = true
			if c.err == nil {
				c.err = err
			}
			if f := t.claimLateLocked(c); f != nil {
				notify, late = f, *c
			}
		}
	}
	t.mu.Unlock()
	if notify != nil {
		notify(late)
	}
}

// FailedWith returns the most recent failed command for jobKey whose error err
// is or wraps. A handler error unrelated to the command (the handler caught the
// command's error and returned another one) matches nothing.
func (t *CommandTrace) FailedWith(jobKey string, err error) (TracedCommand, bool) {
	return t.FailedWithFor(jobKey, "", err)
}

// FailedWithFor is FailedWith scoped to the activation holding token.
func (t *CommandTrace) FailedWithFor(jobKey, token string, err error) (TracedCommand, bool) {
	if t == nil || err == nil {
		return TracedCommand{}, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.commands) - 1; i >= 0; i-- {
		if c := &t.commands[i]; c.of(jobKey, token) && c.Failed && c.produced(err) {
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
	return t.PossiblyAppliedFor(jobKey, "")
}

// PossiblyAppliedFor is PossiblyApplied scoped to the activation holding token.
func (t *CommandTrace) PossiblyAppliedFor(jobKey, token string) (TracedCommand, bool) {
	if t == nil {
		return TracedCommand{}, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.commands) - 1; i >= 0; i-- {
		if c := &t.commands[i]; c.of(jobKey, token) && c.possiblyApplied() {
			return *c, true
		}
	}
	return TracedCommand{}, false
}

// ClaimUnloggedUnknown marks every failed command for jobKey under the
// activation holding token whose outcome is unknown and that nobody logged yet
// as logged, and returns them. Each such command is returned by exactly one
// claim (or was marked by MarkLoggedID), so it gets exactly one warning.
func (t *CommandTrace) ClaimUnloggedUnknown(jobKey, token string) []TracedCommand {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []TracedCommand
	for i := range t.commands {
		c := &t.commands[i]
		if c.of(jobKey, token) && c.Failed && c.Result.Unknown && c.Result.Settled == 0 && !c.Logged {
			c.Logged = true
			out = append(out, *c)
		}
	}
	return out
}

// ClaimAllUnloggedUnknown is ClaimUnloggedUnknown for every job and
// activation in the trace: a handler may send commands for other jobs (which
// have no ledger of their own), and their discarded unknown outcomes must be
// warned about too, each exactly once.
func (t *CommandTrace) ClaimAllUnloggedUnknown() []TracedCommand {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []TracedCommand
	for i := range t.commands {
		c := &t.commands[i]
		if c.Failed && c.Result.Unknown && c.Result.Settled == 0 && !c.Logged {
			c.Logged = true
			out = append(out, *c)
		}
	}
	return out
}

// MarkLoggedID records that the command with id (see WithRecordProbe) had its
// outcome logged by the caller. It reports whether the caller is the first to
// claim it; only the first may log it.
func (t *CommandTrace) MarkLoggedID(id uint64) bool {
	if t == nil || id == 0 {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.commands {
		if c := &t.commands[i]; c.id == id {
			first := !c.Logged
			c.Logged = true
			return first
		}
	}
	return true
}

// MarkLogged records that the most recent failed command for jobKey sent with
// ctx had its failure logged by the caller. Prefer MarkLoggedID, which cannot
// pick a concurrent command's record.
func MarkLogged(ctx context.Context, jobKey string) {
	t, _ := ctx.Value(traceKey{}).(*CommandTrace)
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.commands) - 1; i >= 0; i-- {
		if c := &t.commands[i]; c.JobKey == jobKey && c.Failed {
			c.Logged = true
			return
		}
	}
}

// AttachResponseError records mapped as the error built from resp, so a traced
// command that ended in resp is recognised by that error. An error that
// Classify reads as unknown (a body that failed to read or hit the size limit)
// marks the command's outcome unknown.
func AttachResponseError(resp *http.Response, mapped error) {
	if resp == nil || resp.Request == nil || mapped == nil {
		return
	}
	t, _ := resp.Request.Context().Value(traceKey{}).(*CommandTrace)
	if t == nil {
		return
	}
	t.attachRespError(resp, mapped, Classify(resp.StatusCode, mapped).Outcome == OutcomeUnknown)
}

// attachRespError records err on the commands that ended in resp, marking
// them failed (and unknown when unknown is set). A command that becomes an
// unclaimed unknown failure is claimed for the late hook under the lock, and
// the hook runs after the lock is released.
func (t *CommandTrace) attachRespError(resp *http.Response, err error, unknown bool) {
	var notify []func(TracedCommand)
	var late []TracedCommand
	t.mu.Lock()
	for i := range t.commands {
		if c := &t.commands[i]; c.resp == resp {
			c.mapped = err
			c.Failed = true
			if unknown {
				c.Result.Unknown = true
			}
			if f := t.claimLateLocked(c); f != nil {
				notify, late = append(notify, f), append(late, *c)
			}
		}
	}
	t.mu.Unlock()
	for i, f := range notify {
		f(late[i])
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
// may have been applied. The helper logs its own failure, so the record is
// marked logged.
func (t *CommandTrace) RecordHelper(jobKey, kind string, result JobCommandResult, unknown bool, err error) {
	t.RecordHelperFor(jobKey, "", kind, result, unknown, err)
}

// RecordHelperFor is RecordHelper for the activation holding token.
func (t *CommandTrace) RecordHelperFor(jobKey, token, kind string, result JobCommandResult, unknown bool, err error) {
	if t == nil {
		return
	}
	result.Unknown = result.Unknown || unknown
	t.record(TracedCommand{JobKey: jobKey, LeaseToken: token, Kind: kind, Result: result,
		Failed: err != nil, Logged: err != nil, err: err})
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
	t.attachRespError(resp, err, true)
}

func (t *CommandTrace) record(c TracedCommand) uint64 {
	t.mu.Lock()
	t.nextID++
	c.id = t.nextID
	notify := t.claimLateLocked(&c)
	t.commands = append(t.commands, c)
	t.mu.Unlock()
	if notify != nil {
		notify(c)
	}
	return c.id
}

type recordProbeKey struct{}

// RecordProbe tells one helper invocation whether, and as which command, the
// transport chain recorded its job command, independently of concurrent ones.
type RecordProbe struct{ id atomic.Uint64 }

// Recorded reports whether the command was recorded.
func (p *RecordProbe) Recorded() bool { return p.id.Load() != 0 }

// ID returns the recorded command's id (0 when not recorded).
func (p *RecordProbe) ID() uint64 { return p.id.Load() }

// WithRecordProbe returns a context whose job command, when the transport
// chain traces it, is reported by the returned probe.
func WithRecordProbe(ctx context.Context) (context.Context, *RecordProbe) {
	p := new(RecordProbe)
	return context.WithValue(ctx, recordProbeKey{}, p), p
}

// jobKeyOf returns the job key in a job command's path.
func jobKeyOf(req *http.Request) string {
	return path.Base(path.Dir(strings.TrimSuffix(req.URL.Path, "/")))
}

// reserveJobCommand reserves the command sent with req in the context's trace.
func reserveJobCommand(req *http.Request, token string) func() {
	t, _ := req.Context().Value(traceKey{}).(*CommandTrace)
	return t.Reserve(jobKeyOf(req), token)
}

// traceJobCommand records the command sent with req in the context's trace.
func traceJobCommand(req *http.Request, token string, result *JobCommandResult, resp *http.Response, err error) uint64 {
	t, _ := req.Context().Value(traceKey{}).(*CommandTrace)
	if t == nil {
		return 0
	}
	inv, _ := req.Context().Value(invocationKey{}).(uint64)
	id := t.record(TracedCommand{
		JobKey:     jobKeyOf(req),
		LeaseToken: token,
		Kind:       jobCommandKind(req),
		Result:     *result,
		Failed:     err != nil || resp == nil || resp.StatusCode >= 300,
		err:        err,
		resp:       resp,
		invocation: inv,
	})
	if p, _ := req.Context().Value(recordProbeKey{}).(*RecordProbe); p != nil {
		p.id.CompareAndSwap(0, id)
	}
	return id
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
	if t.IsJobCommand == nil || !t.IsJobCommand(req) {
		return base.RoundTrip(req)
	}
	tr, _ := req.Context().Value(traceKey{}).(*CommandTrace)
	if tr == nil {
		// Untraced job command: still bound the body, so an oversized
		// response is never read in full and accepted (a nested retry
		// layer's own limit is the same, so double-wrapping is harmless).
		resp, err := base.RoundTrip(req)
		if resp != nil && resp.Body != nil && resp.Body != http.NoBody {
			resp.Body = LimitJobCommandBody(resp.Body, resp.StatusCode)
		}
		return resp, err
	}
	inv := invocations.Add(1)
	req = req.WithContext(context.WithValue(req.Context(), invocationKey{}, inv))
	token := leaseToken(req)
	// Reserve before sending, so the worker sees this command as in flight
	// even when no inner retry layer reserves it (WithHTTPClient).
	release := reserveJobCommand(req, token)
	resp, err := base.RoundTrip(req)
	hasBody := resp != nil && resp.Body != nil && resp.Body != http.NoBody
	if tr.hasInvocation(inv) {
		// The inner retry layer recorded it and holds its own reservation
		// until the body is consumed.
		release()
	} else {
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
		id := traceJobCommand(req, token, result, resp, err)
		if !hasBody {
			release()
		} else {
			// Bound the body and hold the reservation until it is
			// consumed, fails to read (outcome unknown) or is closed.
			var once sync.Once
			resp.Body = &trackedBody{limitedBody: LimitJobCommandBody(resp.Body, resp.StatusCode).(*limitedBody),
				done: func(rerr error) {
					once.Do(func() {
						if rerr != nil {
							tr.markReadFailed(id, rerr)
						}
						release()
					})
				}}
		}
	}
	if hasBody {
		resp.Body = &tracedBody{ReadCloser: resp.Body, trace: tr, resp: resp}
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

// tracedBody marks the traced command that ended in resp unknown when reading
// its body fails.
type tracedBody struct {
	io.ReadCloser
	trace *CommandTrace
	resp  *http.Response
	once  sync.Once
}

func (b *tracedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	// Only a bare io.EOF is a clean end of body (the io.Reader contract); a
	// wrapped EOF or io.ErrUnexpectedEOF means the body was cut short.
	if err != nil && err != io.EOF { //nolint:errorlint // bare io.EOF is the clean-end sentinel
		b.once.Do(func() { b.trace.attachReadError(b.resp, err) })
	}
	return n, err
}

func (t *CommandTrace) attachReadError(resp *http.Response, err error) {
	t.attachRespError(resp, err, true)
}
