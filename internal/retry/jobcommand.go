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
			// Bound the settlement read: an oversized or unreadable body leaves
			// the outcome unknown rather than reporting success.
			n, rerr := io.Copy(io.Discard, io.LimitReader(resp.Body, MaxJobCommandBody+1))
			_ = resp.Body.Close()
			if rerr == nil && n > MaxJobCommandBody {
				rerr = ErrResponseBodyTooLarge
			}
			if rerr != nil {
				// Keep the response so callers still see the HTTP status, with
				// the read error replayed through its body.
				result.Unknown = true
				resp.Body = io.NopCloser(errReader{rerr})
				return resp, nil
			}
			result.Settled = resp.StatusCode
			if t.OnSettled != nil {
				t.OnSettled(req, resp.StatusCode, attempt+1)
			}
			return settledResponse(req), nil
		}

		// Any 5xx other than a not-applied status (503) may have been applied
		// (matches the worker's command-error classifier). Only 502/504 are
		// retried below; a 500 is terminal but still possibly applied.
		if resp.StatusCode >= 500 && !IsNotAppliedStatus(resp.StatusCode) {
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
		// A read error is kept: whoever reads the retained body gets it, so a
		// truncated response is not mistaken for a complete one.
		// The response-size limit is enforced here, per attempt, so an
		// oversized retryable response (a 503 included) is an unknown outcome
		// rather than being retried as not applied or silently cut short.
		data, rerr := io.ReadAll(io.LimitReader(resp.Body, MaxJobCommandBody+1))
		_ = resp.Body.Close()
		if rerr == nil && int64(len(data)) > MaxJobCommandBody {
			data, rerr = data[:MaxJobCommandBody], ErrResponseBodyTooLarge
		}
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
	// (see ClaimLogged), so the worker does not log it again.
	Logged bool

	// err is the transport error the command ended in, if any.
	err error
	// resp is the response the command ended in, if any.
	resp *http.Response
	// mapped is the error the SDK built from resp (see AttachResponseError).
	mapped error
	// id identifies the record within its CommandTrace (see ClaimLoggedCommand).
	id uint64
	// invocation identifies the TraceTransport call that sent the command (0
	// when none did), so the outer layer recognises a command an inner retry
	// layer already recorded without comparing error values.
	invocation uint64
}

// produced reports whether err is, or wraps, the error this command produced.
func (c *TracedCommand) produced(err error) bool {
	return (c.err != nil && errors.Is(err, c.err)) || (c.mapped != nil && errors.Is(err, c.mapped))
}

// CommandTrace records every job command sent with a context, so a worker can
// recognise an error a handler got from a command on its own job even when the
// command was sent through a call that does not mark its errors.
type CommandTrace struct {
	mu       sync.Mutex
	commands []TracedCommand
	nextID   uint64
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

// ClaimLogged claims the failure log of the most recent failed command for
// jobKey that produced err: it reports true (and marks that command logged)
// for the first caller only, so a command's failure is logged exactly once
// whichever path sees it. The claim is keyed on the command that produced err,
// never on the latest failure, so one command's log cannot suppress another's.
// With no recorded command that produced err it reports true: nothing else
// can log it.
func (t *CommandTrace) ClaimLogged(jobKey string, err error) bool {
	if t == nil || err == nil {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := len(t.commands) - 1; i >= 0; i-- {
		if c := &t.commands[i]; c.JobKey == jobKey && c.Failed && c.produced(err) {
			return claim(c)
		}
	}
	return true
}

// ID identifies the record within its CommandTrace (0 for none).
func (c TracedCommand) ID() uint64 { return c.id }

// ClaimLoggedCommand claims the failure log of the specific command record id
// (see TracedCommand.ID and WithRecordProbe); see ClaimLogged.
func (t *CommandTrace) ClaimLoggedCommand(id uint64) bool {
	if t == nil || id == 0 {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.commands {
		if c := &t.commands[i]; c.id == id {
			return claim(c)
		}
	}
	return true
}

// ClaimUnloggedUnknown atomically claims the failure log of every failed
// command for jobKey whose outcome is unknown (and not settled) and that no
// caller has logged yet, returning them oldest first. Each is returned once.
func (t *CommandTrace) ClaimUnloggedUnknown(jobKey string) []TracedCommand {
	return t.ClaimUnloggedUnknownExcept(jobKey, 0)
}

// ClaimUnloggedUnknownExcept is ClaimUnloggedUnknown skipping record except
// (whose failure another path logs).
func (t *CommandTrace) ClaimUnloggedUnknownExcept(jobKey string, except uint64) []TracedCommand {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []TracedCommand
	for i := range t.commands {
		c := &t.commands[i]
		if c.JobKey == jobKey && c.id != except && c.Failed && c.Result.Unknown && c.Result.Settled == 0 && claim(c) {
			out = append(out, *c)
		}
	}
	return out
}

func claim(c *TracedCommand) bool {
	if c.Logged {
		return false
	}
	c.Logged = true
	return true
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
func (t *CommandTrace) RecordHelper(jobKey, kind string, result JobCommandResult, unknown bool, err error) uint64 {
	if t == nil {
		return 0
	}
	result.Unknown = result.Unknown || unknown
	return t.record(TracedCommand{JobKey: jobKey, Kind: kind, Result: result, Failed: err != nil, err: err})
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

// mergeRedirectHop marks the record that ended in prev (a response the client
// followed as a redirect) as logged, since its outcome is reported with the
// redirected hop's record, and folds its unknown outcome into result.
func (t *CommandTrace) mergeRedirectHop(prev *http.Response, result *JobCommandResult) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.commands {
		if c := &t.commands[i]; c.resp == prev {
			c.Logged = true
			result.Unknown = result.Unknown || c.Result.Unknown
		}
	}
}

func (t *CommandTrace) record(c TracedCommand) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.nextID++
	c.id = t.nextID
	t.commands = append(t.commands, c)
	return c.id
}

type recordProbeKey struct{}

// WithRecordProbe returns a context whose job command, when the transport
// chain traces it, sets the returned flag. It tells one helper invocation
// whether its own command was recorded, independently of concurrent ones, and
// which record it is (the flag holds its ID, 0 when not recorded).
func WithRecordProbe(ctx context.Context) (context.Context, *atomic.Uint64) {
	f := new(atomic.Uint64)
	return context.WithValue(ctx, recordProbeKey{}, f), f
}

// traceJobCommand records the command sent with req in the context's trace.
func traceJobCommand(req *http.Request, result *JobCommandResult, resp *http.Response, err error) {
	t, _ := req.Context().Value(traceKey{}).(*CommandTrace)
	if t == nil {
		return
	}
	p := strings.TrimSuffix(req.URL.Path, "/")
	inv, _ := req.Context().Value(invocationKey{}).(uint64)
	// A redirect hop belongs to the same logical command as the hop that
	// redirected it (http.Client sets req.Response to that hop's response):
	// fold the earlier hop into this record, so one helper invocation yields
	// one record to log and an earlier hop's unknown outcome stays sticky.
	merged := *result
	if req.Response != nil {
		t.mergeRedirectHop(req.Response, &merged)
	}
	result = &merged
	id := t.record(TracedCommand{
		JobKey:     path.Base(path.Dir(p)),
		Kind:       path.Base(p),
		Result:     *result,
		Failed:     err != nil || resp == nil || resp.StatusCode >= 300,
		err:        err,
		resp:       resp,
		invocation: inv,
	})
	if f, _ := req.Context().Value(recordProbeKey{}).(*atomic.Uint64); f != nil {
		f.Store(id)
	}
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
	policy := policyFrom(req.Context())
	var inv uint64
	if tr != nil {
		inv = invocations.Add(1)
		req = req.WithContext(context.WithValue(req.Context(), invocationKey{}, inv))
	}
	// Detect retry-layer participation per invocation: a redirect (or any
	// earlier send) re-enters this layer with the result already populated, so
	// reset the attempt count and see whether an inner retry layer sets it.
	// Unknown stays sticky across invocations.
	if policy.Result != nil {
		policy.Result.Attempts = 0
	}
	resp, err := base.RoundTrip(req)
	// No inner retry layer handled it when the policy result has no attempts
	// (a client built with WithHTTPClient): classify the single attempt the
	// same way the retry layer would, without retrying, so an uncertain
	// outcome is never treated as not applied.
	result := policy.Result
	if result == nil || result.Attempts == 0 {
		single := classifySingleAttempt(resp, err)
		if result != nil {
			single.Unknown = single.Unknown || result.Unknown
			*result = single
		}
		result = &single
	}
	if tr != nil && !tr.hasInvocation(inv) {
		traceJobCommand(req, result, resp, err)
	}
	if resp != nil && resp.Body != nil && resp.Body != http.NoBody {
		// The size limit applies to every job-command response, whichever
		// transport sent it; exceeding it is a read failure (unknown outcome).
		resp.Body = &limitedBody{ReadCloser: resp.Body, remaining: MaxJobCommandBody, result: policy.Result}
		if tr != nil {
			resp.Body = &tracedBody{ReadCloser: resp.Body, trace: tr, resp: resp}
		}
	}
	return resp, err
}

// classifySingleAttempt classifies one job-command attempt the way the retry
// layer does: a transport error after send or a 5xx other than a not-applied
// status leaves the outcome unknown.
func classifySingleAttempt(resp *http.Response, err error) JobCommandResult {
	r := JobCommandResult{Attempts: 1}
	if err != nil && !IsPreSendError(err) {
		r.Unknown = true
	}
	if resp != nil && resp.StatusCode >= 500 && !IsNotAppliedStatus(resp.StatusCode) {
		r.Unknown = true
	}
	return r
}

// MaxJobCommandBody bounds how much of a job-command response body is read.
// A command response is a 204 or a small problem document; a larger body is
// reported as ErrResponseBodyTooLarge, never silently cut short.
const MaxJobCommandBody = 1 << 20

// ErrResponseBodyTooLarge is returned when reading a job-command response body
// beyond MaxJobCommandBody. The command's outcome is then unknown.
var ErrResponseBodyTooLarge = errors.New("camunda: job command response body exceeds the size limit")

// limitedBody fails a read past its limit with ErrResponseBodyTooLarge and
// marks the command's result unknown on any read failure.
type limitedBody struct {
	io.ReadCloser
	remaining int64
	result    *JobCommandResult
}

func (b *limitedBody) Read(p []byte) (int, error) {
	if b.remaining <= 0 {
		// Probe for more data: a body of exactly the limit ends cleanly.
		var one [1]byte
		n, err := b.ReadCloser.Read(one[:])
		if n > 0 {
			return 0, b.fail(ErrResponseBodyTooLarge)
		}
		if err != nil && err != io.EOF { //nolint:errorlint // bare io.EOF is the clean-end sentinel
			return 0, b.fail(err)
		}
		return 0, err
	}
	if int64(len(p)) > b.remaining {
		p = p[:b.remaining]
	}
	n, err := b.ReadCloser.Read(p)
	b.remaining -= int64(n)
	if err != nil && err != io.EOF { //nolint:errorlint // bare io.EOF is the clean-end sentinel
		return n, b.fail(err)
	}
	return n, err
}

func (b *limitedBody) fail(err error) error {
	if b.result != nil {
		b.result.Unknown = true
	}
	return err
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
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.commands {
		if c := &t.commands[i]; c.resp == resp {
			c.mapped = err
			c.Failed = true
			c.Result.Unknown = true
		}
	}
}
