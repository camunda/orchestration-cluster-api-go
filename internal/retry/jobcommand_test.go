package retry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func jobCommandReq(t *testing.T, url string) *http.Request {
	t.Helper()
	r, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url+"/v2/jobs/1/failure", bytes.NewReader([]byte(`{}`)))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// guardedTransport is the SDK chain for job commands: the outermost
// TraceTransport (reservation and trace) over a strict retry layer.
func guardedTransport(base http.RoundTripper) http.RoundTripper {
	return &TraceTransport{Base: strictTransport(base), IsJobCommand: func(*http.Request) bool { return true }}
}

func strictTransport(base http.RoundTripper) *Transport {
	t := newTransport(base)
	t.NonIdempotent = func(*http.Request) bool { return true }
	return t
}

// A non-idempotent command is retried only on statuses that mean "not applied".
func TestNonIdempotentRetriesOnlyNotAppliedStatuses(t *testing.T) {
	for _, tc := range []struct {
		status int
		calls  int
	}{
		{http.StatusTooManyRequests, 4},
		{http.StatusServiceUnavailable, 4},
		{http.StatusGatewayTimeout, 1},
		{http.StatusBadGateway, 1},
		{http.StatusInternalServerError, 1},
		{http.StatusNotFound, 1},
	} {
		stub := &stubRT{statuses: []int{tc.status}}
		resp, err := strictTransport(stub).RoundTrip(jobCommandReq(t, "http://example"))
		if err != nil {
			t.Fatalf("%d: %v", tc.status, err)
		}
		_ = resp.Body.Close()
		if stub.calls != tc.calls {
			t.Errorf("status %d: calls = %d, want %d", tc.status, stub.calls, tc.calls)
		}
	}
}

// Against a real server returning 504, exactly one request is made.
func TestNonIdempotentGatewayTimeoutIsSingleAttempt(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		w.WriteHeader(http.StatusGatewayTimeout)
	}))
	defer srv.Close()
	tr := strictTransport(http.DefaultTransport)
	resp, err := tr.RoundTrip(jobCommandReq(t, srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if n.Load() != 1 {
		t.Fatalf("requests = %d, want 1", n.Load())
	}
}

// A connection that fails before the request is sent is retried.
func TestNonIdempotentRetriesPreSendConnectionFailure(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close() // nothing listens: connect refused
	var dials atomic.Int32
	base := &http.Transport{DialContext: func(ctx context.Context, network, a string) (net.Conn, error) {
		dials.Add(1)
		return (&net.Dialer{}).DialContext(ctx, network, a)
	}}
	_, err = strictTransport(base).RoundTrip(jobCommandReq(t, "http://"+addr))
	if err == nil {
		t.Fatal("want error")
	}
	if dials.Load() != 4 {
		t.Fatalf("dials = %d, want 4", dials.Load())
	}
}

// A connection that fails after the request was sent is not retried.
func TestNonIdempotentDoesNotRetryPostSendFailure(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		hj, _ := w.(http.Hijacker)
		c, _, _ := hj.Hijack()
		_ = c.Close() // reset without a response
	}))
	defer srv.Close()
	_, err := strictTransport(&http.Transport{}).RoundTrip(jobCommandReq(t, srv.URL))
	if err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want a transport error", err)
	}
	if n.Load() != 1 {
		t.Fatalf("requests = %d, want 1", n.Load())
	}
}

type errRoundTripper struct {
	n   atomic.Int32
	err error
}

func (e *errRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	e.n.Add(1)
	return nil, e.err
}

// A custom transport that emits no connection trace and fails with an error
// that does not prove a pre-send failure is not retried.
func TestNonIdempotentDoesNotRetryUntracedTransportError(t *testing.T) {
	for _, err := range []error{
		errors.New("read: connection reset"),
		&net.OpError{Op: "read", Err: errors.New("reset")},
		io.ErrUnexpectedEOF,
	} {
		rt := &errRoundTripper{err: err}
		if _, got := strictTransport(rt).RoundTrip(jobCommandReq(t, "http://example")); got == nil {
			t.Fatal("want error")
		}
		if rt.n.Load() != 1 {
			t.Errorf("%v: attempts = %d, want 1", err, rt.n.Load())
		}
	}
}

// Pre-send failures are retried even when an earlier connection (e.g. an
// OAuth token fetch sharing the request context) succeeded.
func TestNonIdempotentRetriesPreSendErrorAfterOtherConnection(t *testing.T) {
	for _, err := range []error{
		&net.OpError{Op: "dial", Err: errors.New("refused")},
		&net.DNSError{Err: "no such host", Name: "x"},
	} {
		rt := &errRoundTripper{err: err}
		_, _ = strictTransport(rt).RoundTrip(jobCommandReq(t, "http://example"))
		if rt.n.Load() != 4 {
			t.Errorf("%v: attempts = %d, want 4", err, rt.n.Load())
		}
	}
}

func jobCmd(t *testing.T, kind, body string, ctx context.Context) *http.Request {
	t.Helper()
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://example/v2/jobs/7/"+kind, bytes.NewReader([]byte(body)))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

const leased = `{"jobLeaseToken":"tok-1"}`

// The command table of #249: which commands are retried after an unknown
// outcome (504), by command and lease token, with the unfenced switch off.
func TestJobCommandUnknownOutcomeTable(t *testing.T) {
	for _, tc := range []struct {
		kind, body string
		calls      int
	}{
		{"completion", `{}`, 2},
		{"completion", leased, 2},
		{"failure", `{"retries":1}`, 1},
		{"failure", `{"retries":1,"jobLeaseToken":""}`, 1},
		{"failure", leased, 2},
		{"error", `{"errorCode":"E"}`, 1},
		{"error", leased, 2},
	} {
		stub := &stubRT{statuses: []int{http.StatusGatewayTimeout, http.StatusNoContent}}
		resp, err := strictTransport(stub).RoundTrip(jobCmd(t, tc.kind, tc.body, context.Background()))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if stub.calls != tc.calls {
			t.Errorf("%s %s: calls = %d, want %d", tc.kind, tc.body, stub.calls, tc.calls)
		}
	}
}

// A post-send transport error on a completion is retried too.
func TestJobCommandCompletionRetriesPostSendError(t *testing.T) {
	rt := &errRoundTripper{err: errors.New("read: connection reset")}
	_, _ = strictTransport(rt).RoundTrip(jobCmd(t, "completion", `{}`, context.Background()))
	if rt.n.Load() != 4 {
		t.Fatalf("attempts = %d, want 4", rt.n.Load())
	}
}

// 404 on a retry of any command, and 409 on a retry of a fenced command, mean
// the command is done: the caller gets 204 and OnSettled is told.
func TestJobCommandRetrySettled(t *testing.T) {
	for _, tc := range []struct {
		kind, body string
		second     int
		want       int
	}{
		{"completion", `{}`, http.StatusNotFound, http.StatusNoContent},
		{"failure", leased, http.StatusNotFound, http.StatusNoContent},
		{"completion", leased, http.StatusConflict, http.StatusNoContent},
		{"error", leased, http.StatusConflict, http.StatusNoContent},
		// Unfenced: a 409 is a real conflict, not a superseded lease.
		{"completion", `{}`, http.StatusConflict, http.StatusConflict},
	} {
		stub := &stubRT{statuses: []int{http.StatusGatewayTimeout, tc.second}}
		tr := strictTransport(stub)
		var settled int
		tr.OnSettled = func(_ *http.Request, status, _ int) { settled = status }
		res := &JobCommandResult{}
		ctx := WithJobCommandPolicy(context.Background(), JobCommandPolicy{Result: res})
		resp, err := tr.RoundTrip(jobCmd(t, tc.kind, tc.body, ctx))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("%s %d: status = %d, want %d", tc.kind, tc.second, resp.StatusCode, tc.want)
		}
		if tc.want == http.StatusNoContent && (settled != tc.second || res.Settled != tc.second) {
			t.Errorf("%s %d: settled = %d/%d", tc.kind, tc.second, settled, res.Settled)
		}
	}
	// A 404 on the first attempt is the server's answer, not a settled retry.
	stub := &stubRT{statuses: []int{http.StatusNotFound}}
	resp, _ := strictTransport(stub).RoundTrip(jobCmd(t, "completion", `{}`, context.Background()))
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("first-attempt 404 became %d", resp.StatusCode)
	}
}

// within-lease retries an unfenced failJob after an unknown outcome, and stops
// once the next attempt could land after deadline - margin.
func TestJobCommandWithinLeaseStopsAtDeadlineMinusMargin(t *testing.T) {
	start := time.Unix(1000, 0)
	now := start
	stub := &stubRT{statuses: []int{http.StatusGatewayTimeout}}
	tr := strictTransport(stub)
	tr.Cfg = Config{MaxAttempts: 10, BaseDelay: time.Second, MaxDelay: time.Second}
	// Each attempt advances the clock by one second.
	base := tr.Base
	tr.Base = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		now = now.Add(time.Second)
		return base.RoundTrip(r)
	})
	res := &JobCommandResult{}
	ctx := WithJobCommandPolicy(context.Background(), JobCommandPolicy{
		UnfencedWithinLease: true,
		Deadline:            start.Add(10 * time.Second),
		Margin:              2 * time.Second,
		Now:                 func() time.Time { return now },
		Result:              res,
	})
	resp, err := tr.RoundTrip(jobCmd(t, "failure", `{"retries":1}`, ctx))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	// Stop at start+8s. Attempts land at 1s..7s: after attempt 7 (now=7s) the
	// next would need up to 1s of backoff, reaching 8s, so it is not sent.
	if stub.calls != 7 {
		t.Fatalf("calls = %d, want 7", stub.calls)
	}
	if res.Attempts != stub.calls {
		t.Fatalf("Attempts = %d, calls = %d", res.Attempts, stub.calls)
	}

	// Past deadline - margin from the start: no retry at all.
	stub2 := &stubRT{statuses: []int{http.StatusGatewayTimeout}}
	tr2 := strictTransport(stub2)
	ctx2 := WithJobCommandPolicy(context.Background(), JobCommandPolicy{
		UnfencedWithinLease: true,
		Deadline:            start.Add(time.Second),
		Margin:              2 * time.Second,
		Now:                 func() time.Time { return start },
	})
	resp, _ = tr2.RoundTrip(jobCmd(t, "error", `{"errorCode":"E"}`, ctx2))
	_ = resp.Body.Close()
	if stub2.calls != 1 {
		t.Fatalf("past deadline: calls = %d, want 1", stub2.calls)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// lateSleeper wakes from backoff late: each Sleep advances now by jump.
type lateSleeper struct {
	now  *time.Time
	jump time.Duration
}

func (s lateSleeper) Sleep(context.Context, time.Duration) error {
	*s.now = s.now.Add(s.jump)
	return nil
}

// After an unknown outcome, an unfenced within-lease retry is not sent once the
// cutoff has passed, whether the backoff woke late or an intervening
// not-applied attempt (429/503/pre-send) would otherwise be retried blindly.
// The retained response stays readable and the uncertainty is recorded.
func TestJobCommandWithinLeaseRechecksCutoffBeforeEverySend(t *testing.T) {
	for _, tc := range []struct {
		name     string
		statuses []int
		want     int
	}{
		{"late wake after unknown", []int{http.StatusGatewayTimeout, http.StatusNoContent}, 1},
		{"not-applied after unknown", []int{http.StatusGatewayTimeout, http.StatusServiceUnavailable, http.StatusNoContent}, 2},
		{"post-send error after unknown", []int{0, http.StatusNoContent}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Unix(1000, 0)
			now := start
			stub := &stubRT{statuses: tc.statuses, err: errors.New("reset"),
				bodies: []string{`{"title":"first"}`, `{"title":"second"}`}}
			tr := strictTransport(stub)
			tr.Cfg = Config{MaxAttempts: 10, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond}
			jump := 5 * time.Second
			if tc.want == 2 {
				// First retry (after the unknown) lands in time; the next one
				// (after the 503) would land past the cutoff.
				jump = 3 * time.Second
			}
			tr.Clock = lateSleeper{now: &now, jump: jump}
			res := &JobCommandResult{}
			ctx := WithJobCommandPolicy(context.Background(), JobCommandPolicy{
				UnfencedWithinLease: true,
				Deadline:            start.Add(6 * time.Second),
				Margin:              2 * time.Second,
				Now:                 func() time.Time { return now },
				Result:              res,
			})
			resp, err := tr.RoundTrip(jobCmd(t, "failure", `{"retries":1}`, ctx))
			if stub.calls != tc.want {
				t.Fatalf("calls = %d, want %d", stub.calls, tc.want)
			}
			if !res.Unknown {
				t.Fatal("Unknown = false, want true")
			}
			if resp != nil {
				b, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusNoContent || len(b) == 0 {
					t.Fatalf("status %d body %q, want retained error response", resp.StatusCode, b)
				}
			} else if err == nil {
				t.Fatal("nil response and nil error")
			}
		})
	}
}

// A transport-local deadline (e.g. ResponseHeaderTimeout) while the request
// context is still live follows the job-command rule; a done context stops.
func TestJobCommandTransportDeadlineRetried(t *testing.T) {
	rt := &errRoundTripper{err: fmt.Errorf("timeout awaiting response headers: %w", context.DeadlineExceeded)}
	_, _ = strictTransport(rt).RoundTrip(jobCmd(t, "completion", `{}`, context.Background()))
	if rt.n.Load() != 4 {
		t.Fatalf("attempts = %d, want 4", rt.n.Load())
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rt = &errRoundTripper{err: context.Canceled}
	_, _ = strictTransport(rt).RoundTrip(jobCmd(t, "completion", `{}`, ctx))
	if rt.n.Load() != 1 {
		t.Fatalf("attempts after cancel = %d, want 1", rt.n.Load())
	}
}

// Fencing follows the lease token, not the body size: a leased command whose
// body exceeds 8 MiB is still retried after a 504, whether the token is found
// in the body or declared by the policy.
func TestFencedLargeBodyRetriedAfterUnknown(t *testing.T) {
	big := `{"variables":{"blob":"` + strings.Repeat("x", 9<<20) + `"},"jobLeaseToken":"tok"}`
	for name, tc := range map[string]struct {
		body   string
		policy JobCommandPolicy
	}{
		"token in large body": {body: big},
		"policy fenced":       {body: `{"variables":{"blob":"` + strings.Repeat("x", 9<<20) + `"}}`, policy: JobCommandPolicy{Fenced: true}},
	} {
		stub := &stubRT{statuses: []int{http.StatusGatewayTimeout, http.StatusNoContent}}
		ctx := WithJobCommandPolicy(context.Background(), tc.policy)
		r, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://example/v2/jobs/1/failure", strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := strictTransport(stub).RoundTrip(r)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		_ = resp.Body.Close()
		if stub.calls != 2 {
			t.Errorf("%s: calls = %d, want 2", name, stub.calls)
		}
	}
}

// An empty or absent token, or a non-object body, is unfenced.
func TestHasLeaseTokenShapes(t *testing.T) {
	for body, want := range map[string]bool{
		`{"jobLeaseToken":"t"}`:                 true,
		`{"a":{"jobLeaseToken":"t"}}`:           false,
		`{"jobLeaseToken":""}`:                  false,
		`{"jobLeaseToken":null}`:                false,
		`[]`:                                    false,
		`{"a":[1,{"b":2}],"jobLeaseToken":"t"}`: true,
	} {
		r, _ := http.NewRequest(http.MethodPost, "http://x", strings.NewReader(body))
		if got := leaseTokenOf(r) != ""; got != want {
			t.Errorf("%s: got %v, want %v", body, got, want)
		}
	}
}

// Every 5xx except 503 may have been applied, retried or not: the command must
// count as possibly applied so no second terminal command is sent.
func TestJobCommandNonRetryable5xxIsUnknown(t *testing.T) {
	for _, status := range []int{500, 501, 505, 502, 504} {
		trace := &CommandTrace{}
		ctx := WithCommandTrace(context.Background(), trace)
		stub := &stubRT{statuses: []int{status}}
		tr := strictTransport(stub)
		tr.Cfg.MaxAttempts = 1
		resp, err := tr.RoundTrip(jobCmd(t, "completion", `{}`, ctx))
		if err == nil {
			_ = resp.Body.Close()
		}
		if _, ok := trace.PossiblyApplied("7"); !ok {
			t.Errorf("status %d: not recorded as possibly applied", status)
		}
	}
	trace := &CommandTrace{}
	ctx := WithCommandTrace(context.Background(), trace)
	tr := strictTransport(&stubRT{statuses: []int{503}})
	tr.Cfg.MaxAttempts = 1
	resp, _ := tr.RoundTrip(jobCmd(t, "completion", `{}`, ctx))
	if resp != nil {
		_ = resp.Body.Close()
	}
	if _, ok := trace.PossiblyApplied("7"); ok {
		t.Error("503 recorded as possibly applied")
	}
}

type closeTracker struct {
	io.Reader
	closed atomic.Bool
}

func (c *closeTracker) Close() error { c.closed.Store(true); return nil }

// A refused command must still close its request body (RoundTripper contract).
func TestRefusedJobCommandClosesBody(t *testing.T) {
	trace := &CommandTrace{}
	trace.Seal("7")
	ctx := WithCommandTrace(context.Background(), trace)
	req := jobCmd(t, "completion", `{}`, ctx)
	body := &closeTracker{Reader: bytes.NewReader(nil)}
	req.Body = body
	if _, err := guardedTransport(&stubRT{statuses: []int{204}}).RoundTrip(req); !errors.Is(err, ErrTerminalCommandRefused) {
		t.Fatalf("err = %v, want refusal", err)
	}
	if !body.closed.Load() {
		t.Fatal("request body not closed on refusal")
	}
}

// ClaimLog claims only the command that produced err, never a later failure
// for the same job, and each log is claimed exactly once.
func TestClaimLogIsCommandSpecific(t *testing.T) {
	trace := &CommandTrace{}
	e400, e504 := errors.New("400"), errors.New("504")
	trace.record(TracedCommand{JobKey: "7", Failed: true, mapped: e400})
	trace.record(TracedCommand{JobKey: "7", Failed: true, mapped: e504, Result: JobCommandResult{Unknown: true}})
	if !trace.ClaimLog("7", e400) {
		t.Fatal("first claim of the 400 refused")
	}
	if trace.ClaimLog("7", e400) {
		t.Fatal("the 400 was claimed twice")
	}
	tc, ok := trace.ClaimUnloggedUnknown("7")
	if !ok || tc.mapped != e504 {
		t.Fatal("the unlogged 504 was not left for the worker to warn about")
	}
	if _, ok := trace.ClaimUnloggedUnknown("7"); ok {
		t.Fatal("the 504 warning was claimed twice")
	}
	if trace.ClaimLog("7", e504) {
		t.Fatal("the 504 was logged by both the worker and a helper")
	}
}

// A job-command layer nested inside another (an SDK HTTP client reused by a
// second client) must not refuse the command the outer layer reserved, nor
// record it twice; a second command is still refused.
func TestNestedJobCommandLayersShareReservation(t *testing.T) {
	trace := &CommandTrace{}
	ctx := WithCommandTrace(context.Background(), trace)
	inner := guardedTransport(&stubRT{statuses: []int{204}})
	outer := guardedTransport(inner)
	resp, err := outer.RoundTrip(jobCmd(t, "completion", `{}`, ctx))
	if err != nil {
		t.Fatalf("first command refused by nested layer: %v", err)
	}
	_ = resp.Body.Close()
	if n := len(trace.commands); n != 1 {
		t.Fatalf("recorded %d commands, want 1", n)
	}
	if _, err := outer.RoundTrip(jobCmd(t, "completion", `{}`, ctx)); !errors.Is(err, ErrTerminalCommandRefused) {
		t.Fatalf("second command err = %v, want refusal", err)
	}
}

// An unknown outcome seen only by an inner layer (504 then 400) must reach
// the trace through the outer layer, so no second terminal command is sent.
func TestNestedJobCommandLayersShareResult(t *testing.T) {
	trace := &CommandTrace{}
	ctx := WithCommandTrace(context.Background(), trace)
	inner := guardedTransport(&stubRT{statuses: []int{504, 400}})
	outer := guardedTransport(inner)
	resp, err := outer.RoundTrip(jobCmd(t, "completion", `{}`, ctx))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != 400 {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
	if _, ok := trace.PossiblyApplied(jobKeyOf(resp.Request)); !ok {
		t.Fatal("inner 504 lost: command not recorded as possibly applied")
	}
	if _, err := outer.RoundTrip(jobCmd(t, "completion", `{}`, ctx)); !errors.Is(err, ErrTerminalCommandRefused) {
		t.Fatalf("second command err = %v, want refusal", err)
	}
}

// truncated429RT answers a 429 whose body fails mid-read, then 204.
type truncated429RT struct{ calls int }

func (b *truncated429RT) RoundTrip(req *http.Request) (*http.Response, error) {
	b.calls++
	if b.calls > 1 {
		return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody, Header: make(http.Header), Request: req}, nil
	}
	body := io.MultiReader(bytes.NewReader([]byte(`{"ti`)), errReader{io.ErrUnexpectedEOF})
	return &http.Response{StatusCode: http.StatusTooManyRequests, Body: io.NopCloser(body), Header: make(http.Header), Request: req}, nil
}

// A response whose body cannot be read leaves the outcome unknown, so an
// unfenced fail/error is not retried after it, and the read error survives.
func TestJobCommandTruncatedBodyIsUnknownOutcome(t *testing.T) {
	for _, tc := range []struct {
		kind, body string
		calls      int
	}{
		{"completion", `{}`, 2},
		{"failure", `{"retries":1}`, 1},
		{"error", `{"errorCode":"E"}`, 1},
		{"failure", leased, 2},
	} {
		stub := &truncated429RT{}
		resp, err := strictTransport(stub).RoundTrip(jobCmd(t, tc.kind, tc.body, context.Background()))
		if err != nil {
			t.Fatal(err)
		}
		if stub.calls != tc.calls {
			t.Errorf("%s %s: calls = %d, want %d", tc.kind, tc.body, stub.calls, tc.calls)
		}
		if tc.calls == 1 {
			if _, rerr := io.ReadAll(resp.Body); !errors.Is(rerr, io.ErrUnexpectedEOF) {
				t.Errorf("%s: read error lost: %v", tc.kind, rerr)
			}
		}
		_ = resp.Body.Close()
	}
}

func traceOnly(base roundTripFunc) *TraceTransport {
	return &TraceTransport{Base: base, IsJobCommand: func(*http.Request) bool { return true }}
}

func jobReq(t *testing.T, ctx context.Context, key string) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://x/v2/jobs/"+key+"/completion", nil)
	if err != nil {
		t.Fatal(err)
	}
	return req
}

// Without an inner retry layer, a single attempt with an uncertain outcome
// (any 5xx except the not-applied 503, a transport error after send) must be recorded as unknown so a
// swallowed command error is not mistaken for "not applied".
func TestTraceTransportClassifiesSingleAttemptUnknown(t *testing.T) {
	sentErr := errors.New("connection reset after send")
	cases := map[string]roundTripFunc{
		"502": func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 502, Body: http.NoBody, Request: r}, nil
		},
		"504": func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 504, Body: http.NoBody, Request: r}, nil
		},
		"500": func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 500, Body: http.NoBody, Request: r}, nil
		},
		"501": func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 501, Body: http.NoBody, Request: r}, nil
		},
		"post-send error": func(*http.Request) (*http.Response, error) { return nil, sentErr },
	}
	for name, base := range cases {
		t.Run(name, func(t *testing.T) {
			tr := &CommandTrace{}
			_, _ = traceOnly(base).RoundTrip(jobReq(t, WithCommandTrace(context.Background(), tr), "1"))
			if _, ok := tr.PossiblyApplied("1"); !ok {
				t.Fatalf("command with unknown outcome not reported as possibly applied")
			}
		})
	}
}

// Two commands returning the same error value must both be recorded: the
// outer layer deduplicates by invocation, not error equality.
func TestTraceTransportDedupesByInvocation(t *testing.T) {
	shared := errors.New("same sentinel")
	tr := &CommandTrace{}
	ctx := WithCommandTrace(context.Background(), tr)
	tt := traceOnly(func(*http.Request) (*http.Response, error) { return nil, shared })
	_, _ = tt.RoundTrip(jobReq(t, ctx, "1"))
	_, err2 := tt.RoundTrip(jobReq(t, ctx, "2"))
	if _, ok := tr.FailedWith("2", err2); !ok {
		t.Fatalf("second command with an equal error was not recorded")
	}
}

// Two commands failing with the same shared cause (context.DeadlineExceeded)
// must each match only their own returned error, never the other's: the trace
// records a per-request identity, not the bare shared cause.
func TestTraceMatchesRequestIdentityNotSharedCause(t *testing.T) {
	tr1, tr2 := &CommandTrace{}, &CommandTrace{}
	tt := traceOnly(func(*http.Request) (*http.Response, error) { return nil, context.DeadlineExceeded })
	_, err1 := tt.RoundTrip(jobReq(t, WithCommandTrace(context.Background(), tr1), "1"))
	_, err2 := tt.RoundTrip(jobReq(t, WithCommandTrace(context.Background(), tr2), "1"))
	if !errors.Is(err1, context.DeadlineExceeded) || !errors.Is(err2, context.DeadlineExceeded) {
		t.Fatalf("returned errors lost their cause: %v / %v", err1, err2)
	}
	if errors.Is(err1, err2) || errors.Is(err2, err1) {
		t.Fatalf("two requests' errors share an identity")
	}
	if _, ok := tr1.FailedWith("1", context.DeadlineExceeded); ok {
		t.Fatalf("the bare shared cause matched a traced command")
	}
	if _, ok := tr1.FailedWith("1", err2); ok {
		t.Fatalf("another request's error with the same cause matched")
	}
	if _, ok := tr1.FailedWith("1", errors.Join(err2, errors.New("x"))); ok {
		t.Fatalf("a join holding only another request's error matched")
	}
	if _, ok := tr1.FailedWith("1", err1); !ok {
		t.Fatalf("a request's own error did not match its traced command")
	}
	tr := tr2
	joined := fmt.Errorf("wrapped: %w", err2)
	if _, ok := tr.FailedWith("1", joined); !ok {
		t.Fatalf("a wrapped own error did not match")
	}
}

// An uncomparable error value must not panic the deduplication.
type sliceErr []string

func (e sliceErr) Error() string { return "slice" }

func TestTraceTransportUncomparableError(t *testing.T) {
	tr := &CommandTrace{}
	ctx := WithCommandTrace(context.Background(), tr)
	tt := traceOnly(func(*http.Request) (*http.Response, error) { return nil, sliceErr{"a"} })
	_, _ = tt.RoundTrip(jobReq(t, ctx, "1"))
	_, _ = tt.RoundTrip(jobReq(t, ctx, "2"))
}

type idleCloserRT struct{ closed int }

func (r *idleCloserRT) RoundTrip(*http.Request) (*http.Response, error) { return nil, nil }
func (r *idleCloserRT) CloseIdleConnections()                           { r.closed++ }

func TestTraceTransportForwardsCloseIdleConnections(t *testing.T) {
	base := &idleCloserRT{}
	(&http.Client{Transport: &TraceTransport{Base: base}}).CloseIdleConnections()
	if base.closed != 1 {
		t.Fatalf("CloseIdleConnections not forwarded: %d", base.closed)
	}
}

// A body read that fails, including with a wrapped io.EOF, records the command
// as a failure with an unknown outcome; only a bare io.EOF is a clean end.
func TestTraceTransportRecordsBodyReadFailure(t *testing.T) {
	for name, readErr := range map[string]error{
		"unexpected EOF": io.ErrUnexpectedEOF,
		"wrapped EOF":    fmt.Errorf("read body: %w", io.EOF),
	} {
		t.Run(name, func(t *testing.T) {
			tr := &CommandTrace{}
			base := roundTripFunc(func(r *http.Request) (*http.Response, error) {
				body := io.MultiReader(strings.NewReader(`{"ti`), errReader{readErr})
				return &http.Response{StatusCode: 200, Body: io.NopCloser(body), Request: r}, nil
			})
			resp, err := traceOnly(base).RoundTrip(jobReq(t, WithCommandTrace(context.Background(), tr), "1"))
			if err != nil {
				t.Fatal(err)
			}
			_, rerr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if _, ok := tr.FailedWith("1", rerr); !ok {
				t.Fatalf("body read error %v not recorded as command failure", rerr)
			}
			if _, ok := tr.PossiblyApplied("1"); !ok {
				t.Fatal("command with truncated body not reported as possibly applied")
			}
		})
	}

	tr := &CommandTrace{}
	base := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{}`)), Request: r}, nil
	})
	resp, _ := traceOnly(base).RoundTrip(jobReq(t, WithCommandTrace(context.Background(), tr), "1"))
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if _, ok := tr.FailedWith("1", io.EOF); ok {
		t.Fatal("clean end of body recorded as a command failure")
	}
}

// Two requests whose bodies are cut short with the same shared sentinel
// (io.ErrUnexpectedEOF, ErrResponseTooLarge) get distinct read errors: the
// second request's error must not be attributed to the first's command, even
// when joined with it.
func TestBodyReadErrorsHavePerRequestIdentity(t *testing.T) {
	for name, readErr := range map[string]error{
		"unexpected EOF": io.ErrUnexpectedEOF,
		"too large":      ErrResponseTooLarge,
	} {
		t.Run(name, func(t *testing.T) {
			trA, trB := &CommandTrace{}, &CommandTrace{}
			base := roundTripFunc(func(r *http.Request) (*http.Response, error) {
				body := io.MultiReader(strings.NewReader(`{"ti`), errReader{readErr})
				return &http.Response{StatusCode: 200, Body: io.NopCloser(body), Request: r}, nil
			})
			read := func(tr *CommandTrace, key string) error {
				resp, err := traceOnly(base).RoundTrip(jobReq(t, WithCommandTrace(context.Background(), tr), key))
				if err != nil {
					t.Fatal(err)
				}
				_, rerr := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				return rerr
			}
			errA, errB := read(trA, "1"), read(trB, "1")
			if !errors.Is(errA, readErr) || !errors.Is(errB, readErr) {
				t.Fatalf("read errors lost their cause: %v, %v", errA, errB)
			}
			if _, ok := trA.FailedWith("1", errB); ok {
				t.Fatal("another request's body read error attributed to this command")
			}
			if _, ok := trA.FailedWith("1", errors.Join(errA, errB)); !ok {
				t.Fatal("own body read error not attributed")
			}
		})
	}
}
