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
	_, _ = tt.RoundTrip(jobReq(t, ctx, "2"))
	if _, ok := tr.FailedWith("2", shared); !ok {
		t.Fatalf("second command with an equal error was not recorded")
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

// An oversized retryable response (a 503 included) exceeds the job-command
// body limit on the attempt it arrives in: the outcome becomes unknown, an
// unfenced fail/error is not retried as "not applied", and reading the
// retained body reports ErrResponseBodyTooLarge rather than a cut-short body.
func TestJobCommandOversizedRetryableBodyIsUnknownOutcome(t *testing.T) {
	for _, status := range []int{http.StatusServiceUnavailable, http.StatusTooManyRequests} {
		calls := 0
		base := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			big := bytes.Repeat([]byte("x"), MaxJobCommandBody+10)
			return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewReader(big)), Header: make(http.Header), Request: r}, nil
		})
		result := &JobCommandResult{}
		ctx := WithJobCommandPolicy(context.Background(), JobCommandPolicy{Result: result})
		resp, err := strictTransport(base).RoundTrip(jobCmd(t, "failure", `{"retries":1}`, ctx))
		if err != nil {
			t.Fatal(err)
		}
		if calls != 1 {
			t.Errorf("%d: calls = %d, want 1 (oversized response is not 'not applied')", status, calls)
		}
		if !result.Unknown {
			t.Errorf("%d: outcome not marked unknown", status)
		}
		if _, rerr := io.ReadAll(resp.Body); !errors.Is(rerr, ErrResponseBodyTooLarge) {
			t.Errorf("%d: read error = %v, want ErrResponseBodyTooLarge", status, rerr)
		}
	}
}

// A failure-log claim is keyed on the command that produced the error: a
// later, already-logged failure of another command for the same job must not
// suppress the earlier command's warning, and vice versa.
func TestClaimLoggedKeyedOnCommand(t *testing.T) {
	tr := &CommandTrace{}
	errA, errB := errors.New("500"), errors.New("400")
	idA := tr.RecordHelper("1", "completion", JobCommandResult{Attempts: 1}, true, errA)
	idB := tr.RecordHelper("1", "failure", JobCommandResult{Attempts: 1}, false, errB)
	if !tr.ClaimLoggedCommand(idB) {
		t.Fatal("first claim of B refused")
	}
	if tr.ClaimLoggedCommand(idB) || tr.ClaimLogged("1", errB) {
		t.Fatal("B claimed twice")
	}
	if !tr.ClaimLogged("1", errA) {
		t.Fatal("A's claim suppressed by B's log")
	}
	if tr.ClaimLoggedCommand(idA) {
		t.Fatal("A claimed twice")
	}
	if !tr.ClaimLogged("1", errors.New("unrelated")) {
		t.Fatal("an error no command produced must still be loggable")
	}
}

// A redirect re-enters the trace layer with the result already populated by
// the first hop; the 500 on the redirected hop must still be classified unknown.
func TestTraceTransportClassifiesRedirectedAttempt(t *testing.T) {
	res := &JobCommandResult{}
	tr := &CommandTrace{}
	ctx := WithCommandTrace(WithJobCommandPolicy(context.Background(), JobCommandPolicy{Result: res}), tr)
	tt := traceOnly(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 500, Body: http.NoBody, Request: r}, nil
	})
	res.Attempts = 1 // left by the 307 hop
	_, _ = tt.RoundTrip(jobReq(t, ctx, "1"))
	if !res.Unknown {
		t.Fatalf("redirected 500 not classified unknown")
	}
	if _, ok := tr.PossiblyApplied("1"); !ok {
		t.Fatalf("redirected 500 not possibly applied")
	}
}

// An oversized or unreadable settlement body is an unknown outcome, not success.
func TestJobCommandSettledBodyBounded(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusConflict} {
		n := 0
		res := &JobCommandResult{}
		tr := strictTransport(nil)
		tr.Base = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			n++
			if n == 1 {
				return &http.Response{StatusCode: 504, Body: http.NoBody, Request: r}, nil
			}
			big := bytes.Repeat([]byte("x"), MaxJobCommandBody+10)
			return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewReader(big)), Request: r}, nil
		})
		ctx := WithJobCommandPolicy(context.Background(), JobCommandPolicy{Result: res})
		resp, err := tr.RoundTrip(jobCmd(t, "completion", leased, ctx))
		if err != nil || resp == nil || resp.StatusCode != status {
			t.Fatalf("%d: got resp=%v err=%v, want the response with its status", status, resp, err)
		}
		if _, rerr := io.ReadAll(resp.Body); !errors.Is(rerr, ErrResponseBodyTooLarge) {
			t.Errorf("%d: body read err = %v, want size error", status, rerr)
		}
		if !res.Unknown || res.Settled != 0 {
			t.Errorf("%d: result = %+v", status, res)
		}
	}
}

func TestClaimUnloggedUnknownReportsAll(t *testing.T) {
	tr := &CommandTrace{}
	for i := 0; i < 2; i++ {
		tr.record(TracedCommand{JobKey: "1", Kind: "completion", Failed: true, Result: JobCommandResult{Unknown: true}})
	}
	tr.record(TracedCommand{JobKey: "1", Kind: "failure", Failed: true, Result: JobCommandResult{Unknown: true}, Logged: true})
	if got := len(tr.ClaimUnloggedUnknown("1")); got != 2 {
		t.Fatalf("claimed %d, want 2", got)
	}
	if got := len(tr.ClaimUnloggedUnknown("1")); got != 0 {
		t.Fatalf("reclaimed %d", got)
	}
}

// A followed redirect is one logical command: the hop that redirected is
// folded into the redirected hop's record, so only one record is reported.
func TestRedirectHopsClaimedOnce(t *testing.T) {
	tr := &CommandTrace{}
	n := 0
	tt := traceOnly(func(r *http.Request) (*http.Response, error) {
		n++
		if n == 1 {
			h := http.Header{"Location": []string{"/v2/jobs/1/completion?hop=2"}}
			return &http.Response{StatusCode: 307, Header: h, Body: io.NopCloser(errReader{io.ErrUnexpectedEOF}), Request: r}, nil
		}
		return &http.Response{StatusCode: 500, Body: http.NoBody, Request: r}, nil
	})
	cl := &http.Client{Transport: tt}
	ctx := WithCommandTrace(context.Background(), tr)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://x/v2/jobs/1/completion", http.NoBody)
	resp, err := cl.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if n != 2 {
		t.Fatalf("hops = %d", n)
	}
	if got := len(tr.ClaimUnloggedUnknown("1")); got != 1 {
		t.Fatalf("claimed %d records, want 1", got)
	}
}

func TestClaimUnloggedUnknownExcept(t *testing.T) {
	tr := &CommandTrace{}
	a := tr.record(TracedCommand{JobKey: "1", Kind: "completion", Failed: true, Result: JobCommandResult{Unknown: true}})
	tr.record(TracedCommand{JobKey: "1", Kind: "completion", Failed: true, Result: JobCommandResult{Unknown: true}})
	got := tr.ClaimUnloggedUnknownExcept("1", a)
	if len(got) != 1 || got[0].ID() == a {
		t.Fatalf("claimed %+v", got)
	}
	if !tr.ClaimLoggedCommand(a) {
		t.Fatal("excepted record was claimed")
	}
}
