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

// A 404/fenced-409 on a retry settles the command only when its body reads in
// full: a truncated or oversized settlement body is an unknown outcome, never
// a synthetic success.
func TestJobCommandRetrySettlementBodyMustReadInFull(t *testing.T) {
	for name, body := range map[string]io.ReadCloser{
		"truncated": io.NopCloser(io.MultiReader(strings.NewReader(`{"t"`), errReader{io.ErrUnexpectedEOF})),
		"oversized": io.NopCloser(strings.NewReader(strings.Repeat("x", MaxJobCommandBody+1))),
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			tr := strictTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				if calls == 1 {
					return &http.Response{StatusCode: http.StatusGatewayTimeout, Body: http.NoBody, Request: r}, nil
				}
				return &http.Response{StatusCode: http.StatusNotFound, Body: body, Request: r}, nil
			}))
			settled := false
			tr.OnSettled = func(*http.Request, int, int) { settled = true }
			res := &JobCommandResult{}
			ctx := WithJobCommandPolicy(context.Background(), JobCommandPolicy{Result: res})
			resp, err := tr.RoundTrip(jobCmd(t, "completion", `{}`, ctx))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode == http.StatusNoContent || settled || res.Settled != 0 {
				t.Fatalf("settled on an incomplete body: status %d, settled %v/%d", resp.StatusCode, settled, res.Settled)
			}
			if !res.Unknown {
				t.Fatal("outcome not marked unknown")
			}
			var bre *BodyReadError
			if _, rerr := io.ReadAll(resp.Body); !errors.As(rerr, &bre) {
				t.Fatalf("read error = %v, want *BodyReadError", rerr)
			}
		})
	}
}

// Commands that become unlogged unknown outcomes after OnLateUnknown (a late
// body-read failure, or a command recorded later) are reported exactly once;
// one already logged is not.
func TestCommandTraceLateUnknownReportedOnce(t *testing.T) {
	tr := &CommandTrace{}
	pending := tr.record(TracedCommand{JobKey: "1"})
	logged := tr.record(TracedCommand{JobKey: "1"})
	tr.MarkLoggedID(logged)
	var got []uint64
	tr.OnLateUnknown(func(c TracedCommand) { got = append(got, c.ID()) })
	tr.markReadFailed(pending, errors.New("boom"))
	tr.markReadFailed(pending, errors.New("boom again"))
	tr.markReadFailed(logged, errors.New("boom"))
	late := tr.record(TracedCommand{JobKey: "1", Failed: true, Result: JobCommandResult{Unknown: true}})
	tr.record(TracedCommand{JobKey: "1", Failed: true}) // definite failure: not unknown
	if len(got) != 2 || got[0] != pending || got[1] != late {
		t.Fatalf("late reports = %v, want [%d %d]", got, pending, late)
	}
	if c := tr.ClaimUnloggedUnknown("1", ""); len(c) != 0 {
		t.Fatalf("reported commands claimed again: %v", c)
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

// Without an inner retry layer (WithHTTPClient), the command must be reserved
// before it is sent and stay reserved until its body is consumed, so the worker
// never sends its own terminal command alongside it.
func TestTraceTransportReservesCustomClientCommand(t *testing.T) {
	tr := &CommandTrace{}
	sending := make(chan struct{})
	unblock := make(chan struct{})
	base := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		close(sending)
		<-unblock
		return &http.Response{StatusCode: 204, Body: io.NopCloser(strings.NewReader("x")), Request: r}, nil
	})
	done := make(chan *http.Response)
	go func() {
		resp, _ := traceOnly(base).RoundTrip(jobReq(t, WithCommandTrace(context.Background(), tr), "1"))
		done <- resp
	}()
	<-sending
	if !tr.InFlight("1", "") {
		t.Fatal("command not reserved while the custom transport is sending")
	}
	close(unblock)
	resp := <-done
	if !tr.InFlight("1", "") {
		t.Fatal("reservation released before the body was consumed")
	}
	_, _ = io.ReadAll(resp.Body)
	if tr.InFlight("1", "") {
		t.Fatal("reservation not released after the body was consumed")
	}
}

// Both custom-client paths (traced and untraced) must bound the body: an
// oversized 200 or 400 is a body-read error, not a success or a rejection.
func TestTraceTransportBoundsCustomClientBody(t *testing.T) {
	for _, status := range []int{200, 400} {
		for _, traced := range []bool{true, false} {
			base := roundTripFunc(func(r *http.Request) (*http.Response, error) {
				big := strings.NewReader(strings.Repeat("a", MaxJobCommandBody+10))
				return &http.Response{StatusCode: status, Body: io.NopCloser(big), Request: r}, nil
			})
			ctx := context.Background()
			tr := &CommandTrace{}
			if traced {
				ctx = WithCommandTrace(ctx, tr)
			}
			resp, err := traceOnly(base).RoundTrip(jobReq(t, ctx, "1"))
			if err != nil {
				t.Fatal(err)
			}
			if _, rerr := io.ReadAll(resp.Body); rerr == nil {
				t.Errorf("status %d traced=%v: oversized body read without error", status, traced)
			}
			_ = resp.Body.Close()
			if traced {
				if _, ok := tr.PossiblyApplied("1"); !ok {
					t.Errorf("status %d: oversized body not recorded as unknown", status)
				}
			}
		}
	}
}

// Every path that marks a response-tied command unknown after the late hook is
// set (attachReadError, AttachResponseReadError, AttachResponseError) reports
// it exactly once; a definite AttachResponseError failure does not.
func TestCommandTraceLateUnknownFromResponseErrors(t *testing.T) {
	for name, mark := range map[string]func(*CommandTrace, *http.Response){
		"attachReadError":         func(tr *CommandTrace, r *http.Response) { tr.attachReadError(r, io.ErrUnexpectedEOF) },
		"AttachResponseReadError": func(_ *CommandTrace, r *http.Response) { AttachResponseReadError(r, io.ErrUnexpectedEOF) },
		"AttachResponseError": func(_ *CommandTrace, r *http.Response) {
			AttachResponseError(r, fmt.Errorf("read: %w", io.ErrUnexpectedEOF))
		},
	} {
		t.Run(name, func(t *testing.T) {
			tr := &CommandTrace{}
			req := httptest.NewRequest(http.MethodPost, "/v2/jobs/1/completion", nil).WithContext(WithCommandTrace(context.Background(), tr))
			resp := &http.Response{StatusCode: http.StatusOK, Request: req}
			id := tr.record(TracedCommand{JobKey: "1", resp: resp})
			var got []uint64
			tr.OnLateUnknown(func(c TracedCommand) { got = append(got, c.ID()) })
			mark(tr, resp)
			mark(tr, resp)
			if len(got) != 1 || got[0] != id {
				t.Fatalf("late reports = %v, want [%d]", got, id)
			}
		})
	}
	tr := &CommandTrace{}
	req := httptest.NewRequest(http.MethodPost, "/v2/jobs/1/completion", nil).WithContext(WithCommandTrace(context.Background(), tr))
	resp := &http.Response{StatusCode: http.StatusNotFound, Request: req}
	tr.record(TracedCommand{JobKey: "1", resp: resp})
	var got int
	tr.OnLateUnknown(func(TracedCommand) { got++ })
	AttachResponseError(resp, errors.New("not found"))
	if got != 0 {
		t.Fatalf("definite failure reported as late unknown %d times", got)
	}
}
