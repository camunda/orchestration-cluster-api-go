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
	"sync"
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
	if _, err := strictTransport(&stubRT{statuses: []int{204}}).RoundTrip(req); !errors.Is(err, ErrTerminalCommandRefused) {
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
	inner := strictTransport(&stubRT{statuses: []int{204}})
	outer := strictTransport(inner)
	resp, err := outer.RoundTrip(jobCmd(t, "completion", `{}`, ctx))
	if err != nil {
		t.Fatalf("first command refused by nested layer: %v", err)
	}
	resp.Body.Close()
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
	inner := strictTransport(&stubRT{statuses: []int{504, 400}})
	outer := strictTransport(inner)
	resp, err := outer.RoundTrip(jobCmd(t, "completion", `{}`, ctx))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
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

// echoRT answers 204 and keeps the request it sent on the response, as
// net/http does, so the response's context is the one the layer sent with.
type echoRT struct {
	mu   sync.Mutex
	sent int
}

func (e *echoRT) RoundTrip(req *http.Request) (*http.Response, error) {
	e.mu.Lock()
	e.sent++
	e.mu.Unlock()
	return &http.Response{StatusCode: 204, Header: http.Header{}, Body: http.NoBody, Request: req}, nil
}

// A request or response context reused for a later terminal command must go
// through reservation and recording, so the command is refused after a
// success or a seal, also when sent through a nested layer, concurrently.
func TestReusedResponseContextIsReservedAndRecorded(t *testing.T) {
	for _, tc := range []struct {
		name string
		seal bool
	}{{"after success", false}, {"after seal", true}} {
		t.Run(tc.name, func(t *testing.T) {
			trace := &CommandTrace{}
			ctx := WithCommandTrace(context.Background(), trace)
			base := &echoRT{}
			inner := strictTransport(base)
			outer := strictTransport(inner)
			resp, err := outer.RoundTrip(jobCmd(t, "completion", `{}`, ctx))
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if tc.seal {
				trace.Seal("7")
			}
			reused := resp.Request.Context()
			var wg sync.WaitGroup
			for _, rt := range []http.RoundTripper{outer, inner, outer, inner} {
				for _, kind := range []string{"completion", "failure", "error"} {
					wg.Add(1)
					go func(rt http.RoundTripper, kind string) {
						defer wg.Done()
						r, err := rt.RoundTrip(jobCmd(t, kind, `{}`, reused))
						if r != nil {
							r.Body.Close()
						}
						if !errors.Is(err, ErrTerminalCommandRefused) {
							t.Errorf("%s with reused context: err = %v, want refusal", kind, err)
						}
					}(rt, kind)
				}
			}
			wg.Wait()
			base.mu.Lock()
			defer base.mu.Unlock()
			if base.sent != 1 {
				t.Fatalf("sent %d commands, want 1", base.sent)
			}
		})
	}
}

// gateRT captures the first request's context and blocks it until released,
// so a test can reuse that context while the owning RoundTrip is in flight.
type gateRT struct {
	mu       sync.Mutex
	sent     int
	captured chan context.Context
	release  chan struct{}
}

func (g *gateRT) RoundTrip(req *http.Request) (*http.Response, error) {
	g.mu.Lock()
	g.sent++
	first := g.sent == 1
	g.mu.Unlock()
	if first {
		g.captured <- req.Context()
		<-g.release
	}
	return &http.Response{StatusCode: 204, Header: http.Header{}, Body: http.NoBody, Request: req}, nil
}

// A context captured by a supplied transport while the owning command is
// still in flight must not let a second command skip reservation, before or
// after the job is sealed, through any layer and for any command kind.
// bodyForms are the request-body forms tested beside a JSON payload.
var bodyForms = []struct {
	name string
	set  func(*http.Request)
}{
	{"json", func(*http.Request) {}},
	{"nil", func(r *http.Request) { r.Body, r.GetBody, r.ContentLength = nil, nil, 0 }},
	{"NoBody", func(r *http.Request) { r.Body, r.GetBody, r.ContentLength = http.NoBody, nil, 0 }},
}

func withBody(r *http.Request, set func(*http.Request)) *http.Request { set(r); return r }

func TestInFlightCapturedContextIsReserved(t *testing.T) {
	for _, form := range bodyForms {
		for _, seal := range []bool{false, true} {
			trace := &CommandTrace{}
			ctx := WithCommandTrace(context.Background(), trace)
			base := &gateRT{captured: make(chan context.Context, 1), release: make(chan struct{})}
			inner := strictTransport(base)
			outer := strictTransport(inner)
			done := make(chan error, 1)
			go func() {
				r, err := outer.RoundTrip(withBody(jobCmd(t, "completion", `{}`, ctx), form.set))
				if r != nil {
					r.Body.Close()
				}
				done <- err
			}()
			captured := <-base.captured
			if seal {
				trace.Seal("7")
			}
			for _, rt := range []http.RoundTripper{outer, inner} {
				for _, kind := range []string{"completion", "failure", "error"} {
					for _, reuse := range bodyForms {
						r, err := rt.RoundTrip(withBody(jobCmd(t, kind, `{}`, captured), reuse.set))
						if r != nil {
							r.Body.Close()
						}
						if !errors.Is(err, ErrTerminalCommandRefused) {
							t.Errorf("%s seal=%v %s/%s with in-flight context: err = %v, want refusal", form.name, seal, kind, reuse.name, err)
						}
					}
				}
			}
			close(base.release)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if base.sent != 1 {
				t.Fatalf("%s seal=%v: sent %d commands, want 1", form.name, seal, base.sent)
			}
		}
	}
}

// sliceBody is a request body of a non-comparable dynamic type.
type sliceBody []byte

func (sliceBody) Read([]byte) (int, error) { return 0, io.EOF }
func (sliceBody) Close() error             { return nil }

// wrappedBody is comparable by type but holds a non-comparable value.
type wrappedBody struct{ io.ReadCloser }

// Nested layers forward empty and non-comparable bodies without refusing or
// panicking, and record the command once.
func TestNestedJobCommandLayersForwardAnyBody(t *testing.T) {
	for _, tc := range []struct {
		name string
		body io.ReadCloser
	}{
		{"nil", nil},
		{"NoBody", http.NoBody},
		{"slice", sliceBody("{}")},
		{"wrapped slice", wrappedBody{sliceBody("{}")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trace := &CommandTrace{}
			ctx := WithCommandTrace(context.Background(), trace)
			base := &echoRT{}
			outer := strictTransport(strictTransport(strictTransport(base)))
			req := jobCmd(t, "completion", ``, ctx)
			req.Body, req.GetBody = tc.body, nil
			resp, err := outer.RoundTrip(req)
			if err != nil {
				t.Fatalf("nested command refused: %v", err)
			}
			resp.Body.Close()
			if base.sent != 1 || len(trace.commands) != 1 {
				t.Fatalf("sent %d, recorded %d; want 1 and 1", base.sent, len(trace.commands))
			}
		})
	}
}

// reqGateRT captures the first request it forwards and blocks it until
// released.
type reqGateRT struct {
	mu       sync.Mutex
	sent     int
	captured chan *http.Request
	release  chan struct{}
}

func (g *reqGateRT) RoundTrip(req *http.Request) (*http.Response, error) {
	g.mu.Lock()
	g.sent++
	first := g.sent == 1
	g.mu.Unlock()
	if first {
		// Send the body first, as net/http does before awaiting a response.
		if req.Body != nil {
			_, _ = io.Copy(io.Discard, req.Body)
		}
		g.captured <- req
		<-g.release
	}
	return &http.Response{StatusCode: 204, Header: http.Header{}, Body: http.NoBody, Request: req}, nil
}

// A clone of the in-flight forwarded request (same context and body) must
// not reuse the owner's forwarding slot, before or after the seal.
func TestClonedInFlightRequestIsReserved(t *testing.T) {
	for _, form := range bodyForms {
		for _, seal := range []bool{false, true} {
			trace := &CommandTrace{}
			ctx := WithCommandTrace(context.Background(), trace)
			base := &reqGateRT{captured: make(chan *http.Request, 1), release: make(chan struct{})}
			inner := strictTransport(base)
			outer := strictTransport(inner)
			done := make(chan error, 1)
			go func() {
				r, err := outer.RoundTrip(withBody(jobCmd(t, "completion", `{}`, ctx), form.set))
				if r != nil {
					r.Body.Close()
				}
				done <- err
			}()
			captured := <-base.captured
			if seal {
				trace.Seal("7")
			}
			for _, rt := range []http.RoundTripper{inner, outer} {
				r, err := rt.RoundTrip(captured.Clone(captured.Context()))
				if r != nil {
					r.Body.Close()
				}
				if !errors.Is(err, ErrTerminalCommandRefused) {
					t.Errorf("%s seal=%v cloned request: err = %v, want refusal", form.name, seal, err)
				}
			}
			close(base.release)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if base.sent != 1 {
				t.Fatalf("%s seal=%v: sent %d, want 1", form.name, seal, base.sent)
			}
		}
	}
}

// An empty body arrives at a nested layer wrapped in the outer layer's
// *fwdBody; the inner layer must still treat it as empty and keep its own
// retries, as it does when used alone.
func TestNestedJobCommandLayersRetryEmptyBody(t *testing.T) {
	for _, tc := range []struct {
		name string
		body io.ReadCloser
	}{
		{"nil", nil},
		{"NoBody", http.NoBody},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trace := &CommandTrace{}
			ctx := WithCommandTrace(context.Background(), trace)
			base := &stubRT{statuses: []int{503, 204}}
			inner := strictTransport(base)
			inner.Cfg.MaxAttempts = 2
			outer := strictTransport(strictTransport(inner))
			outer.Cfg.MaxAttempts = 1
			req := jobCmd(t, "completion", ``, ctx)
			req.Body, req.GetBody = tc.body, nil
			resp, err := outer.RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != 204 || base.calls != 2 {
				t.Fatalf("status %d after %d sends, want 204 after 2", resp.StatusCode, base.calls)
			}
		})
	}
}
