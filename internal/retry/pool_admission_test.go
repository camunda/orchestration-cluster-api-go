package retry

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

// blockingPoolRT models a blocking transport pool: each call first waits
// (wait runs, e.g. advancing the clock), then runs the admission check the
// pool applies before forwarding, and only then sends.
type blockingPoolRT struct {
	wait  func()
	calls atomic.Int32
	sent  atomic.Int32
}

func (b *blockingPoolRT) RoundTrip(r *http.Request) (*http.Response, error) {
	b.calls.Add(1)
	if b.wait != nil {
		b.wait()
	}
	if err := CheckAdmission(r.Context()); err != nil {
		if r.Body != nil {
			_ = r.Body.Close()
		}
		return nil, MarkTerminalPreSend(err)
	}
	b.sent.Add(1)
	if r.Body != nil {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
	}
	return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody, Header: http.Header{}, Request: r}, nil
}

func withinLeasePolicy(r *http.Request, clk *steppingClock, left time.Duration, superseded func() bool) *http.Request {
	return r.WithContext(WithJobCommandPolicy(r.Context(), JobCommandPolicy{
		Deadline: clk.now.Add(left), Now: func() time.Time { return clk.now },
		UnfencedWithinLease: true, Superseded: superseded,
	}))
}

// An unfenced command admitted by a blocking pool after its lease cutoff is
// not sent: it could act on a newer activation.
func TestBlockingPoolAdmissionPastCutoffNotSent(t *testing.T) {
	clk := &steppingClock{now: time.Unix(0, 0)}
	rt := &blockingPoolRT{wait: func() { clk.now = clk.now.Add(500 * time.Millisecond) }}
	r := withinLeasePolicy(jobCommandReq(t, "http://example"), clk, 200*time.Millisecond, nil)
	_, err := poolRejectionTransport(rt, clk).RoundTrip(r)
	if !errors.Is(err, ErrAdmissionCutoff) || rt.sent.Load() != 0 {
		t.Fatalf("err = %v sent = %d, want ErrAdmissionCutoff and nothing sent", err, rt.sent.Load())
	}
}

// An unfenced command whose job is re-activated while it waits for a pool
// slot is not sent.
func TestBlockingPoolAdmissionAfterSupersessionNotSent(t *testing.T) {
	clk := &steppingClock{now: time.Unix(0, 0)}
	var superseded atomic.Bool
	rt := &blockingPoolRT{wait: func() { superseded.Store(true) }}
	r := withinLeasePolicy(jobCommandReq(t, "http://example"), clk, time.Second, superseded.Load)
	_, err := poolRejectionTransport(rt, clk).RoundTrip(r)
	if !errors.Is(err, ErrAdmissionCutoff) || rt.sent.Load() != 0 {
		t.Fatalf("err = %v sent = %d, want ErrAdmissionCutoff and nothing sent", err, rt.sent.Load())
	}
}

// A fenced command carries no admission check: the lease token fences it.
func TestBlockingPoolAdmissionFencedCommandSent(t *testing.T) {
	clk := &steppingClock{now: time.Unix(0, 0)}
	rt := &blockingPoolRT{}
	r := jobCommandReq(t, "http://example")
	if err := CheckAdmission(r.Context()); err != nil {
		t.Fatal(err)
	}
	resp, err := poolRejectionTransport(rt, clk).RoundTrip(withDeadline(r, clk, time.Second))
	if err != nil || rt.sent.Load() != 1 {
		t.Fatalf("err = %v sent = %d, want the command sent", err, rt.sent.Load())
	}
	if resp.Request.Context().Value(admissionCheckKey{}) != nil {
		t.Fatal("response request leaks the internal send context")
	}
	_ = resp.Body.Close()
}

// Every RoundTrip counts as an attempt, pool rejections included, in the
// result and in OnSettled.
func TestPoolRejectedAttemptsCountEveryRoundTrip(t *testing.T) {
	clk := &steppingClock{now: time.Unix(0, 0)}
	rt := &poolRejectRT{rejects: 2}
	result := &JobCommandResult{}
	r := jobCommandReq(t, "http://example")
	r = r.WithContext(WithJobCommandPolicy(context.Background(), JobCommandPolicy{
		Deadline: clk.now.Add(time.Second), Now: func() time.Time { return clk.now }, Result: result,
	}))
	resp, err := poolRejectionTransport(rt, clk).RoundTrip(r)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if result.Attempts != 3 {
		t.Fatalf("Attempts = %d, want 3 (two rejections, one send)", result.Attempts)
	}
}

// settleAfterRejectRT rejects once, answers 503, then 404 (settled).
type settleAfterRejectRT struct{ calls atomic.Int32 }

func (s *settleAfterRejectRT) RoundTrip(r *http.Request) (*http.Response, error) {
	n := s.calls.Add(1)
	if r.Body != nil {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
	}
	switch n {
	case 1:
		return nil, MarkPoolRejected(errPoolFull)
	case 2:
		return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: http.NoBody, Header: http.Header{}, Request: r}, nil
	}
	return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Header: http.Header{}, Request: r}, nil
}

func TestPoolRejectedAttemptsCountInOnSettled(t *testing.T) {
	clk := &steppingClock{now: time.Unix(0, 0)}
	rt := &settleAfterRejectRT{}
	tr := poolRejectionTransport(rt, clk)
	tr.Cfg.MaxAttempts = 3
	got := 0
	tr.OnSettled = func(_ *http.Request, _ int, attempts int) { got = attempts }
	resp, err := tr.RoundTrip(withDeadline(jobCommandReq(t, "http://example"), clk, 10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if got != 3 || rt.calls.Load() != 3 {
		t.Fatalf("OnSettled attempts = %d calls = %d, want 3", got, rt.calls.Load())
	}
}

// rejectThenBlockRT rejects the first call locally; later calls wait in the
// pool (wait runs) and then apply the admission check.
type rejectThenBlockRT struct {
	blockingPoolRT
	n atomic.Int32
}

func (r *rejectThenBlockRT) RoundTrip(req *http.Request) (*http.Response, error) {
	if r.n.Add(1) == 1 {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, MarkPoolRejected(errPoolFull)
	}
	return r.blockingPoolRT.RoundTrip(req)
}

// With within-lease retries off (the default), a pool-rejected unfenced
// command that waits in a blocking pool past the job deadline is not sent.
func TestPoolRejectionRetryAdmissionPastDeadlineNotSent(t *testing.T) {
	clk := &steppingClock{now: time.Unix(0, 0)}
	rt := &rejectThenBlockRT{}
	rt.wait = func() { clk.now = clk.now.Add(10 * time.Second) }
	r := jobCommandReq(t, "http://example")
	r = r.WithContext(WithJobCommandPolicy(r.Context(), JobCommandPolicy{
		Deadline: clk.now.Add(time.Second), Now: func() time.Time { return clk.now },
	}))
	_, err := poolRejectionTransport(rt, clk).RoundTrip(r)
	if !errors.Is(err, ErrAdmissionCutoff) || rt.sent.Load() != 0 {
		t.Fatalf("err = %v sent = %d, want ErrAdmissionCutoff and nothing sent", err, rt.sent.Load())
	}
}

// A first fail/throw-error whose lease is still valid but already inside the
// retry margin is sent through a blocking pool, as without one.
func TestBlockingPoolAdmissionInitialSendInsideMarginSent(t *testing.T) {
	for _, kind := range []string{"failure", "error"} {
		t.Run(kind, func(t *testing.T) {
			start := time.Unix(1000, 0)
			rt := &blockingPoolRT{}
			ctx := WithJobCommandPolicy(context.Background(), JobCommandPolicy{
				UnfencedWithinLease: true,
				Deadline:            start.Add(time.Second),
				Margin:              2 * time.Second,
				Now:                 func() time.Time { return start },
			})
			tr := strictTransport(rt)
			resp, err := tr.RoundTrip(jobCmd(t, kind, `{"retries":1}`, ctx))
			if err != nil {
				t.Fatalf("err = %v, want the initial send", err)
			}
			_ = resp.Body.Close()
			if rt.sent.Load() != 1 {
				t.Fatalf("sent = %d, want 1", rt.sent.Load())
			}
		})
	}
}

// An initial unfenced command started inside the retry margin is not sent
// when its pool wait outlasts the actual lease: a newer activation may exist.
func TestBlockingPoolAdmissionInitialSendAfterLeaseExpiryNotSent(t *testing.T) {
	for _, kind := range []string{"failure", "error"} {
		t.Run(kind, func(t *testing.T) {
			clk := &steppingClock{now: time.Unix(1000, 0)}
			rt := &blockingPoolRT{wait: func() { clk.now = clk.now.Add(2 * time.Second) }}
			ctx := WithJobCommandPolicy(context.Background(), JobCommandPolicy{
				UnfencedWithinLease: true,
				Deadline:            clk.now.Add(time.Second),
				Margin:              2 * time.Second,
				Now:                 func() time.Time { return clk.now },
			})
			_, err := strictTransport(rt).RoundTrip(jobCmd(t, kind, `{"retries":1}`, ctx))
			if !errors.Is(err, ErrAdmissionCutoff) || rt.sent.Load() != 0 {
				t.Fatalf("err = %v sent = %d, want ErrAdmissionCutoff and nothing sent", err, rt.sent.Load())
			}
		})
	}
}

// A fenced (token-bearing) command retried after a pool rejection is not
// sent once its pool wait outlasts the job deadline.
func TestPoolRejectionRetryAdmissionFencedPastDeadlineNotSent(t *testing.T) {
	for _, kind := range []string{"completion", "failure", "error"} {
		t.Run(kind, func(t *testing.T) {
			clk := &steppingClock{now: time.Unix(0, 0)}
			rt := &rejectThenBlockRT{}
			rt.wait = func() { clk.now = clk.now.Add(10 * time.Second) }
			ctx := WithJobCommandPolicy(context.Background(), JobCommandPolicy{
				Deadline: clk.now.Add(time.Second), Now: func() time.Time { return clk.now },
			})
			tr := poolRejectionTransport(rt, clk)
			_, err := tr.RoundTrip(jobCmd(t, kind, leased, ctx))
			if !errors.Is(err, ErrAdmissionCutoff) || rt.sent.Load() != 0 {
				t.Fatalf("err = %v sent = %d, want ErrAdmissionCutoff and nothing sent", err, rt.sent.Load())
			}
		})
	}
}
