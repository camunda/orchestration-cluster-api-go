package retry

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// poolRejectRT rejects the first `rejects` calls locally (never sent), then
// answers 204 and records the body it received.
type poolRejectRT struct {
	rejects int
	calls   atomic.Int32
	body    string
}

func (p *poolRejectRT) RoundTrip(r *http.Request) (*http.Response, error) {
	n := int(p.calls.Add(1))
	if r.Body != nil {
		b, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if n > p.rejects {
			p.body = string(b)
		}
	}
	if n <= p.rejects {
		return nil, MarkPoolRejected(errPoolFull)
	}
	return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody, Header: http.Header{}, Request: r}, nil
}

// steppingClock advances a virtual now by every slept duration.
type steppingClock struct{ now time.Time }

func (c *steppingClock) Sleep(ctx context.Context, d time.Duration) error {
	c.now = c.now.Add(d)
	return ctx.Err()
}

func poolRejectionTransport(base http.RoundTripper, clk *steppingClock) *Transport {
	tr := strictTransport(base)
	tr.Cfg = Config{MaxAttempts: 1, BaseDelay: 100 * time.Millisecond, MaxDelay: 2 * time.Second}
	tr.Clock = clk
	tr.Random = fixedRandom(1)
	return tr
}

func withDeadline(r *http.Request, clk *steppingClock, deadline time.Duration) *http.Request {
	return r.WithContext(WithJobCommandPolicy(r.Context(), JobCommandPolicy{
		Deadline: clk.now.Add(deadline), Now: func() time.Time { return clk.now },
	}))
}

// A job command the transport pool rejected locally was never sent: it is
// retried with the contract backoff while the retry lands before the lease
// deadline (contract transport.pool-rejected-command), and its body is
// replayed, even when the ordinary retry budget is one attempt.
func TestPoolRejectedJobCommandRetriedUntilAdmitted(t *testing.T) {
	clk := &steppingClock{now: time.Unix(0, 0)}
	rt := &poolRejectRT{rejects: 2}
	r := jobCommandReq(t, "http://example")
	resp, err := poolRejectionTransport(rt, clk).RoundTrip(withDeadline(r, clk, time.Second))
	if err != nil {
		t.Fatalf("err = %v, want the command admitted after the pool freed", err)
	}
	_ = resp.Body.Close()
	if n := rt.calls.Load(); n != 3 {
		t.Fatalf("calls = %d, want 3", n)
	}
	if rt.body != `{}` {
		t.Fatalf("body = %q, want the replayed command body", rt.body)
	}
	if waited := clk.now.Sub(time.Unix(0, 0)); waited != 300*time.Millisecond {
		t.Fatalf("waited %s, want 100ms + 200ms", waited)
	}
}

// Retries stop once the next one would not be sent before the lease
// deadline: the rejection is reported (Give_Up, Exhausted).
func TestPoolRejectedJobCommandGivesUpAtDeadline(t *testing.T) {
	clk := &steppingClock{now: time.Unix(0, 0)}
	rt := &poolRejectRT{rejects: 1 << 30}
	r := jobCommandReq(t, "http://example")
	_, err := poolRejectionTransport(rt, clk).RoundTrip(withDeadline(r, clk, time.Second))
	if !errors.Is(err, errPoolFull) || !IsPoolRejected(err) {
		t.Fatalf("err = %v, want the pool rejection", err)
	}
	// 100 + 200 + 400 = 700ms; the next 800ms would land past 1s.
	if n := rt.calls.Load(); n != 4 {
		t.Fatalf("calls = %d, want 4", n)
	}
	if !clk.now.Before(time.Unix(1, 0)) {
		t.Fatalf("slept to %s, past the deadline", clk.now)
	}
}

// Without a known lease deadline a rejected job command is not retried.
func TestPoolRejectedJobCommandWithoutDeadlineFailsFast(t *testing.T) {
	clk := &steppingClock{now: time.Unix(0, 0)}
	rt := &poolRejectRT{rejects: 1}
	_, err := poolRejectionTransport(rt, clk).RoundTrip(jobCommandReq(t, "http://example"))
	if !IsPoolRejected(err) || rt.calls.Load() != 1 {
		t.Fatalf("err = %v calls = %d, want one rejected attempt", err, rt.calls.Load())
	}
}

// A user's ordinary request rejected locally fails at once (Give_Up, Terminal).
func TestPoolRejectedOrdinaryRequestFailsFast(t *testing.T) {
	rt := &poolRejectRT{rejects: 1}
	r, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://example/v2/process-instances", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	_, err = newTransport(rt).RoundTrip(r)
	if !IsPoolRejected(err) || !IsTerminalError(err) || rt.calls.Load() != 1 {
		t.Fatalf("err = %v calls = %d, want one terminal rejection", err, rt.calls.Load())
	}
}

// hookClock runs after each sleep, to simulate what happens during backoff.
type hookClock struct {
	steppingClock
	after func(ctx context.Context)
}

func (c *hookClock) Sleep(ctx context.Context, d time.Duration) error {
	c.now = c.now.Add(d)
	if c.after != nil {
		c.after(ctx)
	}
	return ctx.Err()
}

// A backoff that wakes past the lease deadline does not send again.
func TestPoolRejectedJobCommandLateWakeNotResent(t *testing.T) {
	clk := &hookClock{steppingClock: steppingClock{now: time.Unix(0, 0)}}
	clk.after = func(context.Context) { clk.now = clk.now.Add(5 * time.Second) }
	rt := &poolRejectRT{rejects: 1}
	r := jobCommandReq(t, "http://example")
	tr := poolRejectionTransport(rt, &clk.steppingClock)
	tr.Clock = clk
	r = r.WithContext(WithJobCommandPolicy(r.Context(), JobCommandPolicy{
		Deadline: clk.now.Add(time.Second), Now: func() time.Time { return clk.now },
	}))
	_, err := tr.RoundTrip(r)
	if !IsPoolRejected(err) || rt.calls.Load() != 1 {
		t.Fatalf("err = %v calls = %d, want no send after a late wake", err, rt.calls.Load())
	}
}

// A newer activation arriving during backoff stops an unfenced command.
func TestPoolRejectedJobCommandSupersededDuringBackoffNotResent(t *testing.T) {
	clk := &hookClock{steppingClock: steppingClock{now: time.Unix(0, 0)}}
	var superseded atomic.Bool
	clk.after = func(context.Context) { superseded.Store(true) }
	rt := &poolRejectRT{rejects: 1}
	r := jobCommandReq(t, "http://example")
	tr := poolRejectionTransport(rt, &clk.steppingClock)
	tr.Clock = clk
	r = r.WithContext(WithJobCommandPolicy(r.Context(), JobCommandPolicy{
		Deadline: clk.now.Add(time.Second), Now: func() time.Time { return clk.now },
		Superseded: superseded.Load,
	}))
	_, err := tr.RoundTrip(r)
	if !IsPoolRejected(err) || rt.calls.Load() != 1 {
		t.Fatalf("err = %v calls = %d, want no send after supersession", err, rt.calls.Load())
	}
}

// Cancellation during the pool-rejection backoff surfaces the context error.
func TestPoolRejectedJobCommandCancelledDuringBackoff(t *testing.T) {
	clk := &hookClock{steppingClock: steppingClock{now: time.Unix(0, 0)}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clk.after = func(context.Context) { cancel() }
	rt := &poolRejectRT{rejects: 1}
	ctx, unknown := WithUnknownOutcomeRecorder(ctx)
	r := jobCommandReq(t, "http://example").WithContext(ctx)
	tr := poolRejectionTransport(rt, &clk.steppingClock)
	tr.Clock = clk
	r = r.WithContext(WithJobCommandPolicy(r.Context(), JobCommandPolicy{
		Deadline: clk.now.Add(time.Second), Now: func() time.Time { return clk.now },
	}))
	_, err := tr.RoundTrip(r)
	if !errors.Is(err, context.Canceled) || IsPoolRejected(err) || rt.calls.Load() != 1 {
		t.Fatalf("err = %v calls = %d, want context.Canceled", err, rt.calls.Load())
	}
	if !IsPreSendError(err) {
		t.Fatalf("err = %v, want a pre-send error (never sent)", err)
	}
	if unknown.Load() || UnknownOutcomeRecorded(r.Context()) {
		t.Fatal("cancelled backoff of an unsent command recorded an unknown outcome")
	}
}
