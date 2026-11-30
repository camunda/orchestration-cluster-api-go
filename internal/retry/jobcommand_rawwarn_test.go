package retry

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
)

// warnCounter records every unknown-outcome warning a trace emits, through
// either hook.
type warnCounter struct {
	mu sync.Mutex
	n  int
}

func (w *warnCounter) hook(TracedCommand) { w.mu.Lock(); w.n++; w.mu.Unlock() }
func (w *warnCounter) count() int         { w.mu.Lock(); defer w.mu.Unlock(); return w.n }

func watchedTrace(w *warnCounter) *CommandTrace {
	t := &CommandTrace{}
	t.OnLateUnknown(w.hook)
	t.OnRawUnknown(w.hook)
	return t
}

// A raw job command with an unknown outcome is warned about exactly once, when
// its outcome becomes unknown, whatever the observing handlers do: here none
// of them ever returns (a slow or blocked handler never seals its job), and
// none of the warnings may wait for them.
func TestRawUnknownOutcomeWarnedOnceWhileObserversBlocked(t *testing.T) {
	for _, n := range []int{1, 2, 3} {
		t.Run(strings.Repeat("o", n), func(t *testing.T) {
			w := &warnCounter{}
			var trs []*CommandTrace
			for i := 0; i < n; i++ {
				trs = append(trs, watchedTrace(w))
			}
			tr := strictTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusGatewayTimeout, Body: http.NoBody, Request: r}, nil
			}))
			tr.Cfg.MaxAttempts = 1
			tr.TraceLookup = func(string) ([]*CommandTrace, func() []*CommandTrace) {
				return trs, func() []*CommandTrace { return nil }
			}
			resp, err := tr.RoundTrip(keyedReq(t, context.Background(), "1"))
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if got := w.count(); got != 1 {
				t.Fatalf("warnings before any observer returned = %d, want 1", got)
			}
			// Handlers returning later, in any order, add no second warning.
			for i := len(trs) - 1; i >= 0; i-- {
				_ = trs[i].Seal("1")
				if _, ok := trs[i].ClaimUnloggedUnknown("1"); ok {
					t.Fatalf("observer %d could claim the already-emitted warning", i)
				}
			}
			if got := w.count(); got != 1 {
				t.Fatalf("warnings = %d, want 1", got)
			}
		})
	}
}

// A truncated success body makes a raw command's outcome unknown when the read
// fails: the warning is emitted then, once, while every observer still runs.
func TestRawTruncatedSuccessWarnedOnceWhileObserversBlocked(t *testing.T) {
	w := &warnCounter{}
	trs := []*CommandTrace{watchedTrace(w), watchedTrace(w)}
	tr := strictTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		body := &errAfter{r: strings.NewReader(`{"ok"`), err: io.ErrUnexpectedEOF}
		return &http.Response{StatusCode: http.StatusNoContent, Body: io.NopCloser(body), Request: r}, nil
	}))
	tr.Cfg.MaxAttempts = 1
	tr.TraceLookup = func(string) ([]*CommandTrace, func() []*CommandTrace) {
		return trs, func() []*CommandTrace { return nil }
	}
	resp, err := tr.RoundTrip(keyedReq(t, context.Background(), "1"))
	if err != nil {
		t.Fatal(err)
	}
	if got := w.count(); got != 0 {
		t.Fatalf("warned before the outcome was unknown: %d", got)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if got := w.count(); got != 1 {
		t.Fatalf("warnings after the failed read = %d, want 1", got)
	}
	for _, o := range trs {
		_ = o.Seal("1")
		if _, ok := o.ClaimUnloggedUnknown("1"); ok {
			t.Fatal("an observer could claim the already-emitted warning")
		}
	}
	if got := w.count(); got != 1 {
		t.Fatalf("warnings = %d, want 1", got)
	}
}

// A raw job command's definite failure (a 400, an exhausted 429/503) emits no
// unknown-outcome warning and stays unlogged, so the worker's normal error
// logging reports it instead of treating it as already logged.
func TestRawDefiniteFailureLeftForNormalLogging(t *testing.T) {
	for _, status := range []int{http.StatusBadRequest, http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			w := &warnCounter{}
			tr0 := watchedTrace(w)
			tr := strictTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(`{"e":1}`)), Request: r}, nil
			}))
			tr.Cfg.MaxAttempts = 1
			tr.TraceLookup = func(string) ([]*CommandTrace, func() []*CommandTrace) {
				return []*CommandTrace{tr0}, func() []*CommandTrace { return nil }
			}
			resp, err := tr.RoundTrip(keyedReq(t, context.Background(), "1"))
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if got := w.count(); got != 0 {
				t.Fatalf("warnings = %d, want 0", got)
			}
			c, ok := tr0.FailedWithBody("1", []byte(`{"e":1}`))
			if !ok {
				t.Fatal("definite failure not recorded")
			}
			if c.Logged {
				t.Fatal("definite raw failure marked as logged; the worker would not report it")
			}
		})
	}
}

// A raw definite failure seen by overlapping observers stays claimable in
// each of them, so the worker whose activation returns the error logs it.
func TestRawDefiniteFailureClaimableByEveryObserver(t *testing.T) {
	w := &warnCounter{}
	trs := []*CommandTrace{watchedTrace(w), watchedTrace(w)}
	tr := strictTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusBadRequest, Body: io.NopCloser(strings.NewReader(`{"e":1}`)), Request: r}, nil
	}))
	tr.Cfg.MaxAttempts = 1
	tr.TraceLookup = func(string) ([]*CommandTrace, func() []*CommandTrace) {
		return trs, func() []*CommandTrace { return nil }
	}
	resp, err := tr.RoundTrip(keyedReq(t, context.Background(), "1"))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	for i, o := range trs {
		c, ok := o.FailedWithBody("1", []byte(`{"e":1}`))
		if !ok {
			t.Fatalf("observer %d did not record the failure", i)
		}
		if c.Logged {
			t.Fatalf("observer %d sees the definite failure as already logged", i)
		}
	}
	if got := w.count(); got != 0 {
		t.Fatalf("warnings = %d, want 0", got)
	}
}

// stallBody blocks reads until release is closed.
type stallBody struct{ release chan struct{} }

func (b *stallBody) Read([]byte) (int, error) { <-b.release; return 0, io.EOF }
func (b *stallBody) Close() error             { return nil }

// A raw command sent with no handler running, whose error status arrives while
// an activation registers, warns that late observer as soon as the headers
// establish the unknown outcome, even while the body stalls; an activation
// registering during the body read still records the command, once.
func TestRawUnknownWarnsLateObserverAtHeaders(t *testing.T) {
	for _, status := range []int{http.StatusInternalServerError, http.StatusGatewayTimeout, http.StatusHTTPVersionNotSupported} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			w := &warnCounter{}
			lateTr := watchedTrace(w)
			bodyTr := watchedTrace(w)
			release := make(chan struct{})
			lookups := 0
			tr := strictTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: status, Body: &stallBody{release: release}, Request: r}, nil
			}))
			tr.Cfg.MaxAttempts = 1
			tr.TraceLookup = func(string) ([]*CommandTrace, func() []*CommandTrace) {
				lookups++
				switch lookups {
				case 1:
					lateTr.Observe("1")
					return nil, func() []*CommandTrace { return []*CommandTrace{lateTr} }
				default:
					// Registered in both windows, plus one new activation.
					lateTr.Observe("1")
					bodyTr.Observe("1")
					return []*CommandTrace{lateTr}, func() []*CommandTrace { return []*CommandTrace{lateTr, bodyTr} }
				}
			}
			resp, err := tr.RoundTrip(keyedReq(t, context.Background(), "1"))
			if err != nil {
				t.Fatal(err)
			}
			if got := w.count(); got != 1 {
				t.Fatalf("warnings with the body stalled = %d, want 1", got)
			}
			if lateTr.Seal("1") {
				t.Fatal("late observer may send its own command after an unknown outcome")
			}
			close(release)
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if got := w.count(); got != 1 {
				t.Fatalf("warnings = %d, want 1", got)
			}
			if _, ok := bodyTr.PossiblyApplied("1"); !ok {
				t.Fatal("activation registered during the body read did not record the command")
			}
			lateTr.mu.Lock()
			n, inflight := len(lateTr.commands), lateTr.inFlight["1"]
			lateTr.mu.Unlock()
			if n != 1 || inflight != 0 {
				t.Fatalf("late observer recorded %d commands, in flight %d; want 1, 0", n, inflight)
			}
		})
	}
}

// An error the SDK maps from a raw command's response reaches every observer
// trace, so each recognises it as the command's error (and the already-emitted
// shared warning is not repeated as an unlogged failure).
func TestRawMappedErrorAttachedToEveryObserver(t *testing.T) {
	w := &warnCounter{}
	trs := []*CommandTrace{watchedTrace(w), watchedTrace(w)}
	tr := strictTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusGatewayTimeout, Body: io.NopCloser(strings.NewReader(`{}`)), Request: r}, nil
	}))
	tr.Cfg.MaxAttempts = 1
	tr.TraceLookup = func(string) ([]*CommandTrace, func() []*CommandTrace) {
		return trs, func() []*CommandTrace { return nil }
	}
	resp, err := tr.RoundTrip(keyedReq(t, context.Background(), "1"))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	mapped := errors.New("mapped 504")
	AttachResponseError(resp, mapped)
	for i, o := range trs {
		c, ok := o.FailedWith("1", mapped)
		if !ok {
			t.Fatalf("observer %d does not recognise the mapped error", i)
		}
		if !c.Logged {
			t.Fatalf("observer %d sees the warned command as unlogged", i)
		}
		if o.ClaimLog("1", mapped) {
			t.Fatalf("observer %d could log the already-warned command again", i)
		}
	}
	if got := w.count(); got != 1 {
		t.Fatalf("warnings = %d, want 1", got)
	}
}
