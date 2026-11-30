package retry

import (
	"context"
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
