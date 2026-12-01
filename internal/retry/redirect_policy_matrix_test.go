package retry

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// policyMatrixClient builds the client of one matrix row: the SDK chain
// (retry layer below the trace, MaxAttempts attempts) or a WithHTTPClient
// custom client (no retry layer, NoRetry trace). settled counts the retry
// layer's settlement callbacks.
func policyMatrixClient(custom bool, attempts int, scope uint64, settled *atomic.Int32) *http.Client {
	if custom {
		return customClient(scope)
	}
	rt := &Transport{
		Base:          http.DefaultTransport,
		Cfg:           Config{MaxAttempts: attempts, BaseDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond},
		Clock:         instantClock{},
		Random:        fixedRandom(0.5),
		NonIdempotent: productionIsJobCommand,
		OnSettled:     func(*http.Request, int, int) { settled.Add(1) },
	}
	return &http.Client{Transport: &IdentityTransport{Base: &TraceTransport{Base: rt, IsJobCommand: productionIsJobCommand, Scope: scope}}}
}

// One redirect policy and one trace across SDK retries and custom clients
// (camunda/orchestration-cluster-api-go#303): retry on/off x default/custom
// client x redirect code x what the redirect target answers. Every hop lands
// in one CommandTrace entry, an unknown outcome on any hop is kept, a resend
// after an unknown outcome answered 404/409 is settled exactly once, and the
// activation's reservation is released exactly once (none left in flight).
func TestRedirectPolicyMatrix(t *testing.T) {
	type scenario struct {
		name string
		// truncated cuts the redirect body short (unknown outcome).
		truncated bool
		// target is the status the redirect target answers.
		target int
		body   string
	}
	scenarios := []scenario{
		{"clean/204", false, http.StatusNoContent, `{}`},
		{"clean/502", false, http.StatusBadGateway, `{}`},
		{"clean/404", false, http.StatusNotFound, `{}`},
		{"truncated/204", true, http.StatusNoContent, `{}`},
		{"truncated/404", true, http.StatusNotFound, `{}`},
		{"truncated/fenced-409", true, http.StatusConflict, `{"jobLeaseToken":"A"}`},
		{"truncated/502", true, http.StatusBadGateway, `{}`},
	}
	for _, custom := range []bool{false, true} {
		for _, attempts := range []int{1, 3} {
			if custom && attempts > 1 {
				continue // a custom client has no SDK retry layer
			}
			for _, code := range []int{301, 302, 303, 307, 308} {
				for _, sc := range scenarios {
					name := fmt.Sprintf("custom=%v/attempts=%d/%d/%s", custom, attempts, code, sc.name)
					t.Run(name, func(t *testing.T) {
						runRedirectPolicyCase(t, custom, attempts, code, sc.truncated, sc.target, sc.body)
					})
				}
			}
		}
	}
}

func runRedirectPolicyCase(t *testing.T, custom bool, attempts, code int, truncated bool, target int, body string) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.URL.Path == "/v2/jobs/5/completion" {
			w.Header().Set("Location", "/moved/v2/jobs/5/completion")
			if truncated {
				w.Header().Set("Content-Length", "100")
				w.WriteHeader(code)
				_, _ = w.Write([]byte("short"))
				if hj, ok := w.(http.Hijacker); ok {
					c, _, _ := hj.Hijack()
					_ = c.Close()
				}
				return
			}
			w.WriteHeader(code)
			return
		}
		hits.Add(1)
		w.WriteHeader(target)
	}))
	defer srv.Close()
	scope := NewScope()
	tr := &CommandTrace{Scope: scope}
	ctx := WithCommandTrace(context.Background(), tr)
	var settledCalls atomic.Int32
	hc := policyMatrixClient(custom, attempts, scope, &settledCalls)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/completion", strings.NewReader(body))
	resp, err := hc.Do(req)
	status := 0
	if err == nil {
		status = resp.StatusCode
		finish(resp)
	}

	tr.mu.Lock()
	cmds := append([]TracedCommand(nil), tr.commands...)
	inFlight := len(tr.inFlight)
	tr.mu.Unlock()
	if len(cmds) != 1 {
		t.Fatalf("recorded %d commands, want 1 (err %v)", len(cmds), err)
	}
	c := cmds[0]
	if c.JobKey != "5" || c.Kind != "completion" {
		t.Fatalf("recorded %s/%s, want the original command 5/completion", c.JobKey, c.Kind)
	}
	if inFlight != 0 {
		t.Fatalf("%d reservations still in flight", inFlight)
	}
	if n := settledCalls.Load(); n > 1 {
		t.Fatalf("settled %d times, want at most once", n)
	}
	// A 301/302/303 turns the hop into a GET: it sends no command, so a
	// 404/409 there is no evidence the command landed and never settles it.
	resend := truncated && (code == http.StatusTemporaryRedirect || code == http.StatusPermanentRedirect)
	settles := resend && (target == http.StatusNotFound || target == http.StatusConflict)
	switch {
	case settles:
		if err != nil || status != http.StatusNoContent || c.Result.Settled != target {
			t.Fatalf("err %v status %d settled %d, want settled by %d", err, status, c.Result.Settled, target)
		}
		if !custom && settledCalls.Load() != 1 {
			t.Fatalf("retry layer settled %d times, want 1", settledCalls.Load())
		}
	case c.Result.Settled != 0:
		t.Fatalf("settled by %d, want no settlement", c.Result.Settled)
	}
	if truncated && c.Outcome() != OutcomeUnknown && c.Outcome() != OutcomeApplied {
		t.Fatalf("outcome %v after a truncated redirect, want unknown or applied", c.Outcome())
	}
	if target == http.StatusBadGateway {
		if c.Outcome() != OutcomeUnknown {
			t.Fatalf("outcome %v after a 502 hop, want unknown", c.Outcome())
		}
	}
	if c.Result.Attempts < 2 {
		t.Fatalf("attempts %d, want every hop counted (>= 2)", c.Result.Attempts)
	}
	// Whatever happened, the outcome decides whether a second terminal
	// command on the activation is refused.
	req2, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/failure", strings.NewReader(`{}`))
	resp2, err2 := hc.Do(req2)
	if err2 == nil {
		finish(resp2)
	}
	refused := err2 != nil && strings.Contains(err2.Error(), ErrTerminalCommandRefused.Error())
	if want := c.possiblyApplied(); refused != want {
		t.Fatalf("second command refused=%v, want %v (outcome %v, err %v)", refused, want, c.Outcome(), err2)
	}
}

// Retries within one redirect hop: the target answers 502 and then 404 (or a
// fenced 409). Only a hop that resends the command (307/308 keep the POST)
// may settle on the retry; a 301/302/303 GET retry sends no command, so its
// 404/409 must not turn the unknown outcome into applied.
func TestRedirectHopRetrySettlesOnlyResentCommand(t *testing.T) {
	for _, code := range []int{301, 302, 303, 307, 308} {
		for _, final := range []int{http.StatusNotFound, http.StatusConflict} {
			t.Run(fmt.Sprintf("%d/502-then-%d", code, final), func(t *testing.T) {
				var hits atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.Copy(io.Discard, r.Body)
					if r.URL.Path == "/v2/jobs/5/completion" {
						w.Header().Set("Location", "/moved/v2/jobs/5/completion")
						w.WriteHeader(code)
						return
					}
					if hits.Add(1) == 1 {
						w.WriteHeader(http.StatusBadGateway)
						return
					}
					w.WriteHeader(final)
				}))
				defer srv.Close()
				scope := NewScope()
				tr := &CommandTrace{Scope: scope}
				ctx := WithCommandTrace(context.Background(), tr)
				var settled atomic.Int32
				hc := policyMatrixClient(false, 3, scope, &settled)
				req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/completion", strings.NewReader(`{"jobLeaseToken":"A"}`))
				resp, err := hc.Do(req)
				if err != nil {
					t.Fatalf("do: %v", err)
				}
				status := resp.StatusCode
				finish(resp)
				tr.mu.Lock()
				c := tr.commands[0]
				tr.mu.Unlock()
				resends := code == http.StatusTemporaryRedirect || code == http.StatusPermanentRedirect
				if resends {
					if status != http.StatusNoContent || c.Result.Settled != final || settled.Load() != 1 {
						t.Fatalf("status %d settled %d calls %d, want settled by %d", status, c.Result.Settled, settled.Load(), final)
					}
					return
				}
				if status != final || c.Result.Settled != 0 || settled.Load() != 0 {
					t.Fatalf("status %d settled %d calls %d, want the GET's %d unsettled", status, c.Result.Settled, settled.Load(), final)
				}
				if c.Outcome() != OutcomeUnknown {
					t.Fatalf("outcome %v, want unknown after a 502 hop", c.Outcome())
				}
			})
		}
	}
}
