package retry

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// A redirect hop of a job command may move it to another host or base path,
// but a hop to another job, another command or off the job-command path is
// refused before anything is sent, by the retry and by the trace layer
// (camunda/orchestration-cluster-api-go#300).
func TestRedirectHopToOtherJobOrRouteIsRefused(t *testing.T) {
	cases := []struct {
		name      string
		method    string
		target    string
		wantRefus bool
	}{
		{"same route, other host", http.MethodPost, "http://y/v2/jobs/5/failure", false},
		{"same route, other base path", http.MethodPost, "http://y/b/v2/jobs/5/failure", false},
		{"other job", http.MethodPost, "http://x/v2/jobs/6/failure", true},
		{"other command", http.MethodPost, "http://x/v2/jobs/5/completion", true},
		{"off the job-command path", http.MethodPost, "http://x/elsewhere", true},
		{"303 to GET of other job", http.MethodGet, "http://x/v2/jobs/6/failure", true},
	}
	for _, tc := range cases {
		for _, layer := range []string{"retry", "trace"} {
			t.Run(tc.name+"/"+layer, func(t *testing.T) {
				var sent atomic.Int32
				base := rtFunc(func(r *http.Request) (*http.Response, error) {
					sent.Add(1)
					return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody, Header: http.Header{}, Request: r}, nil
				})
				ctx := WithCommandTrace(context.Background(), &CommandTrace{Scope: 9})
				first, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://x/v2/jobs/5/failure", strings.NewReader(`{"jobLeaseToken":"A"}`))
				var hop *http.Request
				if tc.method == http.MethodGet {
					hop, _ = http.NewRequestWithContext(ctx, http.MethodGet, tc.target, nil)
				} else {
					hop, _ = http.NewRequestWithContext(ctx, http.MethodPost, tc.target, strings.NewReader(`{"jobLeaseToken":"A"}`))
				}
				var err error
				if layer == "retry" {
					hop.Response = &http.Response{StatusCode: http.StatusTemporaryRedirect, Request: first}
					tr := &Transport{Base: base, Cfg: Config{MaxAttempts: 1}, NonIdempotent: productionIsJobCommand}
					var resp *http.Response
					resp, err = tr.RoundTrip(hop)
					if err == nil {
						finish(resp)
					}
				} else {
					tt := &TraceTransport{Base: base, IsJobCommand: productionIsJobCommand, Scope: 9}
					resp, ferr := tt.RoundTrip(first)
					if ferr != nil {
						t.Fatal(ferr)
					}
					resp.StatusCode = http.StatusTemporaryRedirect
					hop.Response = resp
					sent.Store(0)
					resp, err = tt.RoundTrip(hop)
					if err == nil {
						finish(resp)
					}
				}
				refused := errors.Is(err, ErrTerminalCommandRefused)
				if refused != tc.wantRefus {
					t.Fatalf("refused=%v (err %v), want %v", refused, err, tc.wantRefus)
				}
				if refused && sent.Load() != 0 {
					t.Fatal("a refused hop was sent")
				}
				if refused && !IsPreSendError(err) {
					t.Fatal("a refused hop must classify as not sent")
				}
			})
		}
	}
}

// Unknown-outcome evidence from an earlier hop makes the next hop a resend:
// its 404 (or a fenced 409) means the command already landed, so it settles
// the command instead of failing it.
func TestRedirectHopAfterUnknownOutcomeSettles(t *testing.T) {
	cases := []struct {
		name   string
		body   string
		status int
	}{
		{"unfenced completion, 404", `{}`, http.StatusNotFound},
		{"fenced failure, 404", `{"jobLeaseToken":"A"}`, http.StatusNotFound},
		{"fenced failure, 409", `{"jobLeaseToken":"A"}`, http.StatusConflict},
	}
	for _, tc := range cases {
		for _, traced := range []bool{true, false} {
			t.Run(tc.name, func(t *testing.T) {
				var calls atomic.Int32
				kind := "completion"
				if tc.body != `{}` {
					kind = "failure"
				}
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch n := calls.Add(1); n {
					case 1:
						w.WriteHeader(http.StatusGatewayTimeout)
					case 2:
						w.Header().Set("Location", "/moved/v2/jobs/5/"+kind)
						w.WriteHeader(http.StatusTemporaryRedirect)
					default:
						w.WriteHeader(tc.status)
					}
				}))
				defer srv.Close()
				ctx := context.Background()
				if traced {
					ctx = WithCommandTrace(ctx, &CommandTrace{Scope: 13})
				}
				res := &JobCommandResult{}
				ctx = WithJobCommandPolicy(ctx, JobCommandPolicy{Result: res})
				req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/"+kind, strings.NewReader(tc.body))
				resp, err := redirectClient(13).Do(req)
				if err != nil {
					t.Fatal(err)
				}
				finish(resp)
				if resp.StatusCode != http.StatusNoContent || res.Settled != tc.status {
					t.Fatalf("status %d settled %d, want 204 settled by %d", resp.StatusCode, res.Settled, tc.status)
				}
			})
		}
	}
}

// A 307 whose body is cut short settles the hop's outcome as unknown only
// after the round trip returns (while http.Client drains it). The next hop of
// an unfenced failure must still see that evidence and not resend the command.
func TestTruncatedRedirectBodyBlocksUnfencedHop(t *testing.T) {
	var target atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/jobs/5/failure" {
			w.Header().Set("Location", "/moved/v2/jobs/5/failure")
			w.Header().Set("Content-Length", "100")
			w.WriteHeader(http.StatusTemporaryRedirect)
			_, _ = w.Write([]byte("short"))
			if hj, ok := w.(http.Hijacker); ok {
				c, _, _ := hj.Hijack()
				_ = c.Close()
			}
			return
		}
		target.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	trace := &CommandTrace{Scope: 12}
	res := &JobCommandResult{}
	ctx := WithJobCommandPolicy(WithCommandTrace(context.Background(), trace), JobCommandPolicy{Result: res})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/failure", strings.NewReader(`{}`))
	resp, err := redirectClient(12).Do(req)
	if err == nil {
		finish(resp)
	}
	if n := target.Load(); n != 0 {
		t.Fatalf("redirect target sent %d times after a truncated redirect, want 0", n)
	}
	if !errors.Is(err, ErrTerminalCommandRefused) {
		t.Fatalf("err %v, want a refusal", err)
	}
	if _, ok := trace.PossiblyApplied("5"); !ok {
		t.Fatal("trace lost the unknown outcome")
	}
}

// A 301/302/303 turns the POST into a GET on the same route. That hop resends
// no command, so its 404 must never settle the command as landed.
func TestRedirectHopAsGetNeverSettles(t *testing.T) {
	for _, code := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther} {
		for _, traced := range []bool{true, false} {
			t.Run(http.StatusText(code), func(t *testing.T) {
				var calls atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch n := calls.Add(1); n {
					case 1:
						w.WriteHeader(http.StatusGatewayTimeout)
					case 2:
						w.Header().Set("Location", "/moved/v2/jobs/5/completion")
						w.WriteHeader(code)
					default:
						w.WriteHeader(http.StatusNotFound)
					}
				}))
				defer srv.Close()
				ctx := context.Background()
				if traced {
					ctx = WithCommandTrace(ctx, &CommandTrace{Scope: 13})
				}
				res := &JobCommandResult{}
				ctx = WithJobCommandPolicy(ctx, JobCommandPolicy{Result: res})
				req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/completion", strings.NewReader(`{}`))
				resp, err := redirectClient(13).Do(req)
				if err == nil {
					finish(resp)
					if resp.StatusCode == http.StatusNoContent {
						t.Fatal("GET hop's 404 settled the command as 204")
					}
				}
				if res.Settled != 0 {
					t.Fatalf("settled by %d, want unsettled", res.Settled)
				}
			})
		}
	}
}
