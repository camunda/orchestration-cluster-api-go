package retry

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Every hop of a redirect chain is checked against the command's activation:
// a hop whose body names another lease token (or drops the token of a fenced
// command) is refused before anything is sent, with or without a trace.
func TestRedirectHopLeaseTokenCheckedOnEveryHop(t *testing.T) {
	cases := []struct {
		name      string
		original  string
		hop       *string // nil: no body
		wantRefus bool
	}{
		{"same token", `{"jobLeaseToken":"A"}`, ptr(`{"jobLeaseToken":"A"}`), false},
		{"newer token", `{"jobLeaseToken":"A"}`, ptr(`{"jobLeaseToken":"B"}`), true},
		{"fenced becomes unfenced", `{"jobLeaseToken":"A"}`, ptr(`{}`), true},
		{"unfenced becomes fenced", `{}`, ptr(`{"jobLeaseToken":"B"}`), true},
		{"unfenced stays unfenced", `{}`, ptr(`{}`), false},
		{"no body (303 to GET)", `{"jobLeaseToken":"A"}`, nil, false},
	}
	for _, tc := range cases {
		for _, layer := range []string{"retry", "trace"} {
			t.Run(tc.name+"/"+layer, func(t *testing.T) {
				var sent atomic.Int32
				base := rtFunc(func(r *http.Request) (*http.Response, error) {
					sent.Add(1)
					return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody, Header: http.Header{}, Request: r}, nil
				})
				trace := &CommandTrace{Scope: 9}
				ctx := WithCommandTrace(context.Background(), trace)
				first, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://x/v2/jobs/5/failure", strings.NewReader(tc.original))
				var hop *http.Request
				if tc.hop == nil {
					hop, _ = http.NewRequestWithContext(ctx, http.MethodGet, "http://y/v2/jobs/5/failure", nil)
				} else {
					hop, _ = http.NewRequestWithContext(ctx, http.MethodPost, "http://y/v2/jobs/5/failure", strings.NewReader(*tc.hop))
				}
				var err error
				if layer == "retry" {
					hop.Response = &http.Response{StatusCode: http.StatusTemporaryRedirect, Request: first}
					tr := &Transport{Base: base, Cfg: Config{MaxAttempts: 1}, NonIdempotent: productionIsJobCommand}
					_, err = tr.RoundTrip(hop)
				} else {
					tt := &TraceTransport{Base: base, IsJobCommand: productionIsJobCommand, Scope: 9}
					// Send the first hop through the trace so the hop has an invocation to continue.
					resp, ferr := tt.RoundTrip(first)
					if ferr != nil {
						t.Fatal(ferr)
					}
					resp.StatusCode = http.StatusTemporaryRedirect
					hop.Response = resp
					sent.Store(0)
					_, err = tt.RoundTrip(hop)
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

func ptr(s string) *string { return &s }

// An unknown outcome on an earlier hop is kept across the chain: a later hop
// of an unfenced failure is a resend after an unknown outcome, so it is not
// sent once a newer activation is known, with or without a trace.
func TestRedirectChainKeepsUnknownEvidence(t *testing.T) {
	cases := []struct {
		name       string
		superseded bool
		wantTarget int32
	}{
		{"newer activation known: hop refused", true, 0},
		{"same activation within lease: hop sent", false, 1},
	}
	for _, tc := range cases {
		for _, traced := range []bool{true, false} {
			t.Run(tc.name, func(t *testing.T) {
				var calls, target atomic.Int32
				var superseded atomic.Bool
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/v2/jobs/5/failure" {
						if calls.Add(1) == 1 {
							w.WriteHeader(http.StatusGatewayTimeout)
							return
						}
						superseded.Store(tc.superseded)
						w.Header().Set("Location", "/moved/v2/jobs/5/failure")
						w.WriteHeader(http.StatusTemporaryRedirect)
						return
					}
					target.Add(1)
					w.WriteHeader(http.StatusBadRequest)
				}))
				defer srv.Close()
				ctx := context.Background()
				trace := &CommandTrace{Scope: 11}
				if traced {
					ctx = WithCommandTrace(ctx, trace)
				}
				res := &JobCommandResult{}
				ctx = WithJobCommandPolicy(ctx, JobCommandPolicy{UnfencedWithinLease: true,
					Deadline: time.Now().Add(time.Hour), Now: time.Now, Superseded: superseded.Load, Result: res})
				req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/failure", strings.NewReader(`{}`))
				resp, err := redirectClient(11).Do(req)
				if err == nil {
					finish(resp)
				}
				if n := target.Load(); n != tc.wantTarget {
					t.Fatalf("redirect target sent %d times, want %d", n, tc.wantTarget)
				}
				if tc.superseded && !errors.Is(err, ErrTerminalCommandRefused) {
					t.Fatalf("err %v, want a refusal", err)
				}
				if !res.Unknown {
					t.Fatal("the earlier hop's unknown outcome was lost")
				}
				if traced {
					if _, ok := trace.PossiblyApplied("5"); !ok {
						t.Fatal("trace lost the unknown outcome of the chain")
					}
					if trace.Len() != 1 {
						t.Fatalf("chain recorded as %d commands, want 1", trace.Len())
					}
				}
			})
		}
	}
}

// Each unknown outcome in a shared trace is reported exactly once, whichever
// SDK client (scope) sent it: the worker's drain sees commands of other
// clients, and a helper's ClaimLog on another client's command suppresses the
// drain's warning for it.
func TestUnknownOutcomeReportedOnceAcrossClients(t *testing.T) {
	cases := []struct {
		name       string
		scope      uint64
		helperLogs bool
		wantDrain  int
	}{
		{"default client, unlogged", 1, false, 1},
		{"custom client (other scope), unlogged", 2, false, 1},
		{"custom client (unknown scope), unlogged", 0, false, 1},
		{"default client, helper logged", 1, true, 0},
		{"custom client (other scope), helper logged", 2, true, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			trace := &CommandTrace{Scope: 1}
			cmdErr := errors.New("504")
			trace.record(TracedCommand{JobKey: "5", Kind: "completion", Failed: true, err: cmdErr,
				Result: JobCommandResult{Attempts: 1, Unknown: true}, scope: tc.scope})
			if tc.helperLogs && !trace.ClaimLog("5", cmdErr) {
				t.Fatal("helper could not claim its own command's log")
			}
			if tc.helperLogs && trace.ClaimLog("5", cmdErr) {
				t.Fatal("log claimed twice")
			}
			n := 0
			for {
				if _, ok := trace.ClaimAnyUnloggedUnknown(); !ok {
					break
				}
				n++
			}
			if n != tc.wantDrain {
				t.Fatalf("drained %d warnings, want %d", n, tc.wantDrain)
			}
		})
	}
}

// A redirect of an unfenced fail/error that arrives after the job was
// re-activated (or after the lease cutoff) is never followed: each hop
// re-checks the activation and the cutoff before it is sent, even when the
// earlier hop's outcome was known (camunda/orchestration-cluster-api-go#279).
func TestRedirectHopAfterReactivationNotSent(t *testing.T) {
	cases := []struct {
		name       string
		reactivate bool
		pastLease  bool
		wantTarget int32
	}{
		{"307 after re-activation", true, false, 0},
		{"307 after lease cutoff", false, true, 0},
		{"307 within lease, same activation", false, false, 1},
	}
	for _, tc := range cases {
		for _, traced := range []bool{true, false} {
			t.Run(tc.name, func(t *testing.T) {
				var target atomic.Int32
				var superseded, expired atomic.Bool
				deadline := time.Now().Add(time.Hour)
				now := func() time.Time {
					if expired.Load() {
						return deadline
					}
					return time.Now()
				}
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/v2/jobs/5/failure" {
						superseded.Store(tc.reactivate)
						expired.Store(tc.pastLease)
						w.Header().Set("Location", "/moved/v2/jobs/5/failure")
						w.WriteHeader(http.StatusTemporaryRedirect)
						return
					}
					target.Add(1)
					w.WriteHeader(http.StatusNoContent)
				}))
				defer srv.Close()
				ctx := context.Background()
				if traced {
					ctx = WithCommandTrace(ctx, &CommandTrace{Scope: 11})
				}
				ctx = WithJobCommandPolicy(ctx, JobCommandPolicy{UnfencedWithinLease: true,
					Deadline: deadline, Now: now, Superseded: superseded.Load, Result: &JobCommandResult{}})
				req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/failure", strings.NewReader(`{}`))
				resp, err := redirectClient(11).Do(req)
				if err == nil {
					finish(resp)
				}
				if n := target.Load(); n != tc.wantTarget {
					t.Fatalf("redirect target sent %d times, want %d", n, tc.wantTarget)
				}
				if tc.wantTarget == 0 && !errors.Is(err, ErrTerminalCommandRefused) {
					t.Fatalf("err %v, want a refusal", err)
				}
				if tc.wantTarget == 1 && err != nil {
					t.Fatalf("unexpected err %v", err)
				}
			})
		}
	}
}
