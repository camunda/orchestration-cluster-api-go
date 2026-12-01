package retry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
)

func TestClassify(t *testing.T) {
	sent := errors.New("connection reset after send")
	for _, tc := range []struct {
		name string
		e    Evidence
		want Outcome
	}{
		{"204", Evidence{Status: 204}, OutcomeApplied},
		{"200", Evidence{Status: 200}, OutcomeApplied},
		{"2xx body read failure", Evidence{Status: 204, BodyErr: io.ErrUnexpectedEOF}, OutcomeUnknown},
		{"2xx size limit", Evidence{Status: 200, BodyErr: ErrResponseTooLarge}, OutcomeUnknown},
		{"429", Evidence{Status: 429}, OutcomeNotApplied},
		{"503", Evidence{Status: 503}, OutcomeNotApplied},
		{"429 size limit", Evidence{Status: 429, BodyErr: ErrResponseTooLarge}, OutcomeUnknown},
		{"503 body read failure", Evidence{Status: 503, BodyErr: io.ErrUnexpectedEOF}, OutcomeUnknown},
		{"400", Evidence{Status: 400}, OutcomeRejected},
		{"404", Evidence{Status: 404}, OutcomeRejected},
		{"409", Evidence{Status: 409}, OutcomeRejected},
		{"400 size limit", Evidence{Status: 400, BodyErr: ErrResponseTooLarge}, OutcomeUnknown},
		{"500", Evidence{Status: 500}, OutcomeUnknown},
		{"502", Evidence{Status: 502}, OutcomeUnknown},
		{"504", Evidence{Status: 504}, OutcomeUnknown},
		{"post-send transport error", Evidence{Err: sent}, OutcomeUnknown},
		{"pre-send transport error", Evidence{Err: MarkPreSend(errors.New("dial refused"))}, OutcomeNotApplied},
		{"no evidence", Evidence{}, OutcomeUnknown},
	} {
		if got := Classify(tc.e); got != tc.want {
			t.Errorf("%s: Classify = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestReadLimitedReportsSizeLimit(t *testing.T) {
	data, err := readLimited(strings.NewReader("abcdef"), 4)
	if !errors.Is(err, ErrResponseTooLarge) || string(data) != "abcd" {
		t.Fatalf("over limit: data %q err %v", data, err)
	}
	data, err = readLimited(strings.NewReader("abcd"), 4)
	if err != nil || string(data) != "abcd" {
		t.Fatalf("at limit: data %q err %v", data, err)
	}
}

// A not-applied status whose body exceeds the buffer limit was not read in
// full: the outcome is unknown, so an unfenced failJob is not retried and the
// size-limit error survives on the retained body.
func TestJobCommandOversizedBodyIsUnknown(t *testing.T) {
	calls := 0
	big := bytes.Repeat([]byte("x"), maxBodySniff+1)
	rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: 503, Body: io.NopCloser(bytes.NewReader(big)), Header: http.Header{}, Request: req}, nil
	})
	res := &JobCommandResult{}
	ctx := WithJobCommandPolicy(context.Background(), JobCommandPolicy{Result: res})
	resp, err := strictTransport(rt).RoundTrip(jobCmd(t, "failure", `{"retries":1}`, ctx))
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || !res.Unknown {
		t.Fatalf("calls = %d unknown = %v, want 1 attempt with an unknown outcome", calls, res.Unknown)
	}
	if _, rerr := io.ReadAll(resp.Body); !errors.Is(rerr, ErrResponseTooLarge) {
		t.Fatalf("size-limit error lost: %v", rerr)
	}
}

// outcomeCase is one outcome class, produced by a stub base transport.
type outcomeCase struct {
	name string
	want Outcome
	rt   func(*http.Request) (*http.Response, error)
}

func respond(status int, body io.Reader) func(*http.Request) (*http.Response, error) {
	return func(req *http.Request) (*http.Response, error) {
		rc := io.NopCloser(body)
		if body == nil {
			rc = http.NoBody
		}
		return &http.Response{StatusCode: status, Body: rc, Header: http.Header{}, Request: req}, nil
	}
}

func outcomeCases() []outcomeCase {
	return []outcomeCase{
		{"applied", OutcomeApplied, respond(204, nil)},
		{"not applied 503", OutcomeNotApplied, respond(503, nil)},
		{"not applied pre-send", OutcomeNotApplied, func(*http.Request) (*http.Response, error) {
			return nil, MarkPreSend(errors.New("dial refused"))
		}},
		{"unknown 504", OutcomeUnknown, respond(504, nil)},
		{"unknown transport", OutcomeUnknown, func(*http.Request) (*http.Response, error) {
			return nil, errors.New("reset after send")
		}},
		{"unknown truncated body", OutcomeUnknown, func(req *http.Request) (*http.Response, error) {
			return respond(400, io.MultiReader(strings.NewReader("{"), errReader{io.ErrUnexpectedEOF}))(req)
		}},
		{"rejected 400", OutcomeRejected, respond(400, strings.NewReader(`{"title":"bad"}`))},
	}
}

func leasedCmd(t *testing.T, ctx context.Context, key, token string) *http.Request {
	t.Helper()
	body := `{}`
	if token != "" {
		body = fmt.Sprintf(`{"jobLeaseToken":%q}`, token)
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://x/v2/jobs/"+key+"/completion", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func finish(resp *http.Response) {
	if resp != nil && resp.Body != nil {
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
	}
}

// Every outcome class times overlapping activations (#279): a command on one
// activation never blocks another job, another activation (lease token) of the
// same job, or the same job key on another cluster, while a second command on
// the same activation is refused exactly when the first may have been applied.
// Run with -race.
func TestOutcomeClassesTimesOverlappingActivations(t *testing.T) {
	isCmd := func(*http.Request) bool { return true }
	for _, oc := range outcomeCases() {
		t.Run(oc.name, func(t *testing.T) {
			scopeA, scopeB := NewScope(), NewScope()
			trace := &CommandTrace{Scope: scopeA}
			ctx := WithCommandTrace(context.Background(), trace)
			gate := make(chan struct{})
			ok := roundTripFunc(func(req *http.Request) (*http.Response, error) { return respond(204, nil)(req) })
			gated := roundTripFunc(func(req *http.Request) (*http.Response, error) {
				<-gate
				return oc.rt(req)
			})
			clusterA := &TraceTransport{Base: gated, IsJobCommand: isCmd, Scope: scopeA}
			clusterAok := &TraceTransport{Base: ok, IsJobCommand: isCmd, Scope: scopeA}
			clusterB := &TraceTransport{Base: ok, IsJobCommand: isCmd, Scope: scopeB}

			// The first activation's command is in flight while the others run.
			first := make(chan struct{})
			go func() {
				defer close(first)
				resp, _ := clusterA.RoundTrip(leasedCmd(t, ctx, "1", "act-1"))
				finish(resp)
			}()
			waitInFlight(t, trace, 1)

			var wg sync.WaitGroup
			for _, o := range []struct {
				name string
				tt   *TraceTransport
				key  string
				tok  string
			}{
				{"other job", clusterAok, "2", "act-9"},
				{"other activation", clusterAok, "1", "act-2"},
				{"other cluster", clusterB, "1", "act-1"},
			} {
				wg.Add(1)
				go func() {
					defer wg.Done()
					resp, err := o.tt.RoundTrip(leasedCmd(t, ctx, o.key, o.tok))
					if err != nil {
						t.Errorf("%s: blocked by an overlapping activation: %v", o.name, err)
					}
					finish(resp)
				}()
			}
			wg.Wait()
			// The same activation is refused while its command is in flight.
			if _, err := clusterAok.RoundTrip(leasedCmd(t, ctx, "1", "act-1")); !errors.Is(err, ErrTerminalCommandRefused) {
				t.Errorf("same activation admitted while in flight: %v", err)
			}
			close(gate)
			<-first

			var got Outcome
			for _, c := range trace.commands {
				if c.JobKey == "1" && c.token == "act-1" && c.scope == scopeA {
					got = c.Outcome()
				}
			}
			if got != oc.want {
				t.Errorf("recorded outcome = %v, want %v", got, oc.want)
			}
			_, err := clusterAok.RoundTrip(leasedCmd(t, ctx, "1", "act-1"))
			refused := errors.Is(err, ErrTerminalCommandRefused)
			wantRefused := oc.want == OutcomeApplied || oc.want == OutcomeUnknown
			if refused != wantRefused {
				t.Errorf("second command on the activation: refused = %v, want %v", refused, wantRefused)
			}
			// The worker's view is scoped to its own cluster: the other
			// cluster's applied command for job 1 does not count.
			_, applied := trace.PossiblyApplied("1")
			if wantApplied := wantRefused || !refused; applied != wantApplied {
				t.Errorf("PossiblyApplied = %v, want %v", applied, wantApplied)
			}
			// Each unknown outcome yields exactly one warning claim.
			claims := 0
			var cw sync.WaitGroup
			var mu sync.Mutex
			for range 8 {
				cw.Add(1)
				go func() {
					defer cw.Done()
					if _, ok := trace.ClaimUnloggedUnknown("1"); ok {
						mu.Lock()
						claims++
						mu.Unlock()
					}
				}()
			}
			cw.Wait()
			wantClaims := 0
			if oc.want == OutcomeUnknown {
				wantClaims = 1
			}
			if claims != wantClaims {
				t.Errorf("unknown-outcome warning claims = %d, want %d", claims, wantClaims)
			}
		})
	}
}

func waitInFlight(t *testing.T, tr *CommandTrace, n int) {
	t.Helper()
	for range 10000 {
		tr.mu.Lock()
		got := len(tr.inFlight)
		tr.mu.Unlock()
		if got >= n {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("in-flight reservations never reached %d", n)
}

// A context taken from a finished command's request (#266) must not carry
// that command's reservation: a further terminal command through it is
// reserved anew and refused after a success or a seal.
func TestReusedRequestContextGoesThroughReservation(t *testing.T) {
	isCmd := func(*http.Request) bool { return true }
	for _, after := range []string{"success", "seal"} {
		t.Run(after, func(t *testing.T) {
			trace := &CommandTrace{}
			ctx := WithCommandTrace(context.Background(), trace)
			sent := 0
			var mu sync.Mutex
			status := 204
			if after == "seal" {
				status = 400
			}
			tt := &TraceTransport{IsJobCommand: isCmd, Base: strictTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
				mu.Lock()
				sent++
				mu.Unlock()
				return respond(status, nil)(req)
			}))}
			resp, err := tt.RoundTrip(leasedCmd(t, ctx, "7", "tok"))
			if err != nil {
				t.Fatal(err)
			}
			finish(resp)
			if after == "seal" {
				trace.Seal("7")
			}
			reused := resp.Request.Context()
			var wg sync.WaitGroup
			for range 4 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					r, err := tt.RoundTrip(leasedCmd(t, reused, "7", "tok"))
					if !errors.Is(err, ErrTerminalCommandRefused) {
						t.Errorf("reused context after %s: err = %v, want refusal", after, err)
					}
					finish(r)
				}()
			}
			wg.Wait()
			if sent != 1 {
				t.Errorf("requests sent = %d, want 1", sent)
			}
		})
	}
}

// A policy bound to a job applies only to that job's commands.
func TestJobCommandPolicyScopedToJob(t *testing.T) {
	res := &JobCommandResult{}
	ctx := WithJobCommandPolicy(context.Background(), JobCommandPolicy{JobKey: "8", Result: res})
	resp, err := strictTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return respond(204, nil)(req)
	})).RoundTrip(jobCmd(t, "completion", `{}`, ctx)) // job 7
	if err != nil {
		t.Fatal(err)
	}
	finish(resp)
	if res.Attempts != 0 {
		t.Fatalf("policy for job 8 recorded job 7's command: %+v", res)
	}
}

// Every hop of a redirect chain is attributed to one command (#279): the
// final hop's unknown outcome is recorded and warned about once, and the
// attempts of all hops are counted.
func TestRedirectChainIsOneCommand(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/a/") {
			http.Redirect(w, r, "/b"+strings.TrimPrefix(r.URL.Path, "/a"), http.StatusTemporaryRedirect)
			return
		}
		w.WriteHeader(http.StatusGatewayTimeout)
	}))
	defer srv.Close()
	trace := &CommandTrace{}
	ctx := WithCommandTrace(context.Background(), trace)
	hc := &http.Client{Transport: &TraceTransport{Base: http.DefaultTransport, IsJobCommand: func(*http.Request) bool { return true }}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/a/v2/jobs/5/completion", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	finish(resp)
	if n := trace.Len(); n != 1 {
		t.Fatalf("recorded commands = %d, want 1", n)
	}
	tc, ok := trace.ClaimUnloggedUnknown("5")
	if !ok || tc.Result.Attempts != 2 {
		t.Fatalf("claim = %v attempts = %d, want one unknown command with 2 attempts", ok, tc.Result.Attempts)
	}
	if _, again := trace.ClaimUnloggedUnknown("5"); again {
		t.Fatal("unknown outcome warned twice")
	}
}
