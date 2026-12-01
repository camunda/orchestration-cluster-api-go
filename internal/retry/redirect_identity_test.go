package retry

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func redirectClient(scope uint64) *http.Client {
	t := newTransport(http.DefaultTransport)
	t.NonIdempotent = productionIsJobCommand
	return &http.Client{Transport: &TraceTransport{Base: t, IsJobCommand: productionIsJobCommand, Scope: scope}}
}

// An unfenced failure redirected to a ".../completion" path is another
// command: the hop is refused and nothing reaches the redirect target.
func TestRedirectToCompletionOfFailureIsRefused(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/jobs/5/failure" {
			w.Header().Set("Location", "/moved/v2/jobs/5/completion")
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		hits.Add(1)
		w.WriteHeader(http.StatusGatewayTimeout)
	}))
	defer srv.Close()
	for _, traced := range []bool{true, false} {
		hits.Store(0)
		ctx := context.Background()
		hc := redirectClient(3)
		if traced {
			ctx = WithCommandTrace(ctx, &CommandTrace{Scope: 3})
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/failure", strings.NewReader(`{}`))
		resp, err := hc.Do(req)
		if err == nil {
			finish(resp)
			t.Fatalf("traced=%v: redirect to another command admitted", traced)
		}
		if !errors.Is(err, ErrTerminalCommandRefused) {
			t.Fatalf("traced=%v: err %v, want a refusal", traced, err)
		}
		if n := hits.Load(); n != 0 {
			t.Fatalf("traced=%v: redirect target sent %d times, want 0", traced, n)
		}
	}
}

// A hop to another base path keeps the job-bound lease policy: within the
// lease an unfenced failure's 504 is retried on the redirect target.
func TestRedirectToOtherBasePathKeepsLeasePolicy(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/jobs/5/failure" {
			w.Header().Set("Location", "/moved/v2/jobs/5/failure")
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusGatewayTimeout)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	ctx := WithCommandTrace(context.Background(), &CommandTrace{Scope: 4})
	ctx = WithJobCommandPolicy(ctx, JobCommandPolicy{JobKey: "5", Scope: 4, UnfencedWithinLease: true,
		Deadline: time.Now().Add(time.Hour), Now: time.Now})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/failure", strings.NewReader(`{}`))
	resp, err := redirectClient(4).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	finish(resp)
	if resp.StatusCode != http.StatusNoContent || hits.Load() != 2 {
		t.Fatalf("status %d after %d sends, want 204 after a within-lease retry", resp.StatusCode, hits.Load())
	}
}

// 504 then 307 on retry then 204: the redirect continues the same command and
// is not refused as a competing terminal command.
func TestRedirectAfterUnknownAttemptIsAdmitted(t *testing.T) {
	var first atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v2/jobs/5/completion" && !first.Swap(true):
			w.WriteHeader(http.StatusGatewayTimeout)
		case r.URL.Path == "/v2/jobs/5/completion":
			w.Header().Set("Location", "/moved/v2/jobs/5/completion")
			w.WriteHeader(http.StatusTemporaryRedirect)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()
	trace := &CommandTrace{Scope: 5}
	ctx := WithCommandTrace(context.Background(), trace)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/completion", strings.NewReader(`{}`))
	resp, err := redirectClient(5).Do(req)
	if err != nil {
		t.Fatalf("redirect continuation refused: %v", err)
	}
	finish(resp)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status %d, want 204", resp.StatusCode)
	}
	if trace.Seal("5") {
		t.Fatal("worker allowed a follow-up after the command was applied")
	}
	// A different command for the job is still refused.
	req2, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/failure", strings.NewReader(`{}`))
	if _, err := redirectClient(5).Do(req2); err == nil {
		t.Fatal("independent command admitted after an applied one")
	}
}

// Resending a clone of the final request of a successful 307 chain is not a
// fresh continuation: continuation admission is single-use, so the clone is
// refused like any other second terminal command.
func TestResentRedirectHopAfterSuccessIsRefused(t *testing.T) {
	var targets atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/jobs/5/completion" {
			w.Header().Set("Location", "/moved/v2/jobs/5/completion")
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		targets.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	ctx := WithCommandTrace(context.Background(), &CommandTrace{Scope: 6})
	hc := redirectClient(6)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/completion", strings.NewReader(`{}`))
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	finish(resp)
	if resp.StatusCode != http.StatusNoContent || resp.Request.Response == nil {
		t.Fatalf("status %d, want 204 after a redirect", resp.StatusCode)
	}
	clone := resp.Request.Clone(resp.Request.Context())
	clone.Body = io.NopCloser(strings.NewReader(`{}`))
	if r2, err := hc.Transport.RoundTrip(clone); err == nil {
		finish(r2)
		t.Fatal("resent redirect hop admitted after the command succeeded")
	}
	if n := targets.Load(); n != 1 {
		t.Fatalf("redirect target sent %d times, want 1", n)
	}
}

// A resent clone of a refused chain's final hop is a new send: after the
// 307 -> 400 command was logged, the clone's 504 still yields its own
// unknown-outcome warning instead of merging into the logged record.
func TestResentRedirectHopAfterLoggedFailureKeepsOwnWarning(t *testing.T) {
	var targets atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/jobs/5/completion" {
			w.Header().Set("Location", "/moved/v2/jobs/5/completion")
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		if targets.Add(1) == 1 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusGatewayTimeout)
	}))
	defer srv.Close()
	trace := &CommandTrace{Scope: 7}
	ctx := WithCommandTrace(context.Background(), trace)
	hc := redirectClient(7)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/completion", strings.NewReader(`{}`))
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	finish(resp)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status %d, want 400", resp.StatusCode)
	}
	if _, found, claimed := trace.ClaimFailedKind("5", "completion"); !found || !claimed {
		t.Fatalf("400 command not claimable: found=%v claimed=%v", found, claimed)
	}
	clone := resp.Request.Clone(resp.Request.Context())
	clone.Body = io.NopCloser(strings.NewReader(`{}`))
	r2, err := hc.Transport.RoundTrip(clone)
	if err == nil {
		finish(r2)
	}
	if targets.Load() < 2 {
		t.Fatalf("clone not sent (targets=%d, err=%v)", targets.Load(), err)
	}
	if _, ok := trace.ClaimUnloggedUnknown("5"); !ok {
		t.Fatal("resent hop's unknown outcome merged into the logged command; no warning")
	}
}
