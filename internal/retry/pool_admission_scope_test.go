package retry

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// admittingRT runs the pool admission check before forwarding to next.
type admittingRT struct{ next http.RoundTripper }

func (a admittingRT) RoundTrip(r *http.Request) (*http.Response, error) {
	if err := CheckAdmission(r.Context()); err != nil {
		closeRequestBody(r)
		return nil, MarkTerminalPreSend(err)
	}
	return a.next.RoundTrip(r)
}

// A redirect hop http.Client turned into a GET sends no command: the
// command admission rule does not stop it, even past the lease.
func TestAdmissionSkipsRedirectHopThatSendsNoCommand(t *testing.T) {
	clk := &steppingClock{now: time.Unix(0, 0)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			clk.now = clk.now.Add(2 * time.Second) // the lease expires meanwhile
			http.Redirect(w, r, r.URL.Path, http.StatusSeeOther)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	tr := poolRejectionTransport(admittingRT{next: http.DefaultTransport}, clk)
	r := withinLeasePolicy(jobCommandReq(t, srv.URL), clk, time.Second, nil)
	resp, err := (&http.Client{Transport: tr}).Do(r)
	if err != nil {
		t.Fatalf("err = %v, want the GET hop followed", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}

// A tokenless completion's ordinary retry (no pool rejection) may complete
// a reactivated job, as contract.Step allows.
func TestAdmissionKeepsCompletionRetryAfterReactivation(t *testing.T) {
	clk := &steppingClock{now: time.Unix(0, 0)}
	var superseded atomic.Bool
	var calls atomic.Int32
	base := admittingRT{next: rtFunc(func(r *http.Request) (*http.Response, error) {
		_, _ = io.Copy(io.Discard, r.Body)
		if calls.Add(1) == 1 {
			superseded.Store(true)
			return &http.Response{StatusCode: http.StatusGatewayTimeout, Body: http.NoBody, Header: http.Header{}, Request: r}, nil
		}
		return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody, Header: http.Header{}, Request: r}, nil
	})}
	tr := poolRejectionTransport(base, clk)
	tr.Cfg.MaxAttempts = 3
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://example/v2/jobs/1/completion", bytes.NewReader([]byte(`{}`)))
	req = withinLeasePolicy(req, clk, time.Minute, superseded.Load)
	resp, err := tr.RoundTrip(req)
	if errors.Is(err, ErrAdmissionCutoff) || err != nil {
		t.Fatalf("err = %v, want the completion retried", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || calls.Load() != 2 {
		t.Fatalf("status = %d calls = %d, want 204 after 2 calls", resp.StatusCode, calls.Load())
	}
}

// A sub-millisecond BaseDelay keeps its precision: it is not replaced by
// MaxDelay (which would exceed the lease and give up).
func TestPoolRejectedJobCommandSubMillisecondBaseDelay(t *testing.T) {
	clk := &steppingClock{now: time.Unix(0, 0)}
	rt := &poolRejectRT{rejects: 1}
	tr := poolRejectionTransport(rt, clk)
	tr.Cfg.BaseDelay, tr.Cfg.MaxDelay = 500*time.Microsecond, 5*time.Second
	resp, err := tr.RoundTrip(withDeadline(jobCommandReq(t, "http://example"), clk, time.Second))
	if err != nil {
		t.Fatalf("err = %v, want the command retried after 500µs", err)
	}
	_ = resp.Body.Close()
	if waited := clk.now.Sub(time.Unix(0, 0)); waited != 500*time.Microsecond {
		t.Fatalf("waited %s, want 500µs", waited)
	}
}
