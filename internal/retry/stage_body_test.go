package retry

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// truncRT answers 200 whose body fails mid-read for the first fail calls.
type truncRT struct {
	calls atomic.Int32
	fail  int32
}

func (b *truncRT) RoundTrip(req *http.Request) (*http.Response, error) {
	n := b.calls.Add(1)
	var body io.Reader = strings.NewReader(`{"ok":true}`)
	if n <= b.fail {
		body = io.MultiReader(strings.NewReader(`{"ok"`), errReader{io.ErrUnexpectedEOF})
	}
	return &http.Response{StatusCode: 200, Body: io.NopCloser(body), Header: http.Header{}, Request: req}, nil
}

func TestOptedInIdempotentBodyLossRetried(t *testing.T) {
	rt := &truncRT{fail: 1}
	tr := newTransport(rt)
	tr.RetryUnknownOutcome = true
	resp, err := tr.RoundTrip(req(t))
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil || string(data) != `{"ok":true}` {
		t.Fatalf("body %q err %v", data, err)
	}
	if rt.calls.Load() != 2 {
		t.Errorf("%d calls, want 2", rt.calls.Load())
	}
}

func TestOptedInGuardedBodyLossIsUnknown(t *testing.T) {
	rt := &truncRT{fail: 1}
	tr := newTransport(rt)
	tr.RetryUnknownOutcome = true
	tr.UnknownOutcomeGuarded = func(*http.Request) bool { return true }
	ctx, rec := WithUnknownOutcomeRecorder(context.Background())
	r, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://example/v2/process-instances", nil)
	resp, err := tr.RoundTrip(r)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(resp.Body); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("body err = %v, want the read error kept", err)
	}
	if !rec.Load() {
		t.Error("unknown outcome not recorded")
	}
	if rt.calls.Load() != 1 {
		t.Errorf("%d calls, want 1 (non-idempotent is not resent)", rt.calls.Load())
	}
}

// A deadline while dialing (before the request is written) is pre-send.
func TestDeadlineBeforeWriteIsPreSend(t *testing.T) {
	base := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	r, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://example.invalid/v2/process-instances", nil)
	_, err := (&PreSendTracer{Base: base}).RoundTrip(r)
	if !IsPreSendError(err) {
		t.Errorf("err = %v, want pre-send", err)
	}
}

// A deadline after the request was written is not pre-send.
func TestDeadlineAfterWriteIsNotPreSend(t *testing.T) {
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-done:
		}
	}))
	defer srv.Close()
	defer close(done)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	r, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL, strings.NewReader("{}"))
	_, err := (&PreSendTracer{Base: &http.Transport{}}).RoundTrip(r)
	if err == nil || IsPreSendError(err) {
		t.Errorf("err = %v, want a non-pre-send error", err)
	}
}

// A custom base that never fires trace hooks is never marked pre-send.
func TestUntracedBaseNotPreSend(t *testing.T) {
	_, err := (&PreSendTracer{Base: &stubRT{statuses: []int{0}, err: errors.New("boom")}}).RoundTrip(req(t))
	if IsPreSendError(err) {
		t.Errorf("err = %v marked pre-send", err)
	}
}

// A guarded create whose dial times out (transport-local) is retried.
func TestGuardedPreSendTimeoutRetried(t *testing.T) {
	var dials atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()
	base := &http.Transport{DialContext: func(ctx context.Context, n, a string) (net.Conn, error) {
		if dials.Add(1) == 1 {
			return nil, context.DeadlineExceeded
		}
		return (&net.Dialer{}).DialContext(ctx, n, a)
	}}
	tr := newTransport(&PreSendTracer{Base: base})
	tr.UnknownOutcomeGuarded = func(*http.Request) bool { return true }
	r, _ := http.NewRequest(http.MethodPost, srv.URL+"/v2/process-instances", nil)
	resp, err := tr.RoundTrip(r)
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	_ = resp.Body.Close()
	if dials.Load() != 2 {
		t.Errorf("%d dials, want 2", dials.Load())
	}
}
