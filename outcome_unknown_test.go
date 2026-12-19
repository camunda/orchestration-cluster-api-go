package camunda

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

// createServer answers every POST /process-instances with the statuses in
// order (the last repeats); status 0 resets the connection after reading the
// request. It counts the creates received.
func createServer(t *testing.T, statuses ...int) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || !strings.HasSuffix(r.URL.Path, "/process-instances") {
			http.NotFound(w, r)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		i := int(n.Add(1)) - 1
		if i >= len(statuses) {
			i = len(statuses) - 1
		}
		switch st := statuses[i]; st {
		case 0:
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
			}
		case 200:
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"processDefinitionId":"p","processDefinitionVersion":1,"tenantId":"<default>","variables":{},"processDefinitionKey":"2251799813685249","processInstanceKey":"2251799813685250","tags":[]}`)
		default:
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(st)
			_, _ = io.WriteString(w, `{"title":"DEADLINE_EXCEEDED","status":`+http.StatusText(st)+`}`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &n
}

func newCreateClient(t *testing.T, url string, opts ...Option) *CamundaClient {
	t.Helper()
	base := []Option{WithRestAddress(url), WithBearerToken(testBearerToken), WithFalcon(false), WithLogLevel(LogOff),
		WithRetry(RetryConfig{MaxAttempts: 4, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond})}
	c, err := New(append(base, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func create(ctx context.Context, c *CamundaClient) error {
	_, err := c.CreateProcessInstance(ctx, ProcessInstanceCreationInstructionByIdAsProcessInstanceCreationInstruction(NewProcessInstanceCreationInstructionById("p")))
	return err
}

func TestCreateUnknownOutcomeNotRetried(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME", "")
	for _, st := range []int{504, 502, 500, 0} {
		srv, n := createServer(t, st)
		c := newCreateClient(t, srv.URL)
		err := create(context.Background(), c)
		if got := n.Load(); got != 1 {
			t.Errorf("status %d: %d attempts, want 1", st, got)
		}
		var ou *OutcomeUnknownError
		if !errors.As(err, &ou) || !errors.Is(err, ErrOutcomeUnknown) || ou.Kind() != "outcome-unknown" || ou.Status != st {
			t.Errorf("status %d: err = %#v, want *OutcomeUnknownError with status %d", st, err, st)
		}
		if st != 0 {
			if s, ok := StatusCode(err); !ok || s != st {
				t.Errorf("status %d: StatusCode = %d, %v", st, s, ok)
			}
		}
	}
}

func TestCreateNotAppliedRetriedWithOptIn(t *testing.T) {
	for _, st := range []int{429, 503} {
		srv, n := createServer(t, st, st, 200)
		c := newCreateClient(t, srv.URL, WithRetryInitiationBackpressure(true))
		if err := create(context.Background(), c); err != nil {
			t.Fatalf("status %d: %v", st, err)
		}
		if got := n.Load(); got != 3 {
			t.Errorf("status %d: %d attempts, want 3", st, got)
		}
	}
}

func TestCreateUnknownOutcomeOptIn(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME", "")
	for _, st := range []int{504, 0} {
		srv, n := createServer(t, st)
		c := newCreateClient(t, srv.URL, WithRetryUnknownOutcome(true))
		if err := create(context.Background(), c); err == nil {
			t.Fatalf("status %d: want error", st)
		}
		if got := n.Load(); got != 4 {
			t.Errorf("status %d: %d attempts, want 4 (maxRetries+1)", st, got)
		}
	}
}

func TestCreateUnknownOutcomeEnvAndOverride(t *testing.T) {
	cases := []struct {
		name     string
		env      string
		opt      *bool
		override *bool
		want     int32
	}{
		{"env on", "true", nil, nil, 4},
		{"env off", "false", nil, nil, 1},
		{"call off beats env on", "true", nil, ptr(false), 1},
		{"call on beats env off", "false", nil, ptr(true), 4},
		{"call off beats client on", "", ptr(true), ptr(false), 1},
		{"call on beats client off", "", ptr(false), ptr(true), 4},
		{"client off beats env on", "true", ptr(false), nil, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME", tc.env)
			srv, n := createServer(t, 504)
			var opts []Option
			if tc.opt != nil {
				opts = append(opts, WithRetryUnknownOutcome(*tc.opt))
			}
			c := newCreateClient(t, srv.URL, opts...)
			ctx := context.Background()
			if tc.override != nil {
				ctx = ContextWithRetryUnknownOutcome(ctx, *tc.override)
			}
			_ = create(ctx, c)
			if got := n.Load(); got != tc.want {
				t.Errorf("%d attempts, want %d", got, tc.want)
			}
		})
	}
}

func TestRetryUnknownOutcomeEnvInvalid(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME", "maybe")
	if _, err := New(WithBearerToken(testBearerToken), WithLogLevel(LogOff)); !errors.Is(err, ErrConfig) {
		t.Errorf("err = %v, want ErrConfig", err)
	}
}

func ptr[T any](v T) *T { return &v }

func slowCreateServer(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var n atomic.Int32
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		n.Add(1)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
	}))
	t.Cleanup(func() { close(done); srv.Close() })
	return srv, &n
}

func TestCreateTimeoutAfterSendIsUnknown(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME", "")
	t.Run("ctx deadline", func(t *testing.T) {
		srv, n := slowCreateServer(t)
		c := newCreateClient(t, srv.URL)
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		err := create(ctx, c)
		var ou *OutcomeUnknownError
		if !errors.As(err, &ou) {
			t.Fatalf("err = %v, want *OutcomeUnknownError", err)
		}
		if got := n.Load(); got != 1 {
			t.Errorf("%d attempts, want 1", got)
		}
	})
	t.Run("client timeout", func(t *testing.T) {
		srv, n := slowCreateServer(t)
		c := newCreateClient(t, srv.URL, WithHTTPClient(&http.Client{Timeout: 200 * time.Millisecond}))
		err := create(context.Background(), c)
		var ou *OutcomeUnknownError
		if !errors.As(err, &ou) {
			t.Fatalf("err = %v, want *OutcomeUnknownError", err)
		}
		if got := n.Load(); got != 1 {
			t.Errorf("%d attempts, want 1", got)
		}
	})
}

// The contract's Env_Toggle spellings are accepted; any other value is still a
// configuration error (a recorded divergence: the contract reads it as false).
func TestRetryUnknownOutcomeEnvToggleSpellings(t *testing.T) {
	for v, want := range map[string]bool{"1": true, "yes": true, "ON": true, "True": true, "0": false, "no": false, "off": false, "FALSE": false} {
		t.Setenv("CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME", v)
		cfg, err := LoadConfig(WithBearerToken(testBearerToken), WithLogLevel(LogOff))
		if err != nil {
			t.Fatalf("%q: %v", v, err)
		}
		if cfg.RetryUnknownOutcome != want {
			t.Errorf("%q: got %v, want %v", v, cfg.RetryUnknownOutcome, want)
		}
	}
	for _, v := range []string{"maybe", "enabled", "2"} {
		t.Setenv("CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME", v)
		if _, err := New(WithBearerToken(testBearerToken), WithLogLevel(LogOff)); !errors.Is(err, ErrConfig) {
			t.Errorf("%q: err = %v, want ErrConfig", v, err)
		}
	}
}

func TestCreateOptInRetriesEveryUnknownOutcome(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME", "")
	for _, st := range []int{500, 501, 502, 504} {
		srv, n := createServer(t, st, 200)
		c := newCreateClient(t, srv.URL, WithRetryUnknownOutcome(true))
		if err := create(context.Background(), c); err != nil {
			t.Errorf("status %d: %v", st, err)
		}
		if got := n.Load(); got != 2 {
			t.Errorf("status %d: %d attempts, want 2", st, got)
		}
	}
	t.Run("transport timeout", func(t *testing.T) {
		srv, n := slowCreateServer(t)
		c := newCreateClient(t, srv.URL, WithRetryUnknownOutcome(true),
			WithTransport(&http.Transport{ResponseHeaderTimeout: 50 * time.Millisecond}))
		err := create(context.Background(), c)
		if !errors.Is(err, ErrOutcomeUnknown) {
			t.Errorf("err = %v, want ErrOutcomeUnknown", err)
		}
		if got := n.Load(); got != 4 {
			t.Errorf("%d attempts, want 4", got)
		}
	})
}

func TestCreateExhaustionAfterUnknownStaysUnknown(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME", "")
	for _, tc := range []struct {
		backpressureOptIn bool
		want              int32
	}{{false, 2}, {true, 4}} {
		srv, n := createServer(t, 504, 503)
		c := newCreateClient(t, srv.URL, WithRetryUnknownOutcome(true), WithRetryInitiationBackpressure(tc.backpressureOptIn))
		err := create(context.Background(), c)
		if !errors.Is(err, ErrOutcomeUnknown) || errors.Is(err, ErrBackpressure) {
			t.Errorf("optIn=%v: err = %v, want ErrOutcomeUnknown only", tc.backpressureOptIn, err)
		}
		if got := n.Load(); got != tc.want {
			t.Errorf("optIn=%v: %d attempts, want %d", tc.backpressureOptIn, got, tc.want)
		}
	}
}

func TestCreateSuccessBodyLostIsUnknown(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", "500")
		w.WriteHeader(200)
		_, _ = io.WriteString(w, `{"processInstanceKey":`)
		w.(http.Flusher).Flush()
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	t.Cleanup(srv.Close)
	c := newCreateClient(t, srv.URL)
	if err := create(context.Background(), c); !errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("err = %v, want ErrOutcomeUnknown", err)
	}
}

func TestCreateRedirectKeepsGuard(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME", "")
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if strings.HasSuffix(r.URL.Path, "/process-instances") {
			http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
			return
		}
		n.Add(1)
		w.WriteHeader(http.StatusGatewayTimeout)
	}))
	t.Cleanup(srv.Close)
	c := newCreateClient(t, srv.URL)
	err := create(context.Background(), c)
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("err = %v, want ErrOutcomeUnknown", err)
	}
	if got := n.Load(); got != 1 {
		t.Errorf("%d sends to redirect target, want 1", got)
	}
}

// dropRespRequest is a RoundTripper that omits Response.Request.
type dropRespRequest struct{ base http.RoundTripper }

func (d dropRespRequest) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := d.base.RoundTrip(r)
	if resp != nil {
		resp.Request = nil
	}
	return resp, err
}

func TestCreateRedirectKeepsGuardWithCustomTransport(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME", "")
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if strings.HasSuffix(r.URL.Path, "/process-instances") {
			http.Redirect(w, r, "/elsewhere", http.StatusPermanentRedirect)
			return
		}
		n.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(srv.Close)
	c := newCreateClient(t, srv.URL, WithTransport(dropRespRequest{http.DefaultTransport}))
	err := create(context.Background(), c)
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("err = %v, want ErrOutcomeUnknown", err)
	}
	if got := n.Load(); got != 1 {
		t.Errorf("%d sends to redirect target, want 1", got)
	}
}

func TestCreateBackpressureQueueFullNotUnknown(t *testing.T) {
	err := outcomeUnknownError(context.Background(), nil, ErrBackpressureQueueFull, ErrBackpressureQueueFull, false)
	if errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("err = %v, want plain ErrBackpressureQueueFull", err)
	}
}

func TestCreateOptInSuccessBodyLostIsUnknown(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Length", "500")
		w.WriteHeader(200)
		_, _ = io.WriteString(w, `{"processInstanceKey":`)
		w.(http.Flusher).Flush()
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			_ = conn.Close()
		}
	}))
	t.Cleanup(srv.Close)
	c := newCreateClient(t, srv.URL, WithRetryUnknownOutcome(true))
	if err := create(context.Background(), c); !errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("err = %v, want ErrOutcomeUnknown", err)
	}
	if got := n.Load(); got != 1 {
		t.Errorf("%d attempts, want 1", got)
	}
}

func TestCreateDeadlineBeforeSendNotUnknown(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME", "")
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	c := newCreateClient(t, "http://example.invalid", WithTransport(tr))
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := create(ctx, c)
	if err == nil || errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("err = %v, want a not-sent error", err)
	}
}

// Attempt 1 times out waiting for the response (sent), attempt 2 fails to
// dial (not sent): the first attempt may have reached the server, so the
// call reports an unknown outcome, not a not-sent error.
func TestCreateUnknownThenDialFailureIsUnknown(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME", "")
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-done:
		}
	}))
	defer srv.Close()
	defer close(done)
	var dials atomic.Int32
	tr := &http.Transport{ResponseHeaderTimeout: 50 * time.Millisecond, DialContext: func(ctx context.Context, n, a string) (net.Conn, error) {
		if dials.Add(1) == 1 {
			return (&net.Dialer{}).DialContext(ctx, n, a)
		}
		return nil, errors.New("dial: connection refused")
	}}
	c := newCreateClient(t, srv.URL, WithTransport(tr), WithRetryUnknownOutcome(true),
		WithRetry(RetryConfig{MaxAttempts: 2, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond}))
	err := create(context.Background(), c)
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("err = %v, want outcome unknown", err)
	}
	if dials.Load() != 2 {
		t.Errorf("%d dials, want 2", dials.Load())
	}
}
