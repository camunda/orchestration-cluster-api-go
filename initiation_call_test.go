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

// A 2xx whose body does not decode is a lost result: every initiating call may
// have been applied.
func TestInitiatingCallMalformedSuccessIsUnknown(t *testing.T) {
	for name, call := range initiatingCalls {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"messageKey":`)
		}))
		for client, opts := range map[string][]Option{"sdk": nil, "supplied": {WithHTTPClient(&http.Client{})}} {
			err := call(context.Background(), newCreateClient(t, srv.URL, opts...))
			var ou *OutcomeUnknownError
			if !errors.As(err, &ou) || !errors.Is(err, ErrOutcomeUnknown) || ou.Status != http.StatusOK {
				t.Errorf("%s (%s client): err = %#v, want *OutcomeUnknownError with status 200", name, client, err)
			}
		}
		srv.Close()
	}
}

// A timeout or reset after the request was sent leaves the outcome unknown,
// also with a supplied client, which bypasses the SDK's retry layer. A failure
// before the send does not.
func TestInitiatingCallLostResponseIsUnknownOnEveryClient(t *testing.T) {
	reset := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			_ = conn.Close()
		}
	}))
	defer reset.Close()
	slow, _, _ := heldServer(t, 200)
	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()

	deadline := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 200*time.Millisecond)
	}
	background := func() (context.Context, context.CancelFunc) { return context.Background(), func() {} }
	for name, call := range initiatingCalls {
		for _, tc := range []struct {
			name    string
			url     string
			ctx     func() (context.Context, context.CancelFunc)
			opts    []Option
			unknown bool
		}{
			{"sdk reset", reset.URL, background, nil, true},
			{"sdk deadline", slow.URL, deadline, nil, true},
			{"supplied reset", reset.URL, background, []Option{WithHTTPClient(&http.Client{})}, true},
			{"supplied deadline", slow.URL, deadline, []Option{WithHTTPClient(&http.Client{})}, true},
			{"supplied client timeout", slow.URL, background, []Option{WithHTTPClient(&http.Client{Timeout: 200 * time.Millisecond})}, true},
			{"sdk refused", down.URL, background, nil, false},
			{"supplied refused", down.URL, background, []Option{WithHTTPClient(&http.Client{})}, false},
		} {
			ctx, cancel := tc.ctx()
			err := call(ctx, newCreateClient(t, tc.url, tc.opts...))
			cancel()
			if err == nil || errors.Is(err, ErrOutcomeUnknown) != tc.unknown {
				t.Errorf("%s, %s: err = %v, want outcome unknown = %v", name, tc.name, err, tc.unknown)
			}
		}
	}
}

// lingeringTransport returns each failed round trip 20 ms late, so http.Client
// always sees its own Timeout as expired and replaces the transport's error.
type lingeringTransport struct{ http.RoundTripper }

func (l lingeringTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := l.RoundTripper.RoundTrip(req)
	if err != nil {
		time.Sleep(20 * time.Millisecond)
	}
	return resp, err
}

// http.Client drops the transport's error when its Timeout expires. A call that
// timed out while dialing was still not sent, but a redirect hop that did so
// does not erase that the earlier hop was sent.
func TestInitiatingCallSuppliedClientTimeoutWhileDialing(t *testing.T) {
	const deadHost = "dead.example.com"
	redirect := func(status int) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Location", "http://"+deadHost+r.URL.Path)
			w.WriteHeader(status)
		}))
		t.Cleanup(srv.Close)
		return srv.URL
	}
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		if strings.HasPrefix(addr, deadHost) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	slow, _, _ := heldServer(t, 200)
	for name, call := range initiatingCalls {
		for _, tc := range []struct {
			name, url string
			unknown   bool
		}{
			{"dial", "http://" + deadHost, false},
			{"sent", slow.URL, true},
			{"307 then dial", redirect(http.StatusTemporaryRedirect), true},
			{"303 then dial", redirect(http.StatusSeeOther), true},
		} {
			hc := &http.Client{Timeout: 200 * time.Millisecond, Transport: lingeringTransport{&http.Transport{DialContext: dial}}}
			err := call(context.Background(), newCreateClient(t, tc.url, WithHTTPClient(hc)))
			hc.CloseIdleConnections()
			var timeout net.Error
			if !errors.As(err, &timeout) || !timeout.Timeout() || errors.Is(err, ErrOutcomeUnknown) != tc.unknown {
				t.Errorf("%s, %s: err = %v, want a timeout with outcome unknown = %v", name, tc.name, err, tc.unknown)
			}
		}
	}
}

// A call rejected before anything is sent (a missing required part) is not an
// unknown outcome.
func TestInitiatingCallValidationErrorIsNotUnknown(t *testing.T) {
	c := newCreateClient(t, "http://localhost:1")
	if _, err := c.CreateDeployment(context.Background()); err == nil || errors.Is(err, ErrOutcomeUnknown) {
		t.Errorf("err = %v, want a validation error", err)
	}
}

// stalledServer sends its response headers at once and the body after hold is
// closed. A first request to a path outside /moved is redirected there when
// redirect is set.
func stalledServer(t *testing.T, redirect bool) (url string, hold chan struct{}, n *atomic.Int32) {
	t.Helper()
	hold, n = make(chan struct{}), new(atomic.Int32)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if redirect && !strings.HasPrefix(r.URL.Path, "/moved") {
			http.Redirect(w, r, "/moved"+r.URL.Path, http.StatusTemporaryRedirect)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		n.Add(1)
		select {
		case <-hold:
		case <-r.Context().Done():
		}
		_, _ = io.WriteString(w, `{"messageKey":"2251799813685249","signalKey":"2251799813685249","deploymentKey":"2251799813685249","tenantId":"<default>","deployments":[]}`)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, hold, n
}

// The slot is held until the response body is read, not until the headers
// arrive, on the facade and on the raw client, and across a redirect.
func TestInitiationLimiterHoldsSlotUntilBodyIsRead(t *testing.T) {
	calls := map[string]func(context.Context, *CamundaClient) error{
		"raw publishMessage": func(ctx context.Context, c *CamundaClient) error {
			_, _, err := c.Raw().MessageAPI.PublishMessage(ctx).MessagePublicationRequest(*NewMessagePublicationRequest("m")).Execute()
			return err
		},
	}
	for _, name := range []string{"publishMessage", "broadcastSignal", "deployResource"} {
		calls[name] = initiatingCalls[name]
	}
	for name, call := range calls {
		for _, redirect := range []bool{false, true} {
			url, hold, n := stalledServer(t, redirect)
			c := newCreateClient(t, url, withInitiationLimit(InitiationLimit{MaxInFlight: 1}))
			first := make(chan error, 1)
			go func() { first <- call(context.Background(), c) }()
			waitCount(t, n, 1)
			// Let the first call get past its response headers.
			time.Sleep(20 * time.Millisecond)
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			if err := initiatingCalls["broadcastSignal"](ctx, c); !errors.Is(err, ErrBackpressure) {
				t.Errorf("%s redirect=%v: second call: %v, want ErrBackpressure", name, redirect, err)
			}
			cancel()
			if got := n.Load(); got != 1 {
				t.Errorf("%s redirect=%v: server got %d calls, want 1", name, redirect, got)
			}
			close(hold)
			if err := <-first; err != nil {
				t.Errorf("%s redirect=%v: %v", name, redirect, err)
			}
			if err := call(context.Background(), c); err != nil {
				t.Errorf("%s redirect=%v: after release: %v", name, redirect, err)
			}
		}
	}
}

// A supplied client's redirect hop that fails before it is sent does not erase
// that the earlier hop may have been applied.
func TestInitiatingCallSuppliedClientRedirectToDeadHostIsUnknown(t *testing.T) {
	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		http.Redirect(w, r, down.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	for name, call := range initiatingCalls {
		if err := call(context.Background(), newCreateClient(t, srv.URL, WithHTTPClient(&http.Client{}))); !errors.Is(err, ErrOutcomeUnknown) {
			t.Errorf("%s: err = %v, want ErrOutcomeUnknown", name, err)
		}
	}
}

// A 301, 302 or 303 answer to an initiating POST does not say whether the POST
// was applied. When the GET that follows gets no answer, even because it was
// never sent, the outcome is unknown, and the POST is not resent. A GET that is
// answered keeps its own error.
func TestInitiatingCallRedirectToGet(t *testing.T) {
	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()
	for _, status := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther} {
		for _, answered := range []bool{false, true} {
			var posts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if r.Method != http.MethodPost {
					http.NotFound(w, r)
					return
				}
				posts.Add(1)
				target := down.URL
				if answered {
					target = ""
				}
				w.Header().Set("Location", target+"/moved"+r.URL.Path)
				w.WriteHeader(status)
			}))
			for name, call := range initiatingCalls {
				for client, opts := range map[string][]Option{"sdk": nil, "supplied": {WithHTTPClient(&http.Client{})}} {
					posts.Store(0)
					err := call(context.Background(), newCreateClient(t, srv.URL, opts...))
					if err == nil || errors.Is(err, ErrOutcomeUnknown) == answered {
						t.Errorf("%s (%s client), %d, GET answered = %v: err = %v, want outcome unknown = %v", name, client, status, answered, err, !answered)
					}
					var apiErr *APIError
					if got, _ := StatusCode(err); answered && (!errors.As(err, &apiErr) || got != http.StatusNotFound) {
						t.Errorf("%s (%s client), %d: err = %v, want an *APIError with status 404", name, client, status, err)
					}
					if n := posts.Load(); n != 1 {
						t.Errorf("%s (%s client), %d: server got %d POSTs, want 1", name, client, status, n)
					}
				}
			}
			srv.Close()
		}
	}
}

// A redirect answer whose body is cut short leaves its hop's outcome unknown,
// and a next hop that is refused before it is sent does not erase that.
func TestInitiatingCallCutRedirectToDeadHostIsUnknown(t *testing.T) {
	down := httptest.NewServer(http.NotFoundHandler())
	down.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Location", down.URL+r.URL.Path)
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusTemporaryRedirect)
		_, _ = io.WriteString(w, "cut")
	}))
	defer srv.Close()
	for name, call := range initiatingCalls {
		for client, opts := range map[string][]Option{"sdk": nil, "supplied": {WithHTTPClient(&http.Client{})}} {
			if err := call(context.Background(), newCreateClient(t, srv.URL, opts...)); !errors.Is(err, ErrOutcomeUnknown) {
				t.Errorf("%s (%s client): err = %v, want ErrOutcomeUnknown", name, client, err)
			}
		}
	}
}

// beforeHop runs f before each redirect hop enters the SDK's transport chain.
type beforeHop struct {
	http.RoundTripper
	f func()
}

func (b beforeHop) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Response != nil {
		b.f()
	}
	return b.RoundTripper.RoundTrip(req)
}

// A redirected call keeps its one slot between hops: no other call can take it
// and leave the redirected call rejected half way.
func TestInitiationLimiterKeepsSlotAcrossRedirect(t *testing.T) {
	for _, body := range []string{"moved", ""} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			if !strings.HasPrefix(r.URL.Path, "/moved") {
				w.Header().Set("Location", "/moved"+r.URL.Path)
				w.WriteHeader(http.StatusTemporaryRedirect)
				_, _ = io.WriteString(w, body)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"messageKey":"2251799813685249","tenantId":"<default>"}`)
		}))
		c := newCreateClient(t, srv.URL, withInitiationLimit(InitiationLimit{MaxInFlight: 1}))
		hops := 0
		hc := c.Raw().GetConfig().HTTPClient
		hc.Transport = beforeHop{hc.Transport, func() {
			hops++
			if _, err := c.limiter.Acquire(context.Background()); err == nil {
				t.Errorf("body %q: the slot was free between hops", body)
			}
		}}
		for i := 0; i < 2; i++ { // the second call needs the slot freed
			if err := initiatingCalls["publishMessage"](context.Background(), c); err != nil {
				t.Errorf("body %q, call %d: %v", body, i, err)
			}
		}
		if hops != 2 {
			t.Errorf("body %q: %d hops, want 2", body, hops)
		}
		srv.Close()
	}
}

// A redirect that is not followed frees the slot.
func TestInitiationLimiterFreesSlotOfRefusedRedirect(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		http.Redirect(w, r, r.URL.Path, http.StatusTemporaryRedirect) // loops
	}))
	defer srv.Close()
	c := newCreateClient(t, srv.URL, withInitiationLimit(InitiationLimit{MaxInFlight: 1}))
	for i := 0; i < 2; i++ {
		if err := initiatingCalls["publishMessage"](context.Background(), c); err == nil || errors.Is(err, ErrBackpressure) {
			t.Errorf("call %d: err = %v, want the redirect limit", i, err)
		}
	}
}
