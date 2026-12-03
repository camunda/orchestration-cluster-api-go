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

// customClient is a WithHTTPClient-style chain: identity and trace layers
// over a plain transport, with no SDK retry layer.
func customClient(scope uint64) *http.Client {
	return &http.Client{Transport: &IdentityTransport{Base: &TraceTransport{Base: http.DefaultTransport,
		IsJobCommand: productionIsJobCommand, Scope: scope, NoRetry: true}}}
}

func truncatedRedirectServer(t *testing.T, from, to string, hits *atomic.Int32) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == from {
			w.Header().Set("Location", to)
			w.Header().Set("Content-Length", "100")
			w.WriteHeader(http.StatusTemporaryRedirect)
			_, _ = w.Write([]byte("short"))
			if hj, ok := w.(http.Hijacker); ok {
				c, _, _ := hj.Hijack()
				_ = c.Close()
			}
			return
		}
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// Without a worker trace, a redirect to another job or route is refused on
// both the SDK chain and a custom client.
func TestRedirectRouteRefusedWithoutTrace(t *testing.T) {
	for name, c := range map[string]*http.Client{"sdk": redirectClient(21), "custom": customClient(22)} {
		t.Run(name, func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v2/jobs/5/completion" {
					w.Header().Set("Location", "/v2/jobs/6/completion")
					w.WriteHeader(http.StatusTemporaryRedirect)
					return
				}
				hits.Add(1)
				w.WriteHeader(http.StatusNoContent)
			}))
			defer srv.Close()
			req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+"/v2/jobs/5/completion", strings.NewReader(`{}`))
			resp, err := c.Do(req)
			if err == nil {
				finish(resp)
			}
			if hits.Load() != 0 || !errors.Is(err, ErrTerminalCommandRefused) {
				t.Fatalf("hits %d err %v, want refused and nothing sent", hits.Load(), err)
			}
		})
	}
}

// A truncated redirect body marks the outcome unknown without a caller trace
// (SDK chain) and blocks an unfenced resend on a custom client, traced or not.
func TestTruncatedRedirectBodyBlocksUnfencedHopAllPaths(t *testing.T) {
	traced := func(scope uint64) context.Context {
		return WithCommandTrace(context.Background(), &CommandTrace{Scope: scope})
	}
	cases := map[string]struct {
		c   *http.Client
		ctx context.Context
	}{
		"sdk-background":    {redirectClient(23), context.Background()},
		"custom-background": {customClient(24), context.Background()},
		"custom-traced":     {customClient(25), traced(25)},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var hits atomic.Int32
			srv := truncatedRedirectServer(t, "/v2/jobs/5/failure", "/moved/v2/jobs/5/failure", &hits)
			req, _ := http.NewRequestWithContext(tc.ctx, http.MethodPost, srv.URL+"/v2/jobs/5/failure", strings.NewReader(`{}`))
			resp, err := tc.c.Do(req)
			if err == nil {
				finish(resp)
			}
			if hits.Load() != 0 || !errors.Is(err, ErrTerminalCommandRefused) || !RefusedAfterUnknown(err) {
				t.Fatalf("hits %d err %v, want refused, nothing sent, and the unknown outcome kept", hits.Load(), err)
			}
		})
	}
}

// A route refusal after an earlier hop's unknown outcome keeps that evidence.
func TestRouteRefusalAfterUnknownKeepsEvidence(t *testing.T) {
	for name, c := range map[string]*http.Client{"sdk": redirectClient(26), "custom": customClient(27)} {
		t.Run(name, func(t *testing.T) {
			var hits atomic.Int32
			srv := truncatedRedirectServer(t, "/v2/jobs/5/completion", "/v2/jobs/6/completion", &hits)
			req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+"/v2/jobs/5/completion", strings.NewReader(`{}`))
			resp, err := c.Do(req)
			if err == nil {
				finish(resp)
			}
			if hits.Load() != 0 || !RefusedAfterUnknown(err) {
				t.Fatalf("hits %d err %v, want a refusal carrying the unknown outcome", hits.Load(), err)
			}
		})
	}
}

type idleCloser struct {
	http.RoundTripper
	closed atomic.Bool
}

func (c *idleCloser) CloseIdleConnections() { c.closed.Store(true) }

func TestIdentityTransportForwardsCloseIdleConnections(t *testing.T) {
	base := &idleCloser{RoundTripper: http.DefaultTransport}
	c := &http.Client{Transport: &IdentityTransport{Base: &TraceTransport{Base: base}}}
	c.CloseIdleConnections()
	if !base.closed.Load() {
		t.Fatal("CloseIdleConnections did not reach the custom transport")
	}
}

// A complete redirect body longer than net/http.Client drains (2 KiB) is not
// a cut-short body: the unfenced hop proceeds, with a declared length or
// chunked.
func TestLongCompleteRedirectBodyIsNotUnknown(t *testing.T) {
	body := strings.Repeat("x", 5000)
	for name, chunked := range map[string]bool{"content-length": false, "chunked": true} {
		t.Run(name, func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v2/jobs/5/failure" {
					w.Header().Set("Location", "/moved/v2/jobs/5/failure")
					if !chunked {
						w.Header().Set("Content-Length", "5000")
					}
					w.WriteHeader(http.StatusTemporaryRedirect)
					_, _ = w.Write([]byte(body))
					return
				}
				hits.Add(1)
				w.WriteHeader(http.StatusNoContent)
			}))
			defer srv.Close()
			for _, path := range []string{"sdk-background", "sdk-traced", "custom-background", "custom-traced"} {
				t.Run(path, func(t *testing.T) {
					hits.Store(0)
					scope := NewScope()
					ctx := context.Background()
					if strings.HasSuffix(path, "traced") {
						ctx = WithCommandTrace(ctx, &CommandTrace{Scope: scope})
					}
					c := customClient(scope)
					if strings.HasPrefix(path, "sdk") {
						c = redirectClient(scope)
					}
					req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/failure", strings.NewReader(`{}`))
					resp, err := c.Do(req)
					if err != nil {
						t.Fatalf("err %v, want the hop to proceed", err)
					}
					finish(resp)
					if hits.Load() != 1 {
						t.Fatalf("hits %d, want 1", hits.Load())
					}
				})
			}
		})
	}
}

type stripRequestRT struct{ base http.RoundTripper }

func (s stripRequestRT) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := s.base.RoundTrip(r)
	if resp != nil {
		resp.Request = nil
		if resp.StatusCode == http.StatusTemporaryRedirect {
			_ = resp.Body.Close()
			resp.Body = http.NoBody
		}
	}
	return resp, err
}

// A custom RoundTripper that omits Response.Request (and returns an empty
// redirect body) must not let a redirect to another job through, traced or not.
func TestRedirectRefusedWhenTransportOmitsResponseRequest(t *testing.T) {
	for name, traced := range map[string]bool{"background": false, "traced": true} {
		t.Run(name, func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v2/jobs/5/completion" {
					w.Header().Set("Location", "/v2/jobs/6/completion")
					w.WriteHeader(http.StatusTemporaryRedirect)
					return
				}
				hits.Add(1)
				w.WriteHeader(http.StatusNoContent)
			}))
			defer srv.Close()
			c := &http.Client{Transport: &IdentityTransport{Base: &TraceTransport{Base: stripRequestRT{http.DefaultTransport},
				IsJobCommand: productionIsJobCommand, Scope: 23, NoRetry: true}}}
			ctx := context.Background()
			if traced {
				ctx = WithCommandTrace(ctx, &CommandTrace{})
			}
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/completion", strings.NewReader(`{}`))
			resp, err := c.Do(req)
			if err == nil {
				finish(resp)
			}
			if hits.Load() != 0 || err == nil {
				t.Fatalf("hits %d err %v, want refused and nothing sent", hits.Load(), err)
			}
		})
	}
}
