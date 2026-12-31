package camunda

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

// initiatingServer answers the four initiating calls with the statuses in
// order (the last repeats), counting the requests per path. A 200 carries a
// minimal valid body for the operation.
func initiatingServer(t *testing.T, statuses ...int) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		i := int(n.Add(1)) - 1
		if i >= len(statuses) {
			i = len(statuses) - 1
		}
		if st := statuses[i]; st != 200 {
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(st)
			_, _ = io.WriteString(w, `{"title":"RESOURCE_EXHAUSTED"}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/process-instances"):
			_, _ = io.WriteString(w, `{"processDefinitionId":"p","processDefinitionVersion":1,"tenantId":"<default>","variables":{},"processDefinitionKey":"2251799813685249","processInstanceKey":"2251799813685250","tags":[]}`)
		case strings.HasSuffix(r.URL.Path, "/deployments"):
			_, _ = io.WriteString(w, `{"deploymentKey":"2251799813685249","tenantId":"<default>","deployments":[]}`)
		case strings.HasSuffix(r.URL.Path, "/messages/publication"):
			_, _ = io.WriteString(w, `{"messageKey":"2251799813685249","tenantId":"<default>"}`)
		case strings.HasSuffix(r.URL.Path, "/signals/broadcast"):
			_, _ = io.WriteString(w, `{"signalKey":"2251799813685249","tenantId":"<default>"}`)
		default:
			_, _ = io.WriteString(w, `{}`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &n
}

var initiatingCalls = map[string]func(context.Context, *CamundaClient) error{
	"createProcessInstance": create,
	"deployResource": func(ctx context.Context, c *CamundaClient) error {
		f, err := os.CreateTemp("", "bp-*.bpmn")
		if err != nil {
			return err
		}
		defer func() { _ = os.Remove(f.Name()) }()
		defer func() { _ = f.Close() }()
		_, _ = f.WriteString("<definitions/>")
		_, _ = f.Seek(0, 0)
		_, err = c.CreateDeployment(ctx, func(r ApiCreateDeploymentRequest) ApiCreateDeploymentRequest {
			return r.Resources([]*os.File{f})
		})
		return err
	},
	"publishMessage": func(ctx context.Context, c *CamundaClient) error {
		_, err := c.PublishMessage(ctx, *NewMessagePublicationRequest("m"))
		return err
	},
	"broadcastSignal": func(ctx context.Context, c *CamundaClient) error {
		_, err := c.BroadcastSignal(ctx, *NewSignalBroadcastRequest("s"))
		return err
	},
}

func TestInitiatingCallBackpressureFailsFastByDefault(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE", "")
	for name, call := range initiatingCalls {
		for _, st := range []int{429, 503} {
			srv, n := initiatingServer(t, st, 200)
			c := newCreateClient(t, srv.URL)
			err := call(context.Background(), c)
			if got := n.Load(); got != 1 {
				t.Errorf("%s %d: %d attempts, want 1", name, st, got)
			}
			var be *BackpressureError
			if !errors.As(err, &be) || !errors.Is(err, ErrBackpressure) || be.Kind() != "backpressure" || be.Status != st {
				t.Errorf("%s %d: err = %#v, want *BackpressureError", name, st, err)
			}
			if errors.Is(err, ErrOutcomeUnknown) {
				t.Errorf("%s %d: backpressure must not be an unknown outcome", name, st)
			}
			if s, ok := StatusCode(err); !ok || s != st {
				t.Errorf("%s %d: StatusCode = %d, %v", name, st, s, ok)
			}
			var api *APIError
			if !errors.As(err, &api) {
				t.Errorf("%s %d: does not unwrap to *APIError", name, st)
			}
		}
	}
}

func TestInitiatingCallBackpressureOptInRetries(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE", "")
	for name, call := range initiatingCalls {
		srv, n := initiatingServer(t, 503, 429, 200)
		c := newCreateClient(t, srv.URL, WithRetryInitiationBackpressure(true))
		if err := call(context.Background(), c); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := n.Load(); got != 3 {
			t.Errorf("%s: %d attempts, want 3", name, got)
		}
	}
}

func TestInitiatingCallBackpressureOptInExhausted(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE", "")
	for name, call := range initiatingCalls {
		srv, n := initiatingServer(t, 503)
		c := newCreateClient(t, srv.URL, WithRetryInitiationBackpressure(true))
		err := call(context.Background(), c)
		if got := n.Load(); got != 4 {
			t.Errorf("%s: %d attempts, want 4 (maxRetries)", name, got)
		}
		if !errors.Is(err, ErrBackpressure) || errors.Is(err, ErrOutcomeUnknown) {
			t.Errorf("%s: err = %v, want *BackpressureError", name, err)
		}
	}
}

func TestInitiationBackpressureEnvAndOverride(t *testing.T) {
	on, off := true, false
	for _, tc := range []struct {
		env      string
		opt      *bool
		override *bool
		want     int32
	}{
		{"", nil, nil, 1},
		{"true", nil, nil, 2},
		{"true", &off, nil, 1},
		{"false", &on, nil, 2},
		{"true", nil, &off, 1},
		{"", nil, &on, 2},
	} {
		t.Setenv("CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE", tc.env)
		srv, n := initiatingServer(t, 429, 200)
		var opts []Option
		if tc.opt != nil {
			opts = append(opts, WithRetryInitiationBackpressure(*tc.opt))
		}
		c := newCreateClient(t, srv.URL, opts...)
		ctx := context.Background()
		if tc.override != nil {
			ctx = ContextWithRetryInitiationBackpressure(ctx, *tc.override)
		}
		_ = create(ctx, c)
		if got := n.Load(); got != tc.want {
			t.Errorf("env=%q opt=%v override=%v: %d attempts, want %d", tc.env, tc.opt, tc.override, got, tc.want)
		}
	}
}

// Env_Toggle: a value the contract does not list as on leaves the retry off.
func TestInitiationBackpressureEnvToggle(t *testing.T) {
	for v, want := range map[string]bool{"on": true, "YES": true, "1": true, "maybe": false, "off": false} {
		t.Setenv("CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE", v)
		cfg, err := LoadConfig()
		if err != nil {
			t.Fatalf("%q: %v", v, err)
		}
		if cfg.RetryInitiationBackpressure != want {
			t.Errorf("%q: RetryInitiationBackpressure = %v, want %v", v, cfg.RetryInitiationBackpressure, want)
		}
	}
}

func TestNonInitiatingCallBackpressureStillRetried(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE", "")
	srv, n := initiatingServer(t, 503, 429, 200)
	c := newCreateClient(t, srv.URL)
	_, err := c.GetTopology(context.Background())
	if got := n.Load(); got != 3 {
		t.Errorf("topology: %d attempts, want 3 (err %v)", got, err)
	}
}

// A 429/503 whose body cannot be read (truncated or reset) is still a
// backpressure rejection of an initiating call: it must match
// ErrBackpressure and keep the body-read error underneath.
func TestInitiatingCallBackpressureTruncatedBody(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE", "")
	for name, call := range initiatingCalls {
		for _, st := range []int{429, 503} {
			var n atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				n.Add(1)
				w.Header().Set("Content-Type", "application/problem+json")
				w.Header().Set("Content-Length", "1000")
				w.WriteHeader(st)
				_, _ = io.WriteString(w, `{"title"`)
			}))
			c := newCreateClient(t, srv.URL)
			err := call(context.Background(), c)
			srv.Close()
			if got := n.Load(); got != 1 {
				t.Errorf("%s %d: %d attempts, want 1", name, st, got)
			}
			var be *BackpressureError
			if !errors.As(err, &be) || !errors.Is(err, ErrBackpressure) || be.Status != st {
				t.Errorf("%s %d: err = %#v, want *BackpressureError", name, st, err)
			}
			var rbe *ResponseBodyError
			if !errors.As(err, &rbe) {
				t.Errorf("%s %d: does not unwrap to *ResponseBodyError", name, st)
			}
			if s, ok := StatusCode(err); !ok || s != st {
				t.Errorf("%s %d: StatusCode = %d, %v", name, st, s, ok)
			}
		}
	}
}

// An earlier attempt whose outcome is unknown (502) may have been applied, so
// a later 503/429 must not be reported as a "not applied" backpressure error.
func TestInitiatingCallUnknownThenBackpressureIsNotBackpressure(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE", "")
	for name, call := range initiatingCalls {
		for _, st := range []int{429, 503} {
			srv, _ := initiatingServer(t, 502, st)
			// Opt in to unknown-outcome retries so createProcessInstance
			// reaches the second attempt like the other calls.
			c := newCreateClient(t, srv.URL, WithRetryUnknownOutcome(true))
			err := call(context.Background(), c)
			if err == nil {
				t.Fatalf("%s 502→%d: no error", name, st)
			}
			if errors.Is(err, ErrBackpressure) {
				t.Errorf("%s 502→%d: err = %v, must not claim backpressure (not applied)", name, st, err)
			}
			if s, ok := StatusCode(err); !ok || s != st {
				t.Errorf("%s 502→%d: StatusCode = %d, %v", name, st, s, ok)
			}
		}
	}
}

// requestlessTransport drops Response.Request, as a custom RoundTripper may.
type requestlessTransport struct{}

func (requestlessTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(req)
	if resp != nil {
		resp.Request = nil
	}
	return resp, err
}

func TestInitiatingCallBackpressureSuppliedClientWithoutRequest(t *testing.T) {
	for name, call := range initiatingCalls {
		for _, st := range []int{429, 503} {
			srv, _ := initiatingServer(t, st)
			c := newCreateClient(t, srv.URL, WithHTTPClient(&http.Client{Transport: requestlessTransport{}}))
			if err := call(context.Background(), c); !errors.Is(err, ErrBackpressure) {
				t.Errorf("%s %d: err = %v, want *BackpressureError", name, st, err)
			}
		}
	}
}

// A 303 turns the initiating POST into a GET; a 429/503 from the GET may
// follow an applied POST, so it is not reported as backpressure.
func TestInitiatingCallRedirectedToGetIsNotBackpressure(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE", "")
	for name, call := range initiatingCalls {
		for _, st := range []int{429, 503} {
			var gets atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if r.Method == http.MethodPost {
					http.Redirect(w, r, "/elsewhere", http.StatusSeeOther)
					return
				}
				gets.Add(1)
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(st)
				_, _ = io.WriteString(w, `{"title":"RESOURCE_EXHAUSTED"}`)
			}))
			c := newCreateClient(t, srv.URL)
			err := call(context.Background(), c)
			srv.Close()
			if gets.Load() == 0 {
				t.Fatalf("%s %d: redirect not followed", name, st)
			}
			if err == nil || errors.Is(err, ErrBackpressure) {
				t.Errorf("%s 303→GET %d: err = %v, must not claim backpressure", name, st, err)
			}
		}
	}
}

type closeCounter struct {
	requestlessTransport
	n *atomic.Int32
}

func (c closeCounter) CloseIdleConnections() { c.n.Add(1) }

func TestRequestRestorerForwardsCloseIdleConnections(t *testing.T) {
	var n atomic.Int32
	requestRestorer{base: closeCounter{n: &n}}.CloseIdleConnections()
	if n.Load() != 1 {
		t.Fatalf("CloseIdleConnections not forwarded")
	}
	requestRestorer{}.CloseIdleConnections() // default transport: must not panic
}

// A 307/308 to an initiating POST whose body is cut short leaves the outcome
// of the first hop unknown: a 429/503 from the redirected POST must not be
// reported as backpressure (not applied).
func TestInitiatingCallTruncatedRedirectThenBackpressureIsNotBackpressure(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_INITIATION_RETRY_BACKPRESSURE", "")
	for name, call := range initiatingCalls {
		for _, redirect := range []int{307, 308} {
			for _, st := range []int{429, 503} {
				var hops atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.Copy(io.Discard, r.Body)
					if !strings.HasPrefix(r.URL.Path, "/moved") {
						hj, ok := w.(http.Hijacker)
						if !ok {
							t.Fatal("no hijacker")
						}
						conn, buf, err := hj.Hijack()
						if err != nil {
							t.Fatal(err)
						}
						_, _ = buf.WriteString("HTTP/1.1 " + strconv.Itoa(redirect) + " Redirect\r\nLocation: /moved" + r.URL.Path + "\r\nContent-Length: 100\r\n\r\nshort")
						_ = buf.Flush()
						_ = conn.Close()
						return
					}
					hops.Add(1)
					w.Header().Set("Content-Type", "application/problem+json")
					w.WriteHeader(st)
					_, _ = io.WriteString(w, `{"title":"RESOURCE_EXHAUSTED"}`)
				}))
				c := newCreateClient(t, srv.URL)
				err := call(context.Background(), c)
				srv.Close()
				if hops.Load() == 0 {
					// net/http did not follow; any error is fine as long as it
					// is not a backpressure claim.
					t.Logf("%s %d→%d: redirect not followed: %v", name, redirect, st, err)
				}
				if err == nil || errors.Is(err, ErrBackpressure) {
					t.Errorf("%s truncated %d→%d: err = %v, must not claim backpressure", name, redirect, st, err)
				}
			}
		}
	}
}

// With a user-supplied http.Client the SDK cannot track redirect bodies, so
// any redirect hop of an initiating POST leaves the outcome unknown: a later
// 429/503 must not be reported as backpressure (not applied).
func TestInitiatingCallSuppliedClientRedirectThenBackpressureIsUnknown(t *testing.T) {
	for name, call := range initiatingCalls {
		for _, redirect := range []int{307, 308} {
			for _, st := range []int{429, 503} {
				var hops atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.Copy(io.Discard, r.Body)
					if !strings.HasPrefix(r.URL.Path, "/moved") {
						http.Redirect(w, r, "/moved"+r.URL.Path, redirect)
						return
					}
					hops.Add(1)
					w.Header().Set("Content-Type", "application/problem+json")
					w.WriteHeader(st)
					_, _ = io.WriteString(w, `{"title":"RESOURCE_EXHAUSTED"}`)
				}))
				c := newCreateClient(t, srv.URL, WithHTTPClient(&http.Client{}))
				err := call(context.Background(), c)
				srv.Close()
				if hops.Load() == 0 {
					t.Fatalf("%s %d→%d: redirect not followed: %v", name, redirect, st, err)
				}
				if err == nil || errors.Is(err, ErrBackpressure) {
					t.Errorf("%s supplied client %d→%d: err = %v, must not claim backpressure", name, redirect, st, err)
				}
				if name == "createProcessInstance" && !errors.Is(err, ErrOutcomeUnknown) {
					t.Errorf("%s supplied client %d→%d: err = %v, want ErrOutcomeUnknown", name, redirect, st, err)
				}
				if s, ok := StatusCode(err); !ok || s != st {
					t.Errorf("%s supplied client %d→%d: StatusCode = %d, %v", name, redirect, st, s, ok)
				}
			}
		}
	}
}
