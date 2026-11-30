package camunda

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v10/client"
	"github.com/camunda/orchestration-cluster-api-go/v10/internal/retry"
)

// TestActivatedJobHelperPreSendStagesStillFailJob injects a failure at each
// stage before the HTTP send of an activated-job helper's command, with Debug
// on (generated client) and off (light ack path). None of them reached the
// server, so the command is not applied and the worker must still send failJob
// for the handler's own error.
func TestActivatedJobHelperPreSendStagesStillFailJob(t *testing.T) {
	prev := log.Writer()
	log.SetOutput(io.Discard) // generated Debug mode dumps through the std logger
	defer log.SetOutput(prev)

	type stage struct {
		name      string
		debugOnly bool
		// inject returns the ctx for the helper call and an undo run right
		// after it, so the worker's own failJob is unaffected.
		inject func(c *CamundaClient, ctx context.Context) (context.Context, map[string]any, func())
	}
	stages := []stage{
		{name: "server resolution", inject: func(_ *CamundaClient, ctx context.Context) (context.Context, map[string]any, func()) {
			return context.WithValue(ctx, camundaapi.ContextServerIndex, 99), nil, func() {}
		}},
		{name: "request build (body serialization)", inject: func(_ *CamundaClient, ctx context.Context) (context.Context, map[string]any, func()) {
			return ctx, map[string]any{"ch": make(chan int)}, func() {}
		}},
		{name: "debug request dump", debugOnly: true, inject: func(c *CamundaClient, ctx context.Context) (context.Context, map[string]any, func()) {
			cfg := c.raw.GetConfig()
			cfg.AddDefaultHeader("X-Bad", "bad\nvalue")
			return ctx, nil, func() { delete(cfg.DefaultHeader, "X-Bad") }
		}},
	}
	for _, debug := range []bool{false, true} {
		for _, st := range stages {
			if st.debugOnly && !debug {
				continue
			}
			name := st.name + "/debug=off"
			if debug {
				name = st.name + "/debug=on"
			}
			t.Run(name, func(t *testing.T) {
				srv := newAckServer(t, http.StatusNoContent)
				c, _ := newAckClient(t, srv.URL)
				c.raw.GetConfig().Debug = debug
				job := &Job{key: "9", retries: 3}
				vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
					hctx, v, undo := st.inject(c, ctx)
					herr := c.CompleteActivatedJob(hctx, j, v)
					undo()
					if herr == nil {
						t.Error("expected the injected pre-send failure")
					} else if !retry.IsPreSendError(herr) && classifyRESTJobCommandErr(herr) != jobCommandFailed {
						t.Errorf("helper error %v is not classed as not applied", herr)
					}
					return nil, errors.New("unrelated")
				}, job, c.resolveJobCommandRetry(nil))
				c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
				if got := srv.completions.Load(); got != 0 {
					t.Errorf("completeJob requests = %d, want 0", got)
				}
				if got := srv.failures.Load(); got != 1 {
					t.Errorf("failJob requests = %d, want 1", got)
				}
			})
		}
	}
}

// TestGeneratedExecutePreSendChokePoint pins that every error an Execute method
// returns before the request reaches HTTPClient.Do is marked pre-send, whatever
// stage raised it, and that an error after the send is not.
func TestGeneratedExecutePreSendChokePoint(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	newClient := func(debug bool) *camundaapi.APIClient {
		cfg := camundaapi.NewConfiguration()
		cfg.Servers = camundaapi.ServerConfigurations{{URL: srv.URL}}
		cfg.Debug = debug
		return camundaapi.NewAPIClient(cfg)
	}
	prev := log.Writer()
	log.SetOutput(io.Discard)
	defer log.SetOutput(prev)

	for _, debug := range []bool{false, true} {
		cases := map[string]func(c *camundaapi.APIClient) error{
			"server resolution": func(c *camundaapi.APIClient) error {
				ctx := context.WithValue(context.Background(), camundaapi.ContextServerIndex, 99)
				_, err := c.JobAPI.CompleteJob(ctx, camundaapi.JobKey("1")).Execute()
				return err
			},
			"parameter validation": func(c *camundaapi.APIClient) error {
				_, err := c.TenantAPI.AssignClientToTenant(context.Background(), "", "c").Execute()
				return err
			},
			"request build": func(c *camundaapi.APIClient) error {
				c.GetConfig().Servers = camundaapi.ServerConfigurations{{URL: "http://[::1"}}
				_, err := c.JobAPI.CompleteJob(context.Background(), camundaapi.JobKey("1")).Execute()
				return err
			},
		}
		if debug {
			cases["debug request dump"] = func(c *camundaapi.APIClient) error {
				c.GetConfig().AddDefaultHeader("X-Bad", "bad\nvalue")
				_, err := c.JobAPI.CompleteJob(context.Background(), camundaapi.JobKey("1")).Execute()
				return err
			}
		}
		for name, run := range cases {
			err := run(newClient(debug))
			if err == nil {
				t.Errorf("%s/debug=%v: expected an error", name, debug)
				continue
			}
			if !retry.IsPreSendError(err) {
				t.Errorf("%s/debug=%v: IsPreSendError = false for %v", name, debug, err)
			}
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("request reached the server %d times", hits.Load())
	}

	// After the send: a transport error is not marked pre-send.
	cfg := camundaapi.NewConfiguration()
	cfg.Servers = camundaapi.ServerConfigurations{{URL: srv.URL}}
	cfg.HTTPClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("connection reset after write")
	})}
	_, err := camundaapi.NewAPIClient(cfg).JobAPI.CompleteJob(context.Background(), camundaapi.JobKey("1")).Execute()
	if err == nil || retry.IsPreSendError(err) {
		t.Fatalf("post-send transport error marked pre-send: %v", err)
	}
	// ...and it is attributed to the request the SDK sent, at the same choke point.
	var sdkReq interface{ SDKRequest() (string, string) }
	if !errors.As(err, &sdkReq) {
		t.Fatalf("post-send transport error not attributed to its SDK request: %v", err)
	}
	if m, u := sdkReq.SDKRequest(); m != http.MethodPost || u != srv.URL+"/jobs/1/completion" {
		t.Fatalf("SDKRequest() = %s %s, want POST %s/jobs/1/completion", m, u, srv.URL)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
