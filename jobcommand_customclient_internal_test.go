package camunda

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/retry"
)

// jobCommandBehaviour is how the test server answers the command under test.
type jobCommandBehaviour struct {
	name    string
	unknown bool // the command's outcome is unknown
	serve   func(w http.ResponseWriter)
}

var jobCommandBehaviours = []jobCommandBehaviour{
	{"500", true, func(w http.ResponseWriter) { w.WriteHeader(http.StatusInternalServerError) }},
	{"504", true, func(w http.ResponseWriter) { w.WriteHeader(http.StatusGatewayTimeout) }},
	{"truncated 400", true, func(w http.ResponseWriter) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"title":`))
	}},
	{"oversized 400", true, func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"title":"` + strings.Repeat("x", retry.MaxJobCommandBody) + `"}`))
	}},
	{"oversized 200", true, func(w http.ResponseWriter) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(strings.Repeat(" ", retry.MaxJobCommandBody+1)))
	}},
	{"oversized 503", true, func(w http.ResponseWriter) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(strings.Repeat("x", 4*retry.MaxJobCommandBody)))
	}},
	{"oversized 500", true, func(w http.ResponseWriter) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(strings.Repeat("x", 4*retry.MaxJobCommandBody)))
	}},
	{"400", false, func(w http.ResponseWriter) { w.WriteHeader(http.StatusBadRequest) }},
	{"204", false, func(w http.ResponseWriter) { w.WriteHeader(http.StatusNoContent) }},
}

// jobCommandKinds sends each job command through the worker ack and through a
// handler's *ActivatedJob helper.
var jobCommandKinds = []struct {
	command, segment string
	handlerErr       error
	helper           func(ctx context.Context, c *CamundaClient, j *Job) error
}{
	{"completeJob", "completion", nil, func(ctx context.Context, c *CamundaClient, j *Job) error {
		return c.CompleteActivatedJob(ctx, j, nil)
	}},
	{"failJob", "failure", errors.New("boom"), func(ctx context.Context, c *CamundaClient, j *Job) error {
		return c.FailActivatedJob(ctx, j, errors.New("boom"))
	}},
	{"throwError", "error", &BpmnError{Code: "E"}, func(ctx context.Context, c *CamundaClient, j *Job) error {
		return c.ThrowActivatedJobError(ctx, j, &BpmnError{Code: "E"})
	}},
}

// Body limits and outcome classification apply alike to the SDK's client and
// to one supplied with WithHTTPClient, and every job command logs an unknown
// outcome exactly once, through the worker ack and through a handler helper
// (camunda/orchestration-cluster-api-go#284).
func TestJobCommandOutcomeDefaultAndCustomClient(t *testing.T) {
	for _, custom := range []bool{false, true} {
		for _, kind := range jobCommandKinds {
			for _, b := range jobCommandBehaviours {
				for _, via := range []string{"ack", "helper", "generated"} {
					name := "default"
					if custom {
						name = "WithHTTPClient"
					}
					t.Run(name+"/"+kind.command+"/"+b.name+"/"+via, func(t *testing.T) {
						if via == "generated" && kind.segment != "completion" {
							t.Skip("the generated path sends completeJob only")
						}
						var sent, other atomic.Int32
						srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							if !strings.HasSuffix(r.URL.Path, "/"+kind.segment) {
								other.Add(1)
								w.WriteHeader(http.StatusNoContent)
								return
							}
							sent.Add(1)
							b.serve(w)
						}))
						t.Cleanup(srv.Close)
						var opts []Option
						if custom {
							opts = append(opts, WithHTTPClient(&http.Client{}))
						}
						c, buf := newAckClient(t, srv.URL, opts...)
						job := &Job{key: "9", retries: 3}
						jc := c.resolveJobCommandRetry(nil)
						var err error
						if via == "ack" {
							c.restAck(context.Background(), job, nil, kind.handlerErr, jc)
						} else if via == "generated" {
							var vars map[string]any
							vars, err = c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
								return nil, c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{})
							}, job, nil)
							c.restAck(context.Background(), job, vars, err, jc)
						} else {
							var vars map[string]any
							vars, err = c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
								return nil, kind.helper(ctx, c, j)
							}, job, nil)
							c.restAck(context.Background(), job, vars, err, jc)
						}
						out := buf.String()
						if got := other.Load(); got != 0 {
							t.Fatalf("sent %d follow-up commands, want 0; log = %q", got, out)
						}
						cmd := kind.command
						// Every failing command logs exactly one failure line,
						// whichever path saw it.
						failures := countLines(out, cmd+" outcome unknown") + countLines(out, cmd+" failed")
						if fails := b.name != "204"; fails && failures != 1 {
							t.Fatalf("failure log lines = %d, want 1; log = %q", failures, out)
						} else if !fails && failures != 0 {
							t.Fatalf("failure log lines = %d, want 0; log = %q", failures, out)
						}
						warns := countLines(out, cmd+" outcome unknown")
						switch {
						case b.unknown && warns != 1:
							t.Fatalf("unknown-outcome warnings = %d, want 1; log = %q", warns, out)
						case !b.unknown && warns != 0:
							t.Fatalf("unknown-outcome warnings = %d, want 0; log = %q", warns, out)
						}
						if b.unknown {
							if custom && sent.Load() != 1 {
								t.Fatalf("custom client sent %d commands, want 1 (no SDK retries)", sent.Load())
							}
							if !strings.Contains(out, "after "+strconv.Itoa(int(sent.Load()))+" attempts") {
								t.Fatalf("log = %q, want the attempt count %d", out, sent.Load())
							}
						}
					})
				}
			}
		}
	}
}

// An oversized job-command error body is a *ResponseBodyError wrapping
// ErrResponseBodyTooLarge, with the same limit as a success body, on the
// default client and on one supplied with WithHTTPClient, for terminal and
// retryable error statuses alike.
func TestJobCommandBodyLimitWithHTTPClient(t *testing.T) {
	for _, custom := range []bool{false, true} {
		for _, status := range []int{http.StatusBadRequest, http.StatusNotFound, http.StatusInternalServerError, http.StatusServiceUnavailable} {
			t.Run(strconv.FormatBool(custom)+"/"+strconv.Itoa(status), func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(status)
					_, _ = w.Write([]byte(strings.Repeat("x", 4*retry.MaxJobCommandBody)))
				}))
				t.Cleanup(srv.Close)
				var opts []Option
				if custom {
					opts = append(opts, WithHTTPClient(&http.Client{}))
				}
				c, _ := newAckClient(t, srv.URL, opts...)
				err := c.CompleteJob(context.Background(), JobKey("9"), JobCompletionRequest{})
				var rbe *ResponseBodyError
				if !errors.As(err, &rbe) || !errors.Is(err, ErrResponseBodyTooLarge) {
					t.Fatalf("err = %v, want *ResponseBodyError wrapping ErrResponseBodyTooLarge", err)
				}
				if classifyRESTJobCommandErr(err) != jobCommandUnknown {
					t.Fatal("an oversized body must classify as unknown")
				}
			})
		}
	}
}

// A handler that swallows a generated command's unknown outcome and returns a
// helper's own recognised error still gets the swallowed command reported.
func TestUnknownCommandReportedWhenHandlerReturnsHelperError(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	t.Cleanup(srv.Close)
	c, buf := newAckClient(t, srv.URL)
	job := &Job{key: "9", retries: 3}
	vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		_ = c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{})
		return nil, c.FailActivatedJob(ctx, j, errors.New("boom"))
	}, job, nil)
	c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
	out := buf.String()
	if got := countLines(out, "completeJob outcome unknown"); got != 1 {
		t.Fatalf("completeJob unknown warnings = %d, want 1; log = %q", got, out)
	}
}
