package camunda

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// truncatingServer answers job commands with status and a body cut short of
// its Content-Length, so reading it fails; failJob requests are counted and
// answered with 204 unless they are the commands under test.
func truncatingServer(t *testing.T, kind string, st int) (*httptest.Server, *atomic.Int32, *atomic.Int32) {
	t.Helper()
	var sent, failures atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/failure") {
			failures.Add(1)
		}
		if !strings.HasSuffix(r.URL.Path, "/"+kind) {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		sent.Add(1)
		w.Header().Set("Content-Type", "application/problem+json")
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(st)
		_, _ = w.Write([]byte(`{"title":`))
	}))
	t.Cleanup(srv.Close)
	return srv, &sent, &failures
}

// A body-read error on a command response (truncated 400, exhausted 429) is
// attributed to the command with an unknown outcome: the worker neither fails
// the job nor uses up its retries, through any call the handler made.
func TestCommandBodyReadErrorIsNotAttributedToHandler(t *testing.T) {
	for _, st := range []int{http.StatusBadRequest, http.StatusTooManyRequests} {
		for _, call := range []struct {
			name string
			send func(ctx context.Context, c *CamundaClient, j *Job) error
		}{
			{"generated", func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{})
			}},
			{"helper", func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.CompleteActivatedJob(ctx, j, nil)
			}},
			{"wrapped", func(ctx context.Context, c *CamundaClient, j *Job) error {
				return errors.Join(errors.New("ctx"), c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{}))
			}},
		} {
			t.Run(http.StatusText(st)+"/"+call.name, func(t *testing.T) {
				srv, sent, failures := truncatingServer(t, "completion", st)
				c, buf := newAckClient(t, srv.URL)
				job := &Job{key: "9", retries: 3}
				vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
					return nil, call.send(ctx, c, j)
				}, job, c.resolveJobCommandRetry(nil))
				if err == nil {
					t.Fatal("handler returned nil, want the body read error")
				}
				var rbe *ResponseBodyError
				if !errors.As(err, &rbe) || rbe.Status != st {
					t.Fatalf("err = %v, want *ResponseBodyError with status %d", err, st)
				}
				if code, ok := StatusCode(err); !ok || code != st {
					t.Fatalf("StatusCode = %d, %v", code, ok)
				}
				c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
				if got := failures.Load(); got != 0 {
					t.Fatalf("failJob sent %d times, want 0", got)
				}
				if st == http.StatusTooManyRequests && sent.Load() != 4 {
					t.Fatalf("completions = %d, want 4 (retries exhausted)", sent.Load())
				}
				if !strings.Contains(buf.String(), "outcome unknown") {
					t.Fatalf("log = %q, want an unknown-outcome warning", buf.String())
				}
			})
		}
	}
}

// The worker's own failJob whose response body cannot be read is logged as an
// unknown outcome, and not retried while unfenced retries are off.
func TestWorkerAckBodyReadErrorIsUnknown(t *testing.T) {
	for _, st := range []int{http.StatusBadRequest, http.StatusTooManyRequests} {
		srv, sent, _ := truncatingServer(t, "failure", st)
		c, buf := newAckClient(t, srv.URL)
		c.restAck(context.Background(), &Job{key: "9", retries: 3}, nil, errors.New("boom"), c.resolveJobCommandRetry(nil))
		if !strings.Contains(buf.String(), "failJob outcome unknown") || strings.Contains(buf.String(), "ERROR") {
			t.Fatalf("%d: log = %q, want an unknown-outcome warning", st, buf.String())
		}
		if st == http.StatusBadRequest && sent.Load() != 1 {
			t.Fatalf("failJob sent %d times, want 1", sent.Load())
		}
		if got := classifyRESTJobCommandErr(&ResponseBodyError{Status: st, Err: errors.New("eof")}); got != jobCommandUnknown {
			t.Fatalf("classify = %v, want unknown", got)
		}
	}
}

// A lost failJob response (504) is retried within the lease only while no
// newer activation of the job is known.
func TestUnfencedFailRetryStopsOnNewerActivation(t *testing.T) {
	for _, newer := range []bool{false, true} {
		srv := newAckServer(t, http.StatusGatewayTimeout, http.StatusNoContent)
		c, _ := newAckClient(t, srv.URL)
		job := &Job{key: "9", retries: 3, deadline: c.clock.Now().Add(time.Minute)}
		release := c.trackActivation(job)
		if newer {
			defer c.trackActivation(&Job{key: "9", retries: 2})()
		}
		c.restAck(context.Background(), job, nil, errors.New("boom"),
			c.resolveJobCommandRetry(&JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryWithinLease}))
		release()
		want := int32(2)
		if newer {
			want = 1
		}
		if got := srv.failures.Load(); got != want {
			t.Fatalf("newer=%v: failJob requests = %d, want %d", newer, got, want)
		}
	}
}

// The same rule for gRPC: a lost failJob is not retried once a newer
// activation is known.
func TestGRPCUnfencedFailRetryStopsOnNewerActivation(t *testing.T) {
	for _, newer := range []bool{false, true} {
		c, _ := newAckClient(t, "http://127.0.0.1:1")
		job := &Job{key: "5", deadline: time.Now().Add(time.Minute)}
		defer c.trackActivation(job)()
		if newer {
			defer c.trackActivation(&Job{key: "5"})()
		}
		n := 0
		c.runGRPCJobCommand(context.Background(), job, "failJob",
			JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryWithinLease},
			func(context.Context) error {
				n++
				if n == 1 {
					return status.Error(codes.DeadlineExceeded, "lost")
				}
				return nil
			})
		want := 2
		if newer {
			want = 1
		}
		if n != want {
			t.Fatalf("newer=%v: attempts = %d, want %d", newer, n, want)
		}
	}
}

// trackActivation releases its entry once every activation is handled.
func TestTrackActivationReleases(t *testing.T) {
	c := &CamundaClient{activations: new(sync.Map)}
	a, b := &Job{key: "1"}, &Job{key: "1"}
	ra := c.trackActivation(a)
	rb := c.trackActivation(b)
	if !c.jobSuperseded(a) || c.jobSuperseded(b) {
		t.Fatal("want a superseded by b")
	}
	rb()
	ra()
	ra()
	if _, ok := c.activations.Load("1"); ok {
		t.Fatal("entry not released")
	}
}

// A body-read error is attributed to the command at the response-body
// boundary, so it holds for calls that bypass the SDK's error mapping (the raw
// client) and for clients that bypass the SDK's transport chain
// (WithHTTPClient): the worker neither fails the job nor consumes a retry.
func TestCommandBodyReadErrorOutsideSDKMappingIsNotAttributedToHandler(t *testing.T) {
	sends := []struct {
		name string
		send func(ctx context.Context, c *CamundaClient, j *Job) error
	}{
		{"raw", func(ctx context.Context, c *CamundaClient, j *Job) error {
			resp, err := c.Raw().JobAPI.CompleteJob(ctx, JobKey(j.key)).JobCompletionRequest(JobCompletionRequest{}).Execute()
			if resp != nil && resp.Body != nil {
				_ = resp.Body.Close()
			}
			return err
		}},
		{"generated", func(ctx context.Context, c *CamundaClient, j *Job) error {
			return c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{})
		}},
	}
	for _, custom := range []bool{false, true} {
		for _, call := range sends {
			if !custom && call.name == "generated" {
				continue // covered by TestCommandBodyReadErrorIsNotAttributedToHandler
			}
			name := call.name
			if custom {
				name = "WithHTTPClient/" + name
			}
			t.Run(name, func(t *testing.T) {
				srv, _, failures := truncatingServer(t, "completion", http.StatusBadRequest)
				var opts []Option
				if custom {
					opts = append(opts, WithHTTPClient(&http.Client{}))
				}
				c, buf := newAckClient(t, srv.URL, opts...)
				job := &Job{key: "9", retries: 3}
				vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
					return nil, call.send(ctx, c, j)
				}, job, c.resolveJobCommandRetry(nil))
				if err == nil {
					t.Fatal("handler returned nil, want the body read error")
				}
				c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
				if got := failures.Load(); got != 0 {
					t.Fatalf("failJob sent %d times, want 0", got)
				}
				if !strings.Contains(buf.String(), "outcome unknown") {
					t.Fatalf("log = %q, want an unknown-outcome warning", buf.String())
				}
			})
		}
	}
}

// A CompleteJob body-read failure for a stale *Job (another lease of the same
// key) is that activation's error, not this one's: attributing the parts of the
// *ResponseBodyError (or of a join around it) must not reattribute it to the
// current activation, which still gets its automatic failJob.
func TestForeignLeaseBodyReadErrorStillFailsJob(t *testing.T) {
	for _, wrap := range []struct {
		name string
		f    func(error) error
	}{
		{"bare", func(err error) error { return err }},
		{"joined", func(err error) error { return errors.Join(errors.New("ctx"), err) }},
		{"wrapped", func(err error) error { return fmt.Errorf("handler: %w", err) }},
	} {
		t.Run(wrap.name, func(t *testing.T) {
			srv, sent, failures := truncatingServer(t, "completion", http.StatusBadRequest)
			c, _ := newAckClient(t, srv.URL)
			stale := &Job{key: "9", retries: 3, leaseToken: "tok-a"}
			job := &Job{key: "9", retries: 3, leaseToken: "tok-b"}
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, _ *Job) (map[string]any, error) {
				return nil, wrap.f(c.CompleteActivatedJob(ctx, stale, nil))
			}, job, c.resolveJobCommandRetry(nil))
			if err == nil {
				t.Fatal("handler returned nil, want the body read error")
			}
			if sent.Load() == 0 {
				t.Fatal("no completion sent")
			}
			if _, own := ownJobCommandErr(err, job); own {
				t.Fatalf("err = %v attributed to the current activation", err)
			}
			c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
			if got := failures.Load(); got != 1 {
				t.Fatalf("failJob sent %d times, want 1", got)
			}
		})
	}
}

// A join of a traced failure of another activation's command with an untraced
// error of this activation's own command (unknown outcome) must not lead to
// failJob: only the foreign error's own subtree is pruned, not its siblings.
func TestForeignTracedJoinedWithCurrentUntracedNeverFailsJob(t *testing.T) {
	for _, comb := range []struct {
		name string
		f    func(foreign, current error) error
	}{
		{"join foreign first", func(f, c error) error { return errors.Join(f, c) }},
		{"join current first", func(f, c error) error { return errors.Join(c, f) }},
		{"wrapped join", func(f, c error) error { return fmt.Errorf("h: %w", errors.Join(f, c)) }},
		{"nested join", func(f, c error) error { return errors.Join(errors.New("x"), errors.Join(f, c)) }},
		{"multi %w", func(f, c error) error { return fmt.Errorf("%w; %w", f, c) }},
	} {
		t.Run(comb.name, func(t *testing.T) {
			srv, _, failures := truncatingServer(t, "completion", http.StatusBadRequest)
			c, _ := newAckClient(t, srv.URL)
			stale := &Job{key: "9", retries: 3, leaseToken: "tok-a"}
			job := &Job{key: "9", retries: 3, leaseToken: "tok-b"}
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, _ *Job) (map[string]any, error) {
				foreign := c.CompleteActivatedJob(ctx, stale, nil)
				reqURL := srv.URL + "/v2/jobs/9/completion"
				current := &testSDKRequestError{err: &url.Error{Op: "Post", URL: reqURL, Err: context.DeadlineExceeded},
					method: http.MethodPost, url: reqURL}
				return nil, comb.f(foreign, current)
			}, job, c.resolveJobCommandRetry(nil))
			if err == nil {
				t.Fatal("handler returned nil")
			}
			c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
			if got := failures.Load(); got != 0 {
				t.Fatalf("failJob sent %d times, want 0", got)
			}
		})
	}
}

// A generated CompleteJob 400 traced for another activation (lease A), joined
// with an untraced completion timeout of this activation (lease B), must not
// lead to failJob: the foreign trace is excluded per request, not for the
// whole join.
func TestForeignGeneratedTracedJoinedWithCurrentUntracedNeverFailsJob(t *testing.T) {
	for _, comb := range []struct {
		name string
		f    func(foreign, current error) error
	}{
		{"join foreign first", func(f, c error) error { return errors.Join(f, c) }},
		{"join current first", func(f, c error) error { return errors.Join(c, f) }},
		{"wrapped join", func(f, c error) error { return fmt.Errorf("h: %w", errors.Join(f, c)) }},
		{"multi %w", func(f, c error) error { return fmt.Errorf("%w; %w", f, c) }},
	} {
		t.Run(comb.name, func(t *testing.T) {
			srv := newAckServer(t, http.StatusBadRequest)
			c, _ := newAckClient(t, srv.URL)
			jc := c.resolveJobCommandRetry(nil)
			first := &Job{key: "9", retries: 3, leaseToken: "tok-a"}
			var foreign error
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				foreign = c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{})
				return nil, foreign
			}, first, jc)
			if foreign == nil {
				t.Fatal("generated completion succeeded, want 400")
			}
			c.restAck(context.Background(), first, vars, err, jc)
			before := srv.failures.Load()

			second := &Job{key: "9", retries: 3, leaseToken: "tok-b"}
			vars, err = c.invokeHandler(context.Background(), func(ctx context.Context, _ *Job) (map[string]any, error) {
				reqURL := srv.URL + "/v2/jobs/9/completion"
				current := &testSDKRequestError{err: &url.Error{Op: "Post", URL: reqURL, Err: context.DeadlineExceeded},
					method: http.MethodPost, url: reqURL}
				return nil, comb.f(foreign, current)
			}, second, jc)
			c.restAck(context.Background(), second, vars, err, jc)
			if got := srv.failures.Load() - before; got != 0 {
				t.Fatalf("failJob sent %d times for activation 2, want 0", got)
			}
		})
	}
}

// The foreign error is recorded in this activation's own trace (a completion
// sent with lease A's token from activation B's handler), so the trace reports
// it as another activation's. It must be excluded per request: the current
// activation's untraced command error joined with it is still attributed as
// an own job-command error and no failJob is sent.
func TestForeignTracedInSameTraceJoinedWithCurrentUntracedIsOwn(t *testing.T) {
	for _, comb := range []struct {
		name string
		f    func(foreign, current error) error
	}{
		{"join foreign first", func(f, c error) error { return errors.Join(f, c) }},
		{"join current first", func(f, c error) error { return errors.Join(c, f) }},
		{"wrapped join", func(f, c error) error { return fmt.Errorf("h: %w", errors.Join(f, c)) }},
		{"multi %w", func(f, c error) error { return fmt.Errorf("%w; %w", f, c) }},
	} {
		t.Run(comb.name, func(t *testing.T) {
			srv := newAckServer(t, http.StatusBadRequest)
			c, _ := newAckClient(t, srv.URL)
			jc := c.resolveJobCommandRetry(nil)
			job := &Job{key: "9", retries: 3, leaseToken: "tok-b"}
			tokA := JobLeaseToken("tok-a")
			var foreign error
			var marked error
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, _ *Job) (map[string]any, error) {
				foreign = c.CompleteJob(ctx, JobKey("9"), JobCompletionRequest{JobLeaseToken: *NewNullableJobLeaseToken(&tokA)})
				if foreign == nil {
					t.Fatal("foreign completion succeeded, want 400")
				}
				reqURL := srv.URL + "/v2/jobs/9/completion"
				current := &testSDKRequestError{err: &url.Error{Op: "Post", URL: reqURL, Err: context.DeadlineExceeded},
					method: http.MethodPost, url: reqURL}
				return nil, comb.f(foreign, current)
			}, job, jc)
			marked = err
			if _, own := ownJobCommandErr(marked, job); !own {
				t.Fatalf("joined error not marked as own job command: %v", marked)
			}
			before := srv.failures.Load()
			c.restAck(context.Background(), job, vars, err, jc)
			if got := srv.failures.Load() - before; got != 0 {
				t.Fatalf("failJob sent %d times, want 0", got)
			}
		})
	}
}
