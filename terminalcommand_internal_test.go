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

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v10/client"
	"github.com/camunda/orchestration-cluster-api-go/v10/internal/retry"
)

// Camunda/orchestration-cluster-api-go#252: a job activation gets at most one
// terminal command, even when an earlier command's outcome is unknown, however
// the handler and the worker interleave.

func totalCommands(s *ackServer) int32 {
	return s.completions.Load() + s.failures.Load() + s.errorsN.Load()
}

// A second terminal command from the handler, after one that may have been
// applied, is refused before anything is sent; the worker then sends nothing.
func TestSecondHandlerTerminalCommandIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		first  func(ctx context.Context, c *CamundaClient, j *Job) error
		second func(ctx context.Context, c *CamundaClient, j *Job) error
	}{
		{"unknown complete then fail (helpers)", http.StatusGatewayTimeout,
			func(ctx context.Context, c *CamundaClient, j *Job) error { return c.CompleteActivatedJob(ctx, j, nil) },
			func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.FailActivatedJob(ctx, j, errors.New("boom"))
			}},
		{"unknown fail then throw (generated)", http.StatusGatewayTimeout,
			func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.FailJob(ctx, JobKey(j.key), JobFailRequest{})
			},
			func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.ThrowJobError(ctx, JobKey(j.key), JobErrorRequest{ErrorCode: "E"})
			}},
		{"completed then completed again", http.StatusNoContent,
			func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{})
			},
			func(ctx context.Context, c *CamundaClient, j *Job) error { return c.CompleteActivatedJob(ctx, j, nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAckServer(t, tc.status)
			c, logs := newAckClient(t, srv.URL)
			job := &Job{key: "9", retries: 3}
			var secondErr error
			var afterFirst int32
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				_ = tc.first(ctx, c, j)
				afterFirst = totalCommands(srv)
				secondErr = tc.second(ctx, c, j)
				return nil, secondErr
			}, job, c.resolveJobCommandRetry(nil))
			if !errors.Is(secondErr, ErrTerminalCommandRefused) {
				t.Fatalf("second command error = %v, want ErrTerminalCommandRefused", secondErr)
			}
			c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
			if got := totalCommands(srv); got != afterFirst {
				t.Fatalf("requests after the first command = %d, want 0", got-afterFirst)
			}
			// The refused command sent nothing, so no failure is logged for it.
			if n := countLines(logs.String(), "[WARN] camunda job 9: throwError"); n != 0 {
				t.Fatalf("refused command logged %d line(s):\n%s", n, logs.String())
			}

		})
	}
}

// gatedServer holds every job command until release is closed.
func gatedServer(t *testing.T, status int) (*httptest.Server, *atomic.Int32, chan struct{}, chan struct{}) {
	t.Helper()
	var n atomic.Int32
	arrived := make(chan struct{}, 16)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/jobs/") {
			n.Add(1)
			if !strings.HasSuffix(r.URL.Path, "/completion") {
				n.Add(1000) // any non-completion command is counted loudly
			}
			select {
			case arrived <- struct{}{}:
			default:
			}
			<-release
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		srv.Close()
	})
	return srv, &n, arrived, release
}

// Two concurrent handler commands for the same job: only one is sent.
func TestConcurrentHandlerTerminalCommandsSendOne(t *testing.T) {
	srv, n, arrived, release := gatedServer(t, http.StatusNoContent)
	c, _ := newAckClient(t, srv.URL)
	job := &Job{key: "9", retries: 3}
	var refused error
	_, _ = c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		var wg sync.WaitGroup
		wg.Add(1)
		go func() { defer wg.Done(); _ = c.CompleteActivatedJob(ctx, j, nil) }()
		<-arrived // the first command is in flight
		refused = c.FailActivatedJob(ctx, j, errors.New("boom"))
		close(release)
		wg.Wait()
		return nil, nil
	}, job, c.resolveJobCommandRetry(nil))
	if !errors.Is(refused, ErrTerminalCommandRefused) {
		t.Fatalf("concurrent command error = %v, want ErrTerminalCommandRefused", refused)
	}
	if got := n.Load(); got != 1 {
		t.Fatalf("job commands sent = %d, want 1", got)
	}
}

// A handler command still in flight when the handler returns decides the job:
// the worker sends nothing, and a command the handler sends after returning is
// refused.
func TestInFlightHandlerCommandSuppressesWorkerAck(t *testing.T) {
	srv, n, arrived, release := gatedServer(t, http.StatusGatewayTimeout)
	c, _ := newAckClient(t, srv.URL)
	job := &Job{key: "9", retries: 3}
	var hctx context.Context
	done := make(chan struct{})
	vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		hctx = ctx
		go func() { defer close(done); _ = c.CompleteActivatedJob(ctx, j, nil) }()
		<-arrived
		return nil, nil // returns while the completion is in flight
	}, job, c.resolveJobCommandRetry(nil))
	if !errors.Is(err, errHandlerAcknowledged) {
		t.Fatalf("invokeHandler error = %v, want the handler-acknowledged marker", err)
	}
	c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
	if late := c.FailActivatedJob(hctx, job, errors.New("late")); !errors.Is(late, ErrTerminalCommandRefused) {
		t.Fatalf("late command error = %v, want ErrTerminalCommandRefused", late)
	}
	close(release)
	<-done
	// Only the handler's completion (and its own retries) reached the server.
	if got := n.Load(); got < 1 || got > 4 {
		t.Fatalf("job commands sent = %d, want only the handler's completion attempts", got)
	}
}

// A WorkerOption shared by several workers gives each its own copy, and the
// handler context carries the resolved configuration by value.
func TestSharedWorkerJobCommandRetryOptionIsCopied(t *testing.T) {
	c, _ := newAckClient(t, "http://127.0.0.1:1")
	opt := WithWorkerJobCommandRetry(JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryWithinLease})
	a := c.NewJobWorker("a", nil, opt)
	b := c.NewJobWorker("b", nil, opt)
	if a.jobCommandRetry == b.jobCommandRetry {
		t.Fatal("workers share one override")
	}
	sopt := WithStreamJobCommandRetry(JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryWithinLease})
	sa := c.NewStreamJobWorker("a", nil, sopt)
	sb := c.NewStreamJobWorker("b", nil, sopt)
	if sa.jobCommandRetry == sb.jobCommandRetry {
		t.Fatal("stream workers share one override")
	}
	var seen any
	_, _ = c.invokeHandler(context.Background(), func(ctx context.Context, _ *Job) (map[string]any, error) {
		seen = ctx.Value(workerJobCommandRetryKey{})
		return nil, nil
	}, &Job{key: "1"}, a.jobCmd)
	if got, ok := seen.(JobCommandRetryConfig); !ok || got != a.jobCmd {
		t.Fatalf("handler context carries %#v, want the value %+v", seen, a.jobCmd)
	}
}

// A handler that sends a terminal command (applied or with an unknown outcome)
// and then panics must not make the worker send failJob as a second command.
func TestHandlerPanicAfterTerminalCommandSendsNoFailJob(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		send   func(ctx context.Context, c *CamundaClient, j *Job) error
	}{
		{"completed (helper)", http.StatusNoContent,
			func(ctx context.Context, c *CamundaClient, j *Job) error { return c.CompleteActivatedJob(ctx, j, nil) }},
		{"completed (generated)", http.StatusNoContent,
			func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{})
			}},
		{"unknown outcome complete", http.StatusGatewayTimeout,
			func(ctx context.Context, c *CamundaClient, j *Job) error { return c.CompleteActivatedJob(ctx, j, nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAckServer(t, tc.status)
			c, _ := newAckClient(t, srv.URL)
			job := &Job{key: "9", retries: 3}
			var afterFirst int32
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				_ = tc.send(ctx, c, j)
				afterFirst = totalCommands(srv)
				panic("after complete")
			}, job, c.resolveJobCommandRetry(nil))
			if !errors.Is(err, ErrHandlerPanic) {
				t.Errorf("error = %v, want it to match ErrHandlerPanic", err)
			}
			c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
			if got := totalCommands(srv); got != afterFirst {
				t.Fatalf("worker sent %d command(s) after the handler's own", got-afterFirst)
			}
			if srv.failures.Load() != 0 {
				t.Fatalf("failJob sent %d time(s)", srv.failures.Load())
			}
		})
	}
}

// A terminal command the handler sent for its own job outside the traced
// context (so no trace saw it) whose outcome is unknown must never be followed
// by failJob, and the unknown outcome must be logged as a warning, not dropped.
// A not-applied (pre-send) error is still the handler's own command: no
// follow-up either, and it is logged as a failure.
func TestUntracedOwnJobCommandErrorNeverLeadsToFailJob(t *testing.T) {
	for _, tc := range []struct {
		name, kind, key string
		cause           error
		apiStatus       int // when set, the handler returns an *APIError instead
		wantWarn        bool
		wantFail        bool
		method          string // request method; empty means POST
		base            string // request base URL; empty means the cluster's
		notSDK          bool   // the transport error is from the handler's own HTTP call, not the SDK's
	}{
		{"complete timeout", "completion", "9", context.DeadlineExceeded, 0, true, false, "", "", false},
		{"fail reset", "failure", "9", errors.New("connection reset by peer"), 0, true, false, "", "", false},
		{"throw timeout", "error", "9", context.DeadlineExceeded, 0, true, false, "", "", false},
		{"other job's command", "completion", "10", context.DeadlineExceeded, 0, false, true, "", "", false},
		{"not a job command", "variables", "9", context.DeadlineExceeded, 0, false, true, "", "", false},
		{"complete 500", "completion", "9", nil, 500, true, false, "", "", false},
		{"fail 502", "failure", "9", nil, 502, true, false, "", "", false},
		{"throw 500", "error", "9", nil, 500, true, false, "", "", false},
		{"complete 400", "completion", "9", nil, 400, false, false, "", "", false},
		{"other job's complete 500", "completion", "10", nil, 500, false, true, "", "", false},
		{"GET complete timeout", "completion", "9", context.DeadlineExceeded, 0, false, true, http.MethodGet, "", false},
		{"GET complete 500", "completion", "9", nil, 500, false, true, http.MethodGet, "", false},
		{"PUT fail reset", "failure", "9", errors.New("reset"), 0, false, true, http.MethodPut, "", false},
		{"other host complete timeout", "completion", "9", context.DeadlineExceeded, 0, false, true, "", "http://other.example:8080/v2", false},
		{"other host complete 500", "completion", "9", nil, 500, false, true, "", "http://other.example:8080/v2", false},
		{"other base path complete 500", "completion", "9", nil, 500, false, true, "", "/proxy/v2", false},
		{"other scheme complete 500", "completion", "9", nil, 500, false, true, "", "https://", false},
		{"non-SDK call complete timeout", "completion", "9", context.DeadlineExceeded, 0, false, true, "", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAckServer(t, http.StatusNoContent)
			c, buf := newAckClient(t, srv.URL)
			job := &Job{key: "9", retries: 3}
			base := srv.URL + "/v2"
			switch {
			case strings.HasPrefix(tc.base, "http://"):
				base = tc.base
			case tc.base == "https://":
				base = "https://" + strings.TrimPrefix(srv.URL, "http://") + "/v2"
			case tc.base != "":
				base = srv.URL + tc.base
			}
			reqURL := base + "/jobs/" + tc.key + "/" + tc.kind
			method := tc.method
			if method == "" {
				method = http.MethodPost
			}
			op := method[:1] + strings.ToLower(method[1:])
			var cause error = &url.Error{Op: op, URL: reqURL, Err: tc.cause}
			if !tc.notSDK {
				// The generated client's choke point attributes the error to its request.
				cause = &testSDKRequestError{err: cause, method: method, url: reqURL}
			}
			herr := fmt.Errorf("handler: %w", cause)
			if tc.apiStatus != 0 {
				herr = fmt.Errorf("handler: %w", &APIError{Status: tc.apiStatus, requestURL: reqURL, requestMethod: method})
			}
			vars, err := c.invokeHandler(context.Background(), func(context.Context, *Job) (map[string]any, error) {
				return nil, herr
			}, job, c.resolveJobCommandRetry(nil))
			c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
			if got := srv.failures.Load() == 1; got != tc.wantFail {
				t.Fatalf("failJob sent = %v, want %v", got, tc.wantFail)
			}
			if got := countLines(buf.String(), "outcome unknown"); (got == 1) != tc.wantWarn || got > 1 {
				t.Fatalf("unknown-outcome warnings = %d, want warn=%v; log:\n%s", got, tc.wantWarn, buf.String())
			}
		})
	}
}

// An HTTP error response records its request URL, so an untraced job
// command's *APIError can be recognised.
func TestWrapErrorRecordsRequestURL(t *testing.T) {
	req, _ := http.NewRequest(http.MethodPost, "http://h/v2/jobs/9/completion", nil)
	c := &CamundaClient{}
	err := c.wrapError(&http.Response{StatusCode: 500, Request: req}, &camundaapi.GenericOpenAPIError{})
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.requestURL != "http://h/v2/jobs/9/completion" || apiErr.requestMethod != http.MethodPost {
		t.Fatalf("got %#v", err)
	}
}

// A handler's HTTP call to another service that serves a job-command-like path
// and fails is an ordinary handler failure: the worker fails the job.
func TestOtherServiceJobCommandPathFailureFailsJob(t *testing.T) {
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(other.Close)
	srv := newAckServer(t, http.StatusNoContent)
	c, _ := newAckClient(t, srv.URL)
	job := &Job{key: "9", retries: 3}
	vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, _ *Job) (map[string]any, error) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, other.URL+"/v2/jobs/9/completion", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return nil, err
		}
		_ = resp.Body.Close()
		return nil, &APIError{Status: resp.StatusCode, requestURL: req.URL.String(), requestMethod: req.Method}
	}, job, c.resolveJobCommandRetry(nil))
	c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
	if srv.failures.Load() != 1 {
		t.Fatalf("failJob sent %d times, want 1", srv.failures.Load())
	}
}

// testSDKRequestError stands in for the generated client's attribution of a
// post-send error to the request it sent (client.sdkRequestError).
type testSDKRequestError struct {
	err         error
	method, url string
}

func (e *testSDKRequestError) Error() string                    { return e.err.Error() }
func (e *testSDKRequestError) Unwrap() error                    { return e.err }
func (e *testSDKRequestError) SDKRequest() (method, url string) { return e.method, e.url }

// Camunda/orchestration-cluster-api-go#288: a local refusal is keyed by the
// activation it targeted. A refusal of a command on an earlier activation of
// the same job key (sent through that activation's *Job or context) never
// suppresses the automatic acknowledgement of a later activation.
func TestRefusalOnPreviousActivationDoesNotSuppressReactivatedAck(t *testing.T) {
	for _, tc := range []struct {
		name   string
		tokens [2]string
		stale  func(oldCtx context.Context, c *CamundaClient, old *Job) error
	}{
		{"helper with the previous *Job", [2]string{"", ""},
			func(_ context.Context, c *CamundaClient, old *Job) error {
				return c.CompleteActivatedJob(context.Background(), old, nil)
			}},
		{"helper with the previous *Job (leased)", [2]string{"lease-a", "lease-b"},
			func(_ context.Context, c *CamundaClient, old *Job) error {
				return c.FailActivatedJob(context.Background(), old, errors.New("stale"))
			}},
		{"generated with the previous context", [2]string{"", ""},
			func(oldCtx context.Context, c *CamundaClient, old *Job) error {
				return c.CompleteJob(oldCtx, JobKey(old.key), JobCompletionRequest{})
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAckServer(t, http.StatusNoContent)
			c, _ := newAckClient(t, srv.URL)
			jc := c.resolveJobCommandRetry(nil)

			// Activation 1: the handler completes its job; the worker seals it.
			first := &Job{key: "9", retries: 3, leaseToken: tc.tokens[0]}
			var oldCtx context.Context
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				oldCtx = ctx
				return nil, c.CompleteActivatedJob(ctx, j, nil)
			}, first, jc)
			c.restAck(context.Background(), first, vars, err, jc)
			if got := totalCommands(srv); got != 1 {
				t.Fatalf("commands after activation 1 = %d, want 1", got)
			}

			// Activation 2 of the same job key: the handler sends a command
			// on the previous activation, which is refused, and returns it.
			second := &Job{key: "9", retries: 3, leaseToken: tc.tokens[1]}
			var refused error
			vars, err = c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				refused = tc.stale(oldCtx, c, first)
				return nil, refused
			}, second, jc)
			if !errors.Is(refused, ErrTerminalCommandRefused) {
				t.Fatalf("stale command error = %v, want ErrTerminalCommandRefused", refused)
			}
			c.restAck(context.Background(), second, vars, err, jc)
			// The worker still acknowledges activation 2 (with failJob, as
			// its handler returned an error).
			if got := totalCommands(srv); got != 2 {
				t.Fatalf("commands after activation 2 = %d, want 2 (the automatic acknowledgement)", got)
			}
			if srv.failures.Load() != 1 {
				t.Fatalf("failJob sent %d time(s), want 1", srv.failures.Load())
			}
		})
	}
}

// A helper's HTTP-error result saved from an earlier activation (its nested
// *APIError records the job's own command URL) and returned by a later
// activation of the same job key is not the later activation's own command
// error: the worker still acknowledges the later activation. The variants
// cover the saved error returned as is, wrapped, and joined with an error of
// the later activation's own command.
func TestSavedHTTPErrorHelperFromPreviousActivationDoesNotSuppressAck(t *testing.T) {
	for _, tc := range []struct {
		name    string
		tokens  [2]string
		wrap    func(saved error, c *CamundaClient, ctx context.Context, j *Job) error
		wantCmd int32 // commands sent in activation 2, incl. the handler's
		wantOwn bool  // activation 2's error is its own command error
	}{
		{"as is", [2]string{"", ""}, func(saved error, _ *CamundaClient, _ context.Context, _ *Job) error { return saved }, 1, false},
		{"as is (leased)", [2]string{"lease-a", "lease-b"}, func(saved error, _ *CamundaClient, _ context.Context, _ *Job) error { return saved }, 1, false},
		{"wrapped", [2]string{"", ""}, func(saved error, _ *CamundaClient, _ context.Context, _ *Job) error {
			return fmt.Errorf("handler: %w", saved)
		}, 1, false},
		{"joined with own command error", [2]string{"", ""}, func(saved error, c *CamundaClient, ctx context.Context, j *Job) error {
			return errors.Join(saved, c.CompleteActivatedJob(ctx, j, nil))
		}, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAckServer(t, http.StatusBadRequest)
			c, _ := newAckClient(t, srv.URL)
			jc := c.resolveJobCommandRetry(nil)

			first := &Job{key: "9", retries: 3, leaseToken: tc.tokens[0]}
			var saved error
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				saved = c.CompleteActivatedJob(ctx, j, nil)
				return nil, saved
			}, first, jc)
			c.restAck(context.Background(), first, vars, err, jc)
			before := totalCommands(srv)
			if before != 1 {
				t.Fatalf("commands after activation 1 = %d, want 1", before)
			}

			second := &Job{key: "9", retries: 3, leaseToken: tc.tokens[1]}
			vars, err = c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				return nil, tc.wrap(saved, c, ctx, j)
			}, second, jc)
			if _, own := ownJobCommandErr(err, second); own != tc.wantOwn {
				t.Fatalf("own job-command error = %v, want %v (err %v)", own, tc.wantOwn, err)
			}
			c.restAck(context.Background(), second, vars, err, jc)
			if got := totalCommands(srv) - before; got != tc.wantCmd {
				t.Fatalf("commands in activation 2 = %d, want %d", got, tc.wantCmd)
			}
		})
	}
}

// Pruning another activation's saved command error serves attribution only:
// when nothing in the handler error is the current activation's own command
// error, the handler's error comes back unchanged, keeping its context.
func TestSavedForeignErrorKeepsHandlerContext(t *testing.T) {
	srv := newAckServer(t, http.StatusBadRequest)
	c, _ := newAckClient(t, srv.URL)
	jc := c.resolveJobCommandRetry(nil)
	first := &Job{key: "9", retries: 3}
	var saved error
	_, _ = c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		saved = c.CompleteActivatedJob(ctx, j, nil)
		return nil, saved
	}, first, jc)
	second := &Job{key: "9", retries: 3}
	business := errors.New("business failure")
	_, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		return nil, fmt.Errorf("order 123 processing: %w", errors.Join(saved, business))
	}, second, jc)
	if err == nil || !strings.Contains(err.Error(), "order 123 processing") || !errors.Is(err, business) {
		t.Fatalf("handler error lost its context: %v", err)
	}
	if _, own := ownJobCommandErr(err, second); own {
		t.Fatalf("foreign saved error attributed to activation 2: %v", err)
	}
}

// An own command error joined with a saved foreign one keeps the handler's
// message, but unwrapping never reaches the foreign activation's error again.
func TestOwnErrorJoinedWithForeignUnwrapsPruned(t *testing.T) {
	srv := newAckServer(t, http.StatusBadRequest)
	c, _ := newAckClient(t, srv.URL)
	jc := c.resolveJobCommandRetry(nil)
	first := &Job{key: "9", retries: 3}
	var saved error
	_, _ = c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		saved = c.CompleteActivatedJob(ctx, j, nil)
		return nil, saved
	}, first, jc)
	second := &Job{key: "9", retries: 3}
	_, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		own := c.CompleteActivatedJob(ctx, j, nil)
		return nil, fmt.Errorf("order 123: %w", errors.Join(saved, own))
	}, second, jc)
	if err == nil || !strings.Contains(err.Error(), "order 123") {
		t.Fatalf("handler context lost: %v", err)
	}
	var walk func(error)
	walk = func(e error) {
		if e == nil {
			return
		}
		if e == saved {
			t.Fatalf("foreign activation error reachable by unwrapping: %v", err)
		}
		if jce, ok := e.(*jobCommandError); ok && jce.activation != nil && jce.activation != second.ledger {
			t.Fatalf("foreign jobCommandError reachable by unwrapping: %v", err)
		}
		switch u := e.(type) {
		case interface{ Unwrap() []error }:
			for _, x := range u.Unwrap() {
				walk(x)
			}
		case interface{ Unwrap() error }:
			walk(u.Unwrap())
		}
	}
	walk(err)
}

// An unfenced FailJob sent with context.Background() through the SDK chain
// whose redirect body is cut short is refused on the resend hop; the refusal
// keeps the unknown outcome, so the worker sends no automatic failJob.
func TestTruncatedRedirectRefusalSuppressesAutomaticFailJob(t *testing.T) {
	var moved, failures atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v2/jobs/9/failure" && failures.Add(1) == 1:
			w.Header().Set("Location", "/moved/v2/jobs/9/failure")
			w.Header().Set("Content-Length", "100")
			w.WriteHeader(http.StatusTemporaryRedirect)
			_, _ = w.Write([]byte("short"))
			if hj, ok := w.(http.Hijacker); ok {
				conn, _, _ := hj.Hijack()
				_ = conn.Close()
			}
		case strings.HasPrefix(r.URL.Path, "/moved/"):
			moved.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()
	c, _ := newAckClient(t, srv.URL)
	job := &Job{key: "9", retries: 3}
	vars, err := c.invokeHandler(context.Background(), func(context.Context, *Job) (map[string]any, error) {
		return nil, c.FailJob(context.Background(), JobKey("9"), JobFailRequest{})
	}, job, c.resolveJobCommandRetry(nil))
	c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
	if moved.Load() != 0 || failures.Load() != 1 {
		t.Fatalf("moved %d failures %d, want the hop refused and no automatic failJob", moved.Load(), failures.Load())
	}
}

// testLeasedRequestError is a testSDKRequestError that also records the
// lease token its request carried.
type testLeasedRequestError struct {
	testSDKRequestError
	token string
}

func (e *testLeasedRequestError) SDKRequestLeaseToken() (string, bool) { return e.token, true }

// A joined error is attributed branch by branch: a foreign activation's
// request error joined in either order with this activation's own unknown
// outcome command error must still mark the own command (no failJob).
func TestJoinedLeaseErrorsAttributedPerBranch(t *testing.T) {
	srv := newAckServer(t, http.StatusNoContent)
	c, _ := newAckClient(t, srv.URL)
	base := v2BaseURL(c.cfg.RestAddress, c.cfg.ExactRestAddress)
	job := &Job{key: "9", retries: 3, leaseToken: "lease-a"}
	mk := func(token string) error {
		return &testLeasedRequestError{testSDKRequestError{err: errors.New("connection reset"),
			method: http.MethodPost, url: base + "/jobs/9/completion"}, token}
	}
	for name, err := range map[string]error{
		"foreign first": errors.Join(mk("lease-b"), mk("lease-a")),
		"own first":     errors.Join(mk("lease-a"), mk("lease-b")),
		"wrapped":       fmt.Errorf("handler: %w", errors.Join(mk("lease-b"), mk("lease-a"))),
		// A joined transport error inside one attributed request is that
		// request's error as a unit.
		"joined transport": &testLeasedRequestError{testSDKRequestError{err: errors.Join(errors.New("connection reset"), errors.New("cleanup failed")),
			method: http.MethodPost, url: base + "/jobs/9/completion"}, "lease-a"},
		"joined transport untokened": fmt.Errorf("h: %w", &testSDKRequestError{err: errors.Join(errors.New("reset"), errors.New("cleanup")),
			method: http.MethodPost, url: base + "/jobs/9/completion"}),
	} {
		got := c.markUntracedJobCommandErr(err, job, nil)
		jce, ok := got.(*jobCommandError)
		if !ok || !jce.unknown {
			t.Errorf("%s: got %#v, want own unknown-outcome jobCommandError", name, got)
		}
	}
	// Another job's helper error joined first must not end the search
	// before this job's own unknown-outcome command error.
	other := &jobCommandError{command: "completeJob", jobKey: "8", err: errors.New("other")}
	got := c.markUntracedJobCommandErr(errors.Join(other, mk("lease-a")), job, nil)
	if jce, ok := got.(*jobCommandError); !ok || jce.jobKey != "9" || !jce.unknown {
		t.Errorf("foreign helper first: got %#v, want own unknown-outcome jobCommandError", got)
	}
	// A shared own helper error joined in is attributed by the traced path
	// without mutating it: setting its display to the join would make
	// Error() recurse forever.
	own := &jobCommandError{command: "completeJob", jobKey: "9", leaseToken: "lease-a", err: errors.New("own")}
	joined := errors.Join(own, errors.New("cleanup"))
	got = c.markTracedJobCommandErr(joined, job, &retry.CommandTrace{})
	if own.display != nil {
		t.Errorf("shared helper error mutated")
	}
	if _, ok := ownJobCommandErr(got, job); !ok || got.Error() != joined.Error() {
		t.Errorf("own helper join: got %#v", got)
	}
	if got := c.markUntracedJobCommandErr(errors.Join(mk("lease-b"), errors.New("x")), job, nil); got != nil {
		if _, own := got.(*jobCommandError); own {
			t.Errorf("foreign-only join marked as own command error")
		}
	}
}

type attributedTestErr struct{ error }

func (attributedTestErr) Unwrap() error { return &camundaapi.GenericOpenAPIError{} }
func (attributedTestErr) SDKRequest() (string, string) {
	return http.MethodPost, "http://h/v2/jobs/9/completion"
}
func (attributedTestErr) SDKRequestLeaseToken() (string, bool) { return "lease-1", true }

// After a followed redirect resp.Request is the final hop; the error's own
// request attribution (original URL and lease token) must win.
func TestWrapErrorPrefersSDKRequestAttributionOverRedirectHop(t *testing.T) {
	final, _ := http.NewRequest(http.MethodPost, "http://other/base/v2/jobs/9/completion", nil)
	c := &CamundaClient{}
	err := c.wrapError(&http.Response{StatusCode: 500, Request: final}, attributedTestErr{errors.New("500")})
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.requestURL != "http://h/v2/jobs/9/completion" ||
		apiErr.requestMethod != http.MethodPost || apiErr.requestLeaseToken != "lease-1" || !apiErr.requestTokenKnown {
		t.Fatalf("got %#v", err)
	}
}

// Camunda/orchestration-cluster-api-go#298: an error that joins a refusal of a
// command on an earlier activation with an error of this activation's own
// command (whose outcome is unknown or applied) must not lead to failJob: the
// stale part must not hide the current one from attribution. A joined error
// with no part from this activation's own command still gets failJob.
func TestJoinedStaleRefusalAndCurrentErrorNeverLeadsToFailJob(t *testing.T) {
	untraced := func(srvURL, kind string, apiStatus int) error {
		reqURL := srvURL + "/v2/jobs/9/" + kind
		if apiStatus != 0 {
			return &APIError{Status: apiStatus, requestURL: reqURL, requestMethod: http.MethodPost}
		}
		return &testSDKRequestError{err: &url.Error{Op: "Post", URL: reqURL, Err: context.DeadlineExceeded},
			method: http.MethodPost, url: reqURL}
	}
	for _, tc := range []struct {
		name     string
		combine  func(stale, current error) error
		current  func(srvURL string) error
		wantFail bool
	}{
		{"join stale first, complete timeout", func(s, c error) error { return errors.Join(s, c) },
			func(u string) error { return untraced(u, "completion", 0) }, false},
		{"join current first, complete timeout", func(s, c error) error { return errors.Join(c, s) },
			func(u string) error { return untraced(u, "completion", 0) }, false},
		{"join stale first, fail 502", func(s, c error) error { return errors.Join(s, c) },
			func(u string) error { return untraced(u, "failure", 502) }, false},
		{"wrapped join, throw timeout", func(s, c error) error { return fmt.Errorf("handler: %w", errors.Join(s, c)) },
			func(u string) error { return untraced(u, "error", 0) }, false},
		{"join of wrapped parts", func(s, c error) error {
			return errors.Join(fmt.Errorf("old: %w", s), fmt.Errorf("new: %w", c))
		}, func(u string) error { return untraced(u, "completion", 500) }, false},
		{"nested join", func(s, c error) error { return errors.Join(errors.New("x"), errors.Join(s, c)) },
			func(u string) error { return untraced(u, "completion", 0) }, false},
		{"multi %w", func(s, c error) error { return fmt.Errorf("%w; %w", s, c) },
			func(u string) error { return untraced(u, "completion", 0) }, false},
		{"join stale with plain handler error", func(s, c error) error { return errors.Join(s, c) },
			func(string) error { return errors.New("business failure") }, true},
		{"join stale with other job's command", func(s, c error) error { return errors.Join(s, c) },
			func(u string) error {
				reqURL := u + "/v2/jobs/10/completion"
				return &testSDKRequestError{err: context.DeadlineExceeded, method: http.MethodPost, url: reqURL}
			}, true},
	} {
		for _, generated := range []bool{false, true} {
			name := tc.name
			if generated {
				name += ", stale saved-context generated call"
			}
			t.Run(name, func(t *testing.T) {
				srv := newAckServer(t, http.StatusNoContent)
				c, _ := newAckClient(t, srv.URL)
				jc := c.resolveJobCommandRetry(nil)

				first := &Job{key: "9", retries: 3}
				var oldCtx context.Context
				vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
					oldCtx = ctx
					return nil, c.CompleteActivatedJob(ctx, j, nil)
				}, first, jc)
				c.restAck(context.Background(), first, vars, err, jc)

				second := &Job{key: "9", retries: 3}
				vars, err = c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
					var stale error
					if generated {
						// A refusal from the generated client is an SDK-request
						// wrapper, not a foreign jobCommandError.
						stale = c.CompleteJob(oldCtx, JobKey(first.key), JobCompletionRequest{})
					} else {
						stale = c.CompleteActivatedJob(context.Background(), first, nil)
					}
					if !errors.Is(stale, ErrTerminalCommandRefused) {
						t.Fatalf("stale command error = %v, want ErrTerminalCommandRefused", stale)
					}
					return nil, tc.combine(stale, tc.current(srv.URL))
				}, second, jc)
				c.restAck(context.Background(), second, vars, err, jc)
				if got := srv.failures.Load() == 1; got != tc.wantFail {
					t.Fatalf("failJob sent = %v, want %v", got, tc.wantFail)
				}
			})
		}
	}
}

// A *jobCommandError saved from an earlier activation keeps that activation's
// identity when joined with a stale refusal: the URL fallback must not
// reattribute its HTTP error to the current activation, which sent no command
// and still gets its automatic failJob.
func TestJoinedStaleRefusalAndSavedForeignErrorStillFailsJob(t *testing.T) {
	for _, tc := range []struct {
		name    string
		combine func(stale, saved error) error
	}{
		{"join", func(s, v error) error { return errors.Join(s, v) }},
		{"join saved first", func(s, v error) error { return errors.Join(v, s) }},
		{"wrapped saved", func(s, v error) error { return errors.Join(s, fmt.Errorf("old: %w", v)) }},
		{"wrapped join", func(s, v error) error { return fmt.Errorf("h: %w", errors.Join(s, v)) }},
		{"multi %w", func(s, v error) error { return fmt.Errorf("%w; %w", s, v) }},
		{"saved alone", func(_, v error) error { return v }},
		{"nested join", func(s, v error) error { return errors.Join(s, errors.Join(v, errors.New("business failure"))) }},
		{"nested join saved last", func(s, v error) error { return errors.Join(s, errors.Join(errors.New("business failure"), v)) }},
		{"wrapped nested join", func(s, v error) error {
			return fmt.Errorf("h: %w", errors.Join(s, fmt.Errorf("w: %w", errors.Join(v, errors.New("b")))))
		}},
		{"nested multi %w", func(s, v error) error { return errors.Join(s, fmt.Errorf("%w; %w", v, errors.New("b"))) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAckServer(t, http.StatusNoContent)
			c, _ := newAckClient(t, srv.URL)
			jc := c.resolveJobCommandRetry(nil)

			first := &Job{key: "9", retries: 3}
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				return nil, c.CompleteActivatedJob(ctx, j, nil)
			}, first, jc)
			c.restAck(context.Background(), first, vars, err, jc)
			reqURL := srv.URL + "/v2/jobs/9/completion"
			saved := &jobCommandError{command: "completeJob", jobKey: "9", activation: first.ledger,
				err: &APIError{Status: http.StatusBadRequest, requestURL: reqURL, requestMethod: http.MethodPost}, logged: true}
			if first.ledger == nil {
				t.Fatal("first activation has no ledger")
			}

			second := &Job{key: "9", retries: 3}
			vars, err = c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				stale := c.CompleteActivatedJob(context.Background(), first, nil)
				return nil, tc.combine(stale, saved)
			}, second, jc)
			c.restAck(context.Background(), second, vars, err, jc)
			if got := srv.failures.Load(); got != 1 {
				t.Fatalf("failJob sent %d times, want 1", got)
			}
		})
	}
}

// sdkReqErr stands in for the generated client's attribution of a transport
// error to the request it sent.
type sdkReqErr struct {
	err         error
	method, url string
}

func (e *sdkReqErr) Error() string { return e.err.Error() }

func (e *sdkReqErr) Unwrap() error { return e.err }

func (e *sdkReqErr) SDKRequest() (method, url string) { return e.method, e.url }

// An untraced job-command error is attributed to the current activation by
// identity (job key plus lease token), never by its presence in the error
// tree: a prior activation's saved error, however deeply nested or joined,
// neither suppresses nor stands in for the current activation's own.
func TestNestedJoinsAttributeUntracedErrorsByLeaseToken(t *testing.T) {
	const prior, current = "tok-prior", "tok-current"
	for _, kind := range []string{"api", "transport"} {
		for _, tc := range []struct {
			name     string
			combine  func(p, c error) error
			wantFail int32
		}{
			{"prior alone", func(p, _ error) error { return p }, 1},
			{"prior wrapped", func(p, _ error) error { return fmt.Errorf("a: %w", fmt.Errorf("b: %w", p)) }, 1},
			{"prior nested joins", func(p, _ error) error {
				return errors.Join(errors.New("x"), fmt.Errorf("w: %w", errors.Join(errors.New("y"), p)))
			}, 1},
			{"current alone", func(_, c error) error { return c }, 0},
			{"prior then current", func(p, c error) error { return errors.Join(p, c) }, 0},
			{"current then prior", func(p, c error) error { return errors.Join(c, p) }, 0},
			{"prior outer, current nested", func(p, c error) error {
				return fmt.Errorf("h: %w", errors.Join(p, fmt.Errorf("w: %w", errors.Join(errors.New("z"), c))))
			}, 0},
			{"current outer, prior nested", func(p, c error) error {
				return errors.Join(fmt.Errorf("w: %w", c), errors.Join(errors.New("z"), fmt.Errorf("q: %w", p)))
			}, 0},
			{"multi %w", func(p, c error) error { return fmt.Errorf("%w; %w", p, c) }, 0},
		} {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				srv := newAckServer(t, http.StatusNoContent)
				c, _ := newAckClient(t, srv.URL)
				jc := c.resolveJobCommandRetry(nil)
				reqURL := srv.URL + "/v2/jobs/9/completion"
				mk := func(token string) error {
					if kind == "api" {
						return &APIError{Status: http.StatusBadRequest, requestURL: reqURL, requestMethod: http.MethodPost,
							requestLeaseToken: token, requestTokenKnown: true}
					}
					return &sdkReqErr{method: http.MethodPost, url: reqURL,
						err: &retry.RequestIdentityError{LeaseToken: token, Err: errors.New("connection reset")}}
				}
				job := &Job{key: "9", retries: 3, leaseToken: current}
				vars, err := c.invokeHandler(context.Background(), func(context.Context, *Job) (map[string]any, error) {
					return nil, tc.combine(mk(prior), mk(current))
				}, job, jc)
				c.restAck(context.Background(), job, vars, err, jc)
				if got := srv.failures.Load(); got != tc.wantFail {
					t.Fatalf("failJob sent %d times, want %d", got, tc.wantFail)
				}
			})
		}
	}
}

// An empty lease token on either side is a wildcard: an unfenced command may
// have applied to the current activation, so its untraced error (API or
// transport) suppresses the automatic failJob, as the ledger does.
func TestUntracedUnfencedJobCommandErrorSuppressesFailure(t *testing.T) {
	for _, kind := range []string{"api", "transport"} {
		for _, tc := range []struct{ name, reqTok, jobTok string }{
			{"unfenced request, leased job", "", "tok"},
			{"fenced request, unleased job", "tok", ""},
			{"both unfenced", "", ""},
		} {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				srv := newAckServer(t, http.StatusNoContent)
				c, _ := newAckClient(t, srv.URL)
				jc := c.resolveJobCommandRetry(nil)
				reqURL := srv.URL + "/v2/jobs/9/completion"
				var herr error
				if kind == "api" {
					herr = &APIError{Status: http.StatusBadRequest, requestURL: reqURL, requestMethod: http.MethodPost,
						requestLeaseToken: tc.reqTok, requestTokenKnown: true}
				} else {
					herr = &sdkReqErr{method: http.MethodPost, url: reqURL,
						err: &retry.RequestIdentityError{LeaseToken: tc.reqTok, Err: context.DeadlineExceeded}}
				}
				job := &Job{key: "9", retries: 3, leaseToken: tc.jobTok}
				vars, err := c.invokeHandler(context.Background(), func(context.Context, *Job) (map[string]any, error) {
					return nil, herr
				}, job, jc)
				c.restAck(context.Background(), job, vars, err, jc)
				if got := srv.failures.Load(); got != 0 {
					t.Fatalf("failJob sent %d times, want 0", got)
				}
			})
		}
	}
}

// A transport cause that is itself a join stays inside the SDK request wrapper:
// the request error is attributed as a whole (keeping its URL), so the unknown
// completion outcome suppresses the automatic failJob.
func TestJoinedTransportCauseKeepsSDKRequestAttribution(t *testing.T) {
	for _, tc := range []struct {
		name string
		wrap func(error) error
	}{
		{"bare", func(e error) error { return e }},
		{"wrapped", func(e error) error { return fmt.Errorf("handler: %w", e) }},
		{"in join", func(e error) error { return errors.Join(errors.New("other"), e) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAckServer(t, http.StatusNoContent)
			c, _ := newAckClient(t, srv.URL)
			jc := c.resolveJobCommandRetry(nil)
			reqURL := srv.URL + "/v2/jobs/9/completion"
			cause := errors.Join(context.DeadlineExceeded, errors.New("connection reset"))
			reqErr := &sdkReqErr{method: http.MethodPost, url: reqURL,
				err: &url.Error{Op: "Post", URL: reqURL, Err: cause}}
			job := &Job{key: "9", retries: 3}
			vars, err := c.invokeHandler(context.Background(), func(context.Context, *Job) (map[string]any, error) {
				return nil, tc.wrap(reqErr)
			}, job, jc)
			c.restAck(context.Background(), job, vars, err, jc)
			if got := srv.failures.Load(); got != 0 {
				t.Fatalf("failJob sent %d times, want 0", got)
			}
		})
	}
}
