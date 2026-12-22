package camunda

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/diag"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/retry"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ackServer answers job commands with the statuses in order (the last repeats)
// and counts requests per command.
type ackServer struct {
	*httptest.Server
	completions, failures, errorsN atomic.Int32
	bodies                         chan string
}

func newAckServer(t *testing.T, statuses ...int) *ackServer {
	t.Helper()
	s := &ackServer{bodies: make(chan string, 64)}
	var n atomic.Int32
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		select {
		case s.bodies <- string(b):
		default:
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/completion"):
			s.completions.Add(1)
		case strings.HasSuffix(r.URL.Path, "/failure"):
			s.failures.Add(1)
		case strings.HasSuffix(r.URL.Path, "/error"):
			s.errorsN.Add(1)
		}
		i := int(n.Add(1)) - 1
		if i >= len(statuses) {
			i = len(statuses) - 1
		}
		w.WriteHeader(statuses[i])
	}))
	t.Cleanup(s.Close)
	return s
}

func newAckClient(t *testing.T, url string, opts ...Option) (*CamundaClient, *syncBuffer) {
	t.Helper()
	opts = append([]Option{
		WithRestAddress(url), WithLogLevel(LogOff),
		WithRetry(RetryConfig{MaxAttempts: 4, BaseDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond}),
	}, opts...)
	c, err := New(opts...)
	if err != nil {
		t.Fatal(err)
	}
	buf := &syncBuffer{}
	c.logger = diag.New(diag.LevelDebug, buf, c.clock)
	return c, buf
}

func countLines(out, substr string) int {
	n := 0
	for _, l := range strings.Split(out, "\n") {
		if strings.Contains(l, substr) {
			n++
		}
	}
	return n
}

// Retries exhausted after an unknown outcome: no failJob, exactly one warn log.
func TestJobCommandRetriesExhaustedNoFailJobOneWarn(t *testing.T) {
	srv := newAckServer(t, http.StatusGatewayTimeout)
	c, buf := newAckClient(t, srv.URL)
	c.restAck(context.Background(), &Job{key: "9", retries: 3, leaseToken: "tok"}, nil, nil, c.resolveJobCommandRetry(nil))
	if got := srv.completions.Load(); got != 4 {
		t.Fatalf("completions = %d, want 4", got)
	}
	if got := srv.failures.Load(); got != 0 {
		t.Fatalf("failJob requests = %d, want 0", got)
	}
	out := buf.String()
	want := "job 9: completeJob outcome unknown after 4 attempts; the job will time out and be re-activated"
	if countLines(out, want) != 1 || countLines(out, "WARN") != 1 {
		t.Fatalf("log = %q, want exactly one warn %q", out, want)
	}
}

// 404 on a retry is done: no error log, no failJob, a debug record.
func TestJobCommandNotFoundOnRetryIsDone(t *testing.T) {
	srv := newAckServer(t, http.StatusGatewayTimeout, http.StatusNotFound)
	c, buf := newAckClient(t, srv.URL)
	c.restAck(context.Background(), &Job{key: "9", retries: 3}, nil, nil, c.resolveJobCommandRetry(nil))
	out := buf.String()
	if srv.failures.Load() != 0 || strings.Contains(out, "WARN") || strings.Contains(out, "ERROR") {
		t.Fatalf("failures = %d, log = %q", srv.failures.Load(), out)
	}
	if !strings.Contains(out, "completeJob retry found no job") {
		t.Fatalf("log = %q, want debug record", out)
	}
}

// 409 on a retry of a leased command is superseded: logged at info, not an error.
func TestJobCommandConflictOnLeasedRetryIsSuperseded(t *testing.T) {
	srv := newAckServer(t, http.StatusGatewayTimeout, http.StatusConflict)
	c, buf := newAckClient(t, srv.URL)
	c.restAck(context.Background(), &Job{key: "9", retries: 3, leaseToken: "tok"}, nil, errors.New("boom"), c.resolveJobCommandRetry(nil))
	out := buf.String()
	if srv.failures.Load() != 2 || strings.Contains(out, "WARN") || strings.Contains(out, "ERROR") {
		t.Fatalf("failures = %d, log = %q", srv.failures.Load(), out)
	}
	if countLines(out, "stale lease token") != 1 || countLines(out, "INFO") != 1 {
		t.Fatalf("log = %q, want one info record", out)
	}
}

// An unfenced failJob after an unknown outcome is not retried when off, and is
// retried within the lease when within-lease.
func TestJobCommandUnfencedFailSwitch(t *testing.T) {
	for _, tc := range []struct {
		mode UnfencedRetryMode
		want int32
	}{
		{UnfencedRetryOff, 1},
		{UnfencedRetryWithinLease, 2},
	} {
		srv := newAckServer(t, http.StatusGatewayTimeout, http.StatusNoContent)
		c, _ := newAckClient(t, srv.URL)
		job := &Job{key: "9", retries: 3, deadline: c.clock.Now().Add(time.Minute)}
		c.restAck(context.Background(), job, nil, errors.New("boom"), c.resolveJobCommandRetry(&JobCommandRetryConfig{UnfencedFailAndError: tc.mode}))
		if got := srv.failures.Load(); got != tc.want {
			t.Errorf("%s: failJob requests = %d, want %d", tc.mode, got, tc.want)
		}
	}
}

// A handler error still fails the job.
func TestJobCommandHandlerErrorFailsJob(t *testing.T) {
	srv := newAckServer(t, http.StatusNoContent)
	c, _ := newAckClient(t, srv.URL)
	c.restAck(context.Background(), &Job{key: "9", retries: 3}, nil, errors.New("handler boom"), c.resolveJobCommandRetry(nil))
	if srv.failures.Load() != 1 || srv.completions.Load() != 0 {
		t.Fatalf("failures = %d, completions = %d", srv.failures.Load(), srv.completions.Load())
	}
}

// The client helpers send the job's lease token.
func TestActivatedJobHelpersSendLeaseToken(t *testing.T) {
	srv := newAckServer(t, http.StatusNoContent)
	c, _ := newAckClient(t, srv.URL)
	job := &Job{key: "9", retries: 3, leaseToken: "tok-9"}
	ctx := context.Background()
	if err := c.CompleteActivatedJob(ctx, job, map[string]any{"a": 1}); err != nil {
		t.Fatal(err)
	}
	if err := c.FailActivatedJob(ctx, job, errors.New("x")); err != nil {
		t.Fatal(err)
	}
	if err := c.ThrowActivatedJobError(ctx, job, &BpmnError{Code: "E"}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if b := <-srv.bodies; !strings.Contains(b, `"jobLeaseToken":"tok-9"`) {
			t.Fatalf("body %d = %s, want lease token", i, b)
		}
	}
}

// Precedence: per-worker option, then explicit client config, then
// environment, then default off.
func TestJobCommandRetryPrecedence(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

	cfg, err := loadConfig(noEnv, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.JobCommandRetry != (JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryOff, LeaseMargin: 2 * time.Second}) {
		t.Fatalf("default = %+v", cfg.JobCommandRetry)
	}

	withinEnv := env(map[string]string{
		"CAMUNDA_JOB_COMMAND_RETRY_UNFENCED":        "within-lease",
		"CAMUNDA_JOB_COMMAND_RETRY_LEASE_MARGIN_MS": "500",
	})
	cfg, err = loadConfig(withinEnv, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.JobCommandRetry != (JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryWithinLease, LeaseMargin: 500 * time.Millisecond}) {
		t.Fatalf("env = %+v", cfg.JobCommandRetry)
	}

	cfg, err = loadConfig(withinEnv, nil, WithJobCommandRetry(JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryOff}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.JobCommandRetry.UnfencedFailAndError != UnfencedRetryOff || cfg.JobCommandRetry.LeaseMargin != 500*time.Millisecond {
		t.Fatalf("client over env = %+v", cfg.JobCommandRetry)
	}

	c := &CamundaClient{cfg: cfg}
	c.snapshotJobCommandConfig()
	if got := c.resolveJobCommandRetry(nil); got.UnfencedFailAndError != UnfencedRetryOff {
		t.Fatalf("no worker override = %+v", got)
	}
	got := c.resolveJobCommandRetry(&JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryWithinLease, LeaseMargin: time.Second})
	if got != (JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryWithinLease, LeaseMargin: time.Second}) {
		t.Fatalf("worker over client = %+v", got)
	}

	if _, err := loadConfig(env(map[string]string{"CAMUNDA_JOB_COMMAND_RETRY_UNFENCED": "always"}), nil); !errors.Is(err, ErrConfig) {
		t.Fatalf("always: err = %v, want ErrConfig", err)
	}

	// The worker options carry the override to the worker.
	wc := &CamundaClient{cfg: cfg, random: LiveRandom{}, clock: LiveClock{}}
	wc.snapshotJobCommandConfig()
	w := wc.NewJobWorker("t", nil,
		WithWorkerJobCommandRetry(JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryWithinLease}))
	if w.jobCommandRetry == nil || w.jobCommandRetry.UnfencedFailAndError != UnfencedRetryWithinLease {
		t.Fatalf("worker option not applied: %+v", w.jobCommandRetry)
	}
}

// The gRPC stream worker applies the same rule.
func TestGRPCJobCommandRule(t *testing.T) {
	unknown := status.Error(codes.DeadlineExceeded, "slow")
	for _, tc := range []struct {
		name    string
		command string
		token   string
		mode    UnfencedRetryMode
		errs    []error
		calls   int
		logWarn int
	}{
		{"complete unfenced unknown retried", "completeJob", "", UnfencedRetryOff, []error{unknown, nil}, 2, 0},
		{"complete leased unknown retried", "completeJob", "t", UnfencedRetryOff, []error{unknown, nil}, 2, 0},
		{"fail unfenced off not retried", "failJob", "", UnfencedRetryOff, []error{unknown, nil}, 1, 1},
		{"fail unfenced within-lease retried", "failJob", "", UnfencedRetryWithinLease, []error{unknown, nil}, 2, 0},
		{"fail leased retried", "failJob", "t", UnfencedRetryOff, []error{unknown, nil}, 2, 0},
		{"not found on retry is done", "throwError", "t", UnfencedRetryOff, []error{unknown, status.Error(codes.NotFound, "")}, 2, 0},
		{"stale lease on retry is done", "failJob", "t", UnfencedRetryOff, []error{unknown, status.Error(codes.FailedPrecondition, "")}, 2, 0},
		{"exhausted", "completeJob", "", UnfencedRetryOff, []error{unknown}, 4, 1},
		{"backpressure retried", "failJob", "", UnfencedRetryOff, []error{status.Error(codes.ResourceExhausted, ""), nil}, 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, buf := newAckClient(t, "http://127.0.0.1:1")
			job := &Job{key: "5", leaseToken: tc.token, deadline: c.clock.Now().Add(time.Minute)}
			calls := 0
			c.runGRPCJobCommand(context.Background(), job, tc.command, JobCommandRetryConfig{UnfencedFailAndError: tc.mode, LeaseMargin: time.Second},
				func(context.Context) error {
					i := min(calls, len(tc.errs)-1)
					calls++
					return tc.errs[i]
				})
			if calls != tc.calls {
				t.Errorf("calls = %d, want %d", calls, tc.calls)
			}
			if got := countLines(buf.String(), "WARN"); got != tc.logWarn {
				t.Errorf("warn lines = %d, want %d: %q", got, tc.logWarn, buf.String())
			}
		})
	}
}

// lateClock wakes from every Sleep jump later than asked.
type lateClock struct {
	LiveClock
	now  time.Time
	jump time.Duration
}

func (c *lateClock) Now() time.Time { return c.now }
func (c *lateClock) Sleep(context.Context, time.Duration) error {
	c.now = c.now.Add(c.jump)
	return nil
}

// gRPC: after an unknown outcome, an unfenced within-lease failJob is not sent
// past the cutoff, even when backoff wakes late or a RESOURCE_EXHAUSTED
// intervenes; the run logs a single unknown-outcome warning.
func TestGRPCJobCommandRechecksCutoffAfterUnknown(t *testing.T) {
	unknown := status.Error(codes.DeadlineExceeded, "slow")
	busy := status.Error(codes.ResourceExhausted, "")
	for _, tc := range []struct {
		name  string
		errs  []error
		jump  time.Duration
		calls int
	}{
		{"late wake", []error{unknown, nil}, 5 * time.Second, 1},
		{"backpressure after unknown", []error{unknown, busy, nil}, 3 * time.Second, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, buf := newAckClient(t, "http://127.0.0.1:1")
			clk := &lateClock{now: time.Unix(1000, 0), jump: tc.jump}
			c.clock = clk
			job := &Job{key: "5", deadline: clk.now.Add(6 * time.Second)}
			calls := 0
			c.runGRPCJobCommand(context.Background(), job, "failJob",
				JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryWithinLease, LeaseMargin: 2 * time.Second},
				func(context.Context) error {
					i := min(calls, len(tc.errs)-1)
					calls++
					return tc.errs[i]
				})
			if calls != tc.calls {
				t.Fatalf("calls = %d, want %d", calls, tc.calls)
			}
			if countLines(buf.String(), "outcome unknown") != 1 || countLines(buf.String(), "ERROR") != 0 {
				t.Fatalf("log = %q, want one unknown-outcome warning", buf.String())
			}
		})
	}
}

// An unknown outcome followed only by not-applied errors is still logged as
// unknown (REST and gRPC), not as a plain failure.
func TestJobCommandUnknownOutcomeAggregatedAcrossRetries(t *testing.T) {
	srv := newAckServer(t, http.StatusGatewayTimeout, http.StatusServiceUnavailable)
	c, buf := newAckClient(t, srv.URL)
	c.restAck(context.Background(), &Job{key: "9", retries: 3}, nil, nil, c.resolveJobCommandRetry(nil))
	if countLines(buf.String(), "completeJob outcome unknown after 4 attempts") != 1 || strings.Contains(buf.String(), "ERROR") {
		t.Fatalf("REST log = %q", buf.String())
	}

	c2, buf2 := newAckClient(t, "http://127.0.0.1:1")
	errs := []error{status.Error(codes.DeadlineExceeded, ""), status.Error(codes.ResourceExhausted, "")}
	calls := 0
	c2.runGRPCJobCommand(context.Background(), &Job{key: "5"}, "completeJob", c2.resolveJobCommandRetry(nil),
		func(context.Context) error {
			i := min(calls, len(errs)-1)
			calls++
			return errs[i]
		})
	if countLines(buf2.String(), "completeJob outcome unknown") != 1 || strings.Contains(buf2.String(), "ERROR") {
		t.Fatalf("gRPC log = %q", buf2.String())
	}
}

// A handler that returns the error of its own *ActivatedJob command is not
// acknowledged again; an error from a command on another job still fails the job.
func TestHandlerOwnJobCommandErrorIsNotAcked(t *testing.T) {
	srv := newAckServer(t, http.StatusBadRequest, http.StatusNoContent)
	c, _ := newAckClient(t, srv.URL)
	job := &Job{key: "9", retries: 3}
	err := c.CompleteActivatedJob(context.Background(), job, nil)
	var apiErr *APIError
	if err == nil || !errors.As(err, &apiErr) {
		t.Fatalf("err = %v, want *APIError", err)
	}
	c.restAck(context.Background(), job, nil, err, c.resolveJobCommandRetry(nil))
	if got := srv.failures.Load(); got != 0 {
		t.Fatalf("own command: failJob requests = %d, want 0", got)
	}
	other := &Job{key: "10", retries: 3}
	c.restAck(context.Background(), other, nil, err, c.resolveJobCommandRetry(nil))
	if got := srv.failures.Load(); got != 1 {
		t.Fatalf("other job: failJob requests = %d, want 1", got)
	}
}

// A handler error from its own job command sent through the generated facade
// (which does not mark its errors) is recognised from the command trace: no
// failJob follows, and the aggregated unknown outcome is logged once.
func TestHandlerOwnFacadeCommandErrorIsNotAcked(t *testing.T) {
	for _, tc := range []struct {
		name string
		send func(ctx context.Context, c *CamundaClient, key JobKey) error
		word string
	}{
		{"complete", func(ctx context.Context, c *CamundaClient, key JobKey) error {
			return c.CompleteJob(ctx, key, JobCompletionRequest{})
		}, "completeJob"},
		{"fail", func(ctx context.Context, c *CamundaClient, key JobKey) error {
			return c.FailJob(ctx, key, JobFailRequest{})
		}, "failJob"},
		{"throwError", func(ctx context.Context, c *CamundaClient, key JobKey) error {
			return c.ThrowJobError(ctx, key, JobErrorRequest{ErrorCode: "E"})
		}, "throwError"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAckServer(t, http.StatusGatewayTimeout, http.StatusServiceUnavailable)
			c, buf := newAckClient(t, srv.URL)
			job := &Job{key: "9", retries: 3}
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				return nil, tc.send(ctx, c, JobKey(j.key))
			}, job, c.resolveJobCommandRetry(nil))
			before := srv.completions.Load() + srv.failures.Load() + srv.errorsN.Load()
			c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
			if after := srv.completions.Load() + srv.failures.Load() + srv.errorsN.Load(); after != before {
				t.Fatalf("worker sent %d more job commands, want 0", after-before)
			}
			if n := countLines(buf.String(), tc.word+" outcome unknown"); n != 1 {
				t.Fatalf("unknown-outcome warnings = %d, want 1; log = %q", n, buf.String())
			}
		})
	}
}

// A handler error unrelated to its own job's commands still fails the job, even
// when a command on another job failed.
func TestHandlerOtherJobFacadeCommandErrorStillFails(t *testing.T) {
	srv := newAckServer(t, http.StatusBadRequest, http.StatusNoContent)
	c, _ := newAckClient(t, srv.URL)
	job := &Job{key: "9", retries: 3}
	vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, _ *Job) (map[string]any, error) {
		return nil, c.CompleteJob(ctx, JobKey("10"), JobCompletionRequest{})
	}, job, c.resolveJobCommandRetry(nil))
	c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
	if got := srv.failures.Load(); got != 1 {
		t.Fatalf("failJob requests = %d, want 1", got)
	}
}

// The *ActivatedJob helpers log an exhausted unknown outcome (504 then 503) once,
// with its attempt count, and the worker adds no second warning for it.
func TestActivatedJobHelperLogsAggregatedOutcomeOnce(t *testing.T) {
	srv := newAckServer(t, http.StatusGatewayTimeout, http.StatusServiceUnavailable)
	c, buf := newAckClient(t, srv.URL)
	job := &Job{key: "9", retries: 3}
	vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		return nil, c.CompleteActivatedJob(ctx, j, nil)
	}, job, c.resolveJobCommandRetry(nil))
	c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
	if got := srv.failures.Load(); got != 0 {
		t.Fatalf("failJob requests = %d, want 0", got)
	}
	out := buf.String()
	if countLines(out, "completeJob outcome unknown after 4 attempts") != 1 || countLines(out, "WARN") != 1 {
		t.Fatalf("log = %q", out)
	}
}

// A handler that catches a failed command on its own job and returns an
// unrelated error still gets the job failed: only the command's own error (or
// one wrapping it) suppresses the worker's ack.
func TestHandlerSwallowedOwnCommandErrorStillFails(t *testing.T) {
	srv := newAckServer(t, http.StatusBadRequest, http.StatusNoContent)
	c, _ := newAckClient(t, srv.URL)
	job := &Job{key: "9", retries: 3}
	vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		if cerr := c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{}); cerr == nil {
			t.Fatal("CompleteJob succeeded, want a 400")
		}
		return nil, errors.New("business failure")
	}, job, c.resolveJobCommandRetry(nil))
	c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
	if got := srv.failures.Load(); got != 1 {
		t.Fatalf("failJob sent %d times, want 1", got)
	}
}

// A handler that wraps its own failed command's error is still recognised.
func TestHandlerWrappedOwnCommandErrorIsNotAcked(t *testing.T) {
	srv := newAckServer(t, http.StatusBadRequest, http.StatusNoContent)
	c, _ := newAckClient(t, srv.URL)
	job := &Job{key: "9", retries: 3}
	vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		return nil, fmt.Errorf("completing: %w", c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{}))
	}, job, c.resolveJobCommandRetry(nil))
	if got := srv.failures.Load(); got != 0 {
		t.Fatalf("failures before ack = %d", got)
	}
	c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
	if got := srv.failures.Load(); got != 0 {
		t.Fatalf("failJob sent %d times, want 0", got)
	}
}

// *ActivatedJob helpers called from a handler follow the worker's job-command
// override, not only the client's configuration, in both directions.
func TestActivatedJobHelperUsesWorkerOverride(t *testing.T) {
	for _, tc := range []struct {
		name           string
		client, worker UnfencedRetryMode
		want           int32
	}{
		{"worker off over client within-lease", UnfencedRetryWithinLease, UnfencedRetryOff, 1},
		{"worker within-lease over client off", UnfencedRetryOff, UnfencedRetryWithinLease, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAckServer(t, http.StatusGatewayTimeout, http.StatusNoContent)
			c, _ := newAckClient(t, srv.URL,
				WithJobCommandRetry(JobCommandRetryConfig{UnfencedFailAndError: tc.client}))
			job := &Job{key: "9", retries: 3, deadline: c.clock.Now().Add(time.Minute)}
			_, _ = c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				return nil, c.FailActivatedJob(ctx, j, errors.New("boom"))
			}, job, c.resolveJobCommandRetry(&JobCommandRetryConfig{UnfencedFailAndError: tc.worker}))
			if got := srv.failures.Load(); got != tc.want {
				t.Fatalf("failJob requests = %d, want %d", got, tc.want)
			}
		})
	}
}

// A truncated 2xx completion response returned by the handler may mean the job
// was completed: the worker sends no follow-up failJob.
func TestHandlerTruncatedCompletionResponseIsNotAcked(t *testing.T) {
	var failures atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/failure") {
			failures.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"x":`))
	}))
	t.Cleanup(srv.Close)
	c, _ := newAckClient(t, srv.URL)
	job := &Job{key: "9", retries: 3}
	vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		return nil, c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{})
	}, job, c.resolveJobCommandRetry(nil))
	if err == nil {
		t.Fatal("CompleteJob succeeded, want a body read error")
	}
	c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
	if got := failures.Load(); got != 0 {
		t.Fatalf("failJob sent %d times, want 0", got)
	}
}

// An unknown or successful handler-sent command may have been applied: whatever
// the handler then returns, the worker sends no second terminal command.
func TestHandlerPossiblyAppliedCommandIsNotAckedAgain(t *testing.T) {
	for _, tc := range []struct {
		name     string
		statuses []int
		send     func(ctx context.Context, c *CamundaClient, j *Job) error
		ret      error
		warns    int
		panics   bool
	}{
		{"completed then nil", []int{http.StatusNoContent},
			func(ctx context.Context, c *CamundaClient, j *Job) error { return c.CompleteActivatedJob(ctx, j, nil) }, nil, 0, false},
		{"completed then unrelated error", []int{http.StatusNoContent},
			func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{})
			}, errors.New("late failure"), 0, false},
		{"unknown fail swallowed, unrelated error", []int{http.StatusGatewayTimeout},
			func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.FailActivatedJob(ctx, j, errors.New("boom"))
			}, errors.New("other"), 1, false},
		{"unknown fail swallowed, nil", []int{http.StatusGatewayTimeout},
			func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.FailJob(ctx, JobKey(j.key), JobFailRequest{})
			}, nil, 1, false},
		{"unknown complete swallowed, nil", []int{http.StatusGatewayTimeout},
			func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{})
			}, nil, 1, false},
		{"unknown generated error swallowed, nil", []int{http.StatusGatewayTimeout},
			func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.ThrowJobError(ctx, JobKey(j.key), JobErrorRequest{ErrorCode: "E"})
			}, nil, 1, false},
		{"500 fail swallowed, nil", []int{http.StatusInternalServerError},
			func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.FailActivatedJob(ctx, j, errors.New("boom"))
			}, nil, 1, false},
		{"502 fail swallowed, unrelated error", []int{http.StatusBadGateway},
			func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.FailActivatedJob(ctx, j, errors.New("boom"))
			}, errors.New("other"), 1, false},
		{"500 complete swallowed, nil", []int{http.StatusInternalServerError},
			func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{})
			}, nil, 1, false},
		{"500 fail then panic", []int{http.StatusInternalServerError},
			func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.FailActivatedJob(ctx, j, errors.New("boom"))
			}, nil, 1, true},
		{"502 fail then panic", []int{http.StatusBadGateway},
			func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.FailActivatedJob(ctx, j, errors.New("boom"))
			}, nil, 1, true},
		{"unknown error swallowed, bpmn error", []int{http.StatusGatewayTimeout},
			func(ctx context.Context, c *CamundaClient, j *Job) error {
				return c.ThrowActivatedJobError(ctx, j, &BpmnError{Code: "E"})
			}, &BpmnError{Code: "E2"}, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAckServer(t, tc.statuses...)
			c, buf := newAckClient(t, srv.URL)
			job := &Job{key: "9", retries: 3}
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				_ = tc.send(ctx, c, j)
				if tc.panics {
					panic("after command")
				}
				return nil, tc.ret
			}, job, c.resolveJobCommandRetry(nil))
			before := srv.completions.Load() + srv.failures.Load() + srv.errorsN.Load()
			c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
			if after := srv.completions.Load() + srv.failures.Load() + srv.errorsN.Load(); after != before {
				t.Fatalf("worker sent %d more job commands, want 0", after-before)
			}
			if got := countLines(buf.String(), "outcome unknown"); got != tc.warns {
				t.Fatalf("unknown-outcome warnings = %d, want %d:\n%s", got, tc.warns, buf.String())
			}
		})
	}
}

// stepClock advances its logical time by exactly each Sleep, so cutoff tests
// do not depend on scheduler or loopback latency.
type stepClock struct {
	LiveClock
	mu  sync.Mutex
	now time.Time
}

func (c *stepClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *stepClock) Sleep(_ context.Context, d time.Duration) error {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
	return nil
}

// within-lease retries of an unfenced failJob stop at deadline - margin, for
// not-applied (503) attempts as well as unknown ones.
func TestWithinLeaseRetriesStopAtDeadline(t *testing.T) {
	for _, st := range []int{http.StatusServiceUnavailable, http.StatusGatewayTimeout} {
		t.Run(http.StatusText(st), func(t *testing.T) {
			clk := &stepClock{now: time.Unix(1000, 0)}
			var mu sync.Mutex
			var sent []time.Time
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				mu.Lock()
				sent = append(sent, clk.Now())
				mu.Unlock()
				w.WriteHeader(st)
			}))
			t.Cleanup(srv.Close)
			c, _ := newAckClient(t, srv.URL, WithClock(clk),
				WithRetry(RetryConfig{MaxAttempts: 50, BaseDelay: 10 * time.Millisecond, MaxDelay: 10 * time.Millisecond}),
				WithJobCommandRetry(JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryWithinLease, LeaseMargin: 20 * time.Millisecond}))
			deadline := clk.Now().Add(80 * time.Millisecond)
			job := &Job{key: "9", retries: 3, deadline: deadline}
			c.restAck(context.Background(), job, nil, errors.New("boom"), c.resolveJobCommandRetry(nil))
			mu.Lock()
			defer mu.Unlock()
			if len(sent) < 2 || len(sent) >= 50 {
				t.Fatalf("attempts = %d", len(sent))
			}
			if last := sent[len(sent)-1]; !last.Before(deadline.Add(-20 * time.Millisecond)) {
				t.Fatalf("an attempt was sent after deadline - margin")
			}
		})
	}
}

// The gRPC path bounds within-lease retries of unfenced commands the same way.
func TestGRPCWithinLeaseRetriesStopAtDeadline(t *testing.T) {
	for _, code := range []codes.Code{codes.ResourceExhausted, codes.DeadlineExceeded} {
		t.Run(code.String(), func(t *testing.T) {
			c, _ := newAckClient(t, "http://127.0.0.1:1",
				WithRetry(RetryConfig{MaxAttempts: 50, BaseDelay: 10 * time.Millisecond, MaxDelay: 10 * time.Millisecond}))
			clk := &stepClock{now: time.Unix(1000, 0)}
			c.clock = clk
			deadline := clk.Now().Add(80 * time.Millisecond)
			margin := 20 * time.Millisecond
			var sent []time.Time
			c.runGRPCJobCommand(context.Background(), &Job{key: "5", deadline: deadline}, "failJob",
				JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryWithinLease, LeaseMargin: margin},
				func(context.Context) error { sent = append(sent, clk.Now()); return status.Error(code, "x") })
			if len(sent) < 2 || len(sent) >= 50 {
				t.Fatalf("attempts = %d", len(sent))
			}
			if !sent[len(sent)-1].Before(deadline.Add(-margin)) {
				t.Fatal("an attempt was sent after deadline - margin")
			}
		})
	}
}

// Each worker resolves its own copy of the job-command configuration: a later
// change to the client's Config, or another worker's override, never reaches
// it, and concurrent acks read no shared mutable state (run with -race).
func TestJobCommandConfigIsCopiedPerWorker(t *testing.T) {
	srv := newAckServer(t, http.StatusNoContent)
	c, _ := newAckClient(t, srv.URL,
		WithJobCommandRetry(JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryWithinLease, LeaseMargin: time.Second}))
	a := c.NewJobWorker("a", nil)
	b := c.NewJobWorker("b", nil, WithWorkerJobCommandRetry(JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryOff}))

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		c.Config().JobCommandRetry = JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryOff, LeaseMargin: time.Hour}
		c.Config().Retry.MaxAttempts = 99
	}()
	go func() {
		defer wg.Done()
		c.restAck(context.Background(), &Job{key: "1", retries: 1}, nil, nil, a.jobCmd)
	}()
	wg.Wait()

	if a.jobCmd != (JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryWithinLease, LeaseMargin: time.Second}) {
		t.Fatalf("worker a = %+v", a.jobCmd)
	}
	if b.jobCmd != (JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryOff, LeaseMargin: time.Second}) {
		t.Fatalf("worker b = %+v", b.jobCmd)
	}
	if got := c.resolveJobCommandRetry(nil); got.UnfencedFailAndError != UnfencedRetryWithinLease || got.LeaseMargin != time.Second {
		t.Fatalf("client snapshot changed: %+v", got)
	}
	if late := c.NewJobWorker("c", nil); late.jobCmd != a.jobCmd {
		t.Fatalf("worker c = %+v, want %+v", late.jobCmd, a.jobCmd)
	}
}

// The worker consults the per-activation command ledger before any automatic
// terminal command: a handler that already sent complete, fail or throwError for
// its job gets no automatic complete when it returns normally, and no automatic
// failJob when it then returns an error or panics. Exactly one command reaches
// the server, and the skip is logged at debug level.
func TestHandlerTerminalCommandSkipsAutomaticAck(t *testing.T) {
	type sendFn func(ctx context.Context, c *CamundaClient, j *Job) error
	fail := func(ctx context.Context, c *CamundaClient, j *Job) error {
		return c.FailActivatedJob(ctx, j, errors.New("boom"))
	}
	throw := func(ctx context.Context, c *CamundaClient, j *Job) error {
		return c.ThrowActivatedJobError(ctx, j, &BpmnError{Code: "E"})
	}
	complete := func(ctx context.Context, c *CamundaClient, j *Job) error {
		return c.CompleteActivatedJob(ctx, j, nil)
	}
	for _, tc := range []struct {
		name                    string
		send                    sendFn
		after                   string // "return", "error" or "panic"
		completes, fails, errsN int32
	}{
		{"fail then return", fail, "return", 0, 1, 0},
		{"throwError then return", throw, "return", 0, 0, 1},
		{"complete then return", complete, "return", 1, 0, 0},
		{"fail then error", fail, "error", 0, 1, 0},
		{"fail then panic", fail, "panic", 0, 1, 0},
		{"throwError then panic", throw, "panic", 0, 0, 1},
		{"complete then panic", complete, "panic", 1, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAckServer(t, http.StatusNoContent)
			c, buf := newAckClient(t, srv.URL)
			job := &Job{key: "9", retries: 3}
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				if err := tc.send(ctx, c, j); err != nil {
					t.Fatalf("handler command: %v", err)
				}
				switch tc.after {
				case "error":
					return nil, errors.New("late failure")
				case "panic":
					panic("late panic")
				}
				return map[string]any{"x": 1}, nil
			}, job, c.resolveJobCommandRetry(nil))
			c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
			if got := srv.completions.Load(); got != tc.completes {
				t.Errorf("completeJob requests = %d, want %d", got, tc.completes)
			}
			if got := srv.failures.Load(); got != tc.fails {
				t.Errorf("failJob requests = %d, want %d", got, tc.fails)
			}
			if got := srv.errorsN.Load(); got != tc.errsN {
				t.Errorf("throwError requests = %d, want %d", got, tc.errsN)
			}
			if !strings.Contains(buf.String(), "skipping the automatic job command") {
				t.Errorf("no debug record of the skip:\n%s", buf.String())
			}
		})
	}
}

// An *ActivatedJob helper records its command in the job's own ledger whatever
// context the handler passes, so a terminal command sent with a fresh context
// (context.Background()) still suppresses the automatic follow-up, while an
// unrelated handler error with no traced terminal command still fails the job.
func TestActivatedJobHelperTracedWithFreshContext(t *testing.T) {
	fresh := context.Background()
	for _, tc := range []struct {
		name                    string
		statuses                []int
		send                    func(c *CamundaClient, j *Job) error
		after                   string // "return", "error", "helper-error" or "panic"
		httpClient              bool
		completes, fails, errsN int32
	}{
		{"complete then unrelated error", []int{http.StatusNoContent},
			func(c *CamundaClient, j *Job) error { return c.CompleteActivatedJob(fresh, j, nil) }, "error", false, 1, 0, 0},
		{"fail then panic", []int{http.StatusNoContent},
			func(c *CamundaClient, j *Job) error { return c.FailActivatedJob(fresh, j, errors.New("boom")) }, "panic", false, 0, 1, 0},
		{"throwError then unrelated error", []int{http.StatusNoContent},
			func(c *CamundaClient, j *Job) error {
				return c.ThrowActivatedJobError(fresh, j, &BpmnError{Code: "E"})
			}, "error", false, 0, 0, 1},
		{"complete via WithHTTPClient then unrelated error", []int{http.StatusNoContent},
			func(c *CamundaClient, j *Job) error { return c.CompleteActivatedJob(fresh, j, nil) }, "error", true, 1, 0, 0},
		{"helper error returned", []int{http.StatusBadRequest},
			func(c *CamundaClient, j *Job) error { return c.CompleteActivatedJob(fresh, j, nil) }, "helper-error", false, 1, 0, 0},
		{"rejected helper swallowed, unrelated error fails", []int{http.StatusBadRequest, http.StatusNoContent},
			func(c *CamundaClient, j *Job) error { return c.CompleteActivatedJob(fresh, j, nil) }, "error", false, 1, 1, 0},
		{"no helper, unrelated error fails", []int{http.StatusNoContent},
			func(*CamundaClient, *Job) error { return nil }, "error", false, 0, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAckServer(t, tc.statuses...)
			var opts []Option
			if tc.httpClient {
				opts = append(opts, WithHTTPClient(&http.Client{}))
			}
			c, _ := newAckClient(t, srv.URL, opts...)
			job := &Job{key: "9", retries: 3}
			vars, err := c.invokeHandler(context.Background(), func(_ context.Context, j *Job) (map[string]any, error) {
				herr := tc.send(c, j)
				switch tc.after {
				case "error":
					return nil, errors.New("unrelated")
				case "helper-error":
					return nil, herr
				case "panic":
					panic("late panic")
				}
				return nil, nil
			}, job, c.resolveJobCommandRetry(nil))
			c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
			if got := srv.completions.Load(); got != tc.completes {
				t.Errorf("completeJob requests = %d, want %d", got, tc.completes)
			}
			if got := srv.failures.Load(); got != tc.fails {
				t.Errorf("failJob requests = %d, want %d", got, tc.fails)
			}
			if got := srv.errorsN.Load(); got != tc.errsN {
				t.Errorf("throwError requests = %d, want %d", got, tc.errsN)
			}
		})
	}
}

// Each helper invocation records its own outcome when the transport chain does
// not: a rejected command recorded by a concurrent helper must not hide a
// successful one, or an unrelated handler error would fail a completed job.
func TestActivatedJobHelperConcurrentRecordsEachOutcome(t *testing.T) {
	c, _ := newAckClient(t, "http://127.0.0.1:1")
	job := &Job{key: "9", retries: 3, ledger: &retry.CommandTrace{}}
	started, rejected := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- c.runActivatedJobCommand(context.Background(), "completeJob", job, func(context.Context) error {
			close(started)
			<-rejected // finish after the rejected command was recorded
			return nil
		})
	}()
	<-started
	_ = c.runActivatedJobCommand(context.Background(), "completeJob", job, func(context.Context) error {
		return &APIError{Status: http.StatusBadRequest}
	})
	close(rejected)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, ok := job.ledger.PossiblyApplied(job.key); !ok {
		t.Fatal("the successful completion was not recorded")
	}
}

// A helper that fails before sending (here an out-of-range server index) is
// recorded as not applied, so a swallowed failure followed by an unrelated
// handler error still fails the job.
func TestActivatedJobHelperPreSendFailureStillFailsJob(t *testing.T) {
	// Debug routes the helpers through the generated client, whose
	// server-selection error must be marked pre-send too.
	for _, debug := range []bool{false, true} {
		t.Run(fmt.Sprintf("debug=%t", debug), func(t *testing.T) {
			srv := newAckServer(t, http.StatusNoContent)
			c, _ := newAckClient(t, srv.URL)
			c.raw.GetConfig().Debug = debug
			job := &Job{key: "9", retries: 3}
			ctx := context.WithValue(context.Background(), camundaapi.ContextServerIndex, 99)
			vars, err := c.invokeHandler(context.Background(), func(_ context.Context, j *Job) (map[string]any, error) {
				if herr := c.CompleteActivatedJob(ctx, j, nil); herr == nil {
					t.Error("expected the out-of-range server index to fail")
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

// The early OnUnknown warning runs while the command may still be retried,
// so it must not predict a timeout and re-activation.
func TestProvisionalUnknownWarningDoesNotPredictTimeout(t *testing.T) {
	c, buf := newAckClient(t, "http://127.0.0.1:1")
	c.logProvisionalUnknownJobCommand("completeJob", "9", 1)
	if strings.Contains(buf.String(), "time out") || strings.Contains(buf.String(), "re-activated") {
		t.Fatalf("provisional warning predicts the outcome: %s", buf.String())
	}
	if !strings.Contains(buf.String(), "outcome unknown") {
		t.Fatalf("missing unknown-outcome warning: %s", buf.String())
	}
}

// A 500 on a completion is an unknown outcome and is retried on REST; the gRPC
// counterparts (Internal, Unknown) are retried the same way.
func TestServerErrorRetriedAlikeOnRESTAndGRPC(t *testing.T) {
	srv := newAckServer(t, http.StatusInternalServerError, http.StatusNoContent)
	c, _ := newAckClient(t, srv.URL)
	c.restAck(context.Background(), &Job{key: "9", retries: 3}, nil, nil, c.resolveJobCommandRetry(nil))
	if n := srv.completions.Load(); n != 2 {
		t.Fatalf("REST 500 attempts = %d, want 2", n)
	}
	for _, code := range []codes.Code{codes.Internal, codes.Unknown} {
		c2, buf := newAckClient(t, "http://127.0.0.1:1")
		calls := 0
		c2.runGRPCJobCommand(context.Background(), &Job{key: "5"}, "completeJob", c2.resolveJobCommandRetry(nil),
			func(context.Context) error {
				calls++
				if calls == 1 {
					return status.Error(code, "")
				}
				return nil
			})
		if calls != 2 {
			t.Fatalf("%v attempts = %d, want 2 (log %q)", code, calls, buf.String())
		}
	}
}

// A worker override takes the same validation as the client setting: an
// unsupported mode fails Run with ErrConfig instead of acting as off.
func TestWorkerJobCommandRetryOverrideValidated(t *testing.T) {
	cfg, err := loadConfig(func(string) string { return "" }, nil)
	if err != nil {
		t.Fatal(err)
	}
	c := &CamundaClient{cfg: cfg, random: LiveRandom{}, clock: LiveClock{}}
	c.snapshotJobCommandConfig()
	bad := JobCommandRetryConfig{UnfencedFailAndError: "always"}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.NewJobWorker("t", nil, WithWorkerJobCommandRetry(bad)).Run(ctx); !errors.Is(err, ErrConfig) {
		t.Fatalf("job worker: err = %v, want ErrConfig", err)
	}
	if err := c.NewStreamJobWorker("t", nil, WithStreamJobCommandRetry(bad)).Run(ctx); !errors.Is(err, ErrConfig) {
		t.Fatalf("stream worker: err = %v, want ErrConfig", err)
	}
	ok := JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryWithinLease}
	if w := c.NewJobWorker("t", nil, WithWorkerJobCommandRetry(ok)); w.jobCmdErr != nil {
		t.Fatalf("valid override rejected: %v", w.jobCmdErr)
	}
}
