package camunda

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
)

// A handler that sends a terminal command for its own job through the raw
// client with an unrelated context (so its error, a *GenericOpenAPIError or a
// *url.Error, carries no trace) must never have the job failed after an
// unknown outcome, and that outcome must be warned about exactly once.
func TestRawUntracedOwnJobCommandUnknownOutcomeNeverFailsJob(t *testing.T) {
	ctxTimeout := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 20*time.Millisecond)
	}
	for _, tc := range []struct {
		name     string
		status   int
		hang     bool
		send     func(ctx context.Context, c *CamundaClient) error
		wantWarn bool
	}{
		{"complete 504", http.StatusGatewayTimeout, false, rawComplete, true},
		{"complete 500", http.StatusInternalServerError, false, rawComplete, true},
		{"fail 504", http.StatusGatewayTimeout, false, rawFail, true},
		{"fail 502", http.StatusBadGateway, false, rawFail, true},
		{"throw 500", http.StatusInternalServerError, false, rawThrow, true},
		{"complete timeout", http.StatusNoContent, true, rawComplete, true},
		{"fail timeout", http.StatusNoContent, true, rawFail, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAckServer(t, tc.status)
			if tc.hang {
				inner := srv.Config.Handler
				release := make(chan struct{})
				t.Cleanup(func() { close(release) })
				first := true
				srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					wait := first
					first = false
					inner.ServeHTTP(w, r)
					if wait {
						<-release
					}
				})
			}
			c, buf := newAckClient(t, srv.URL, WithRetry(RetryConfig{MaxAttempts: 1}))
			job := &Job{key: "9", retries: 3}
			vars, err := c.invokeHandler(context.Background(), func(context.Context, *Job) (map[string]any, error) {
				ctx, cancel := ctxTimeout()
				defer cancel()
				if !tc.hang {
					ctx = context.Background()
				}
				return nil, tc.send(ctx, c)
			}, job, c.resolveJobCommandRetry(nil))
			if err == nil {
				t.Fatal("handler error lost")
			}
			before := srv.failures.Load()
			c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
			if got := srv.failures.Load() - before; got != 0 {
				t.Fatalf("worker sent failJob %d times after an unknown outcome", got)
			}
			if got := countLines(buf.String(), "outcome unknown"); (got == 1) != tc.wantWarn || got > 1 {
				t.Fatalf("unknown-outcome warnings = %d, want warn=%v; log:\n%s", got, tc.wantWarn, buf.String())
			}
		})
	}
}

func rawComplete(ctx context.Context, c *CamundaClient) error {
	_, err := c.Raw().JobAPI.CompleteJob(ctx, camundaapi.JobKey("9")).
		JobCompletionRequest(*camundaapi.NewJobCompletionRequest()).Execute()
	return err
}

func rawFail(ctx context.Context, c *CamundaClient) error {
	_, err := c.Raw().JobAPI.FailJob(ctx, camundaapi.JobKey("9")).
		JobFailRequest(*camundaapi.NewJobFailRequest()).Execute()
	return err
}

func rawThrow(ctx context.Context, c *CamundaClient) error {
	_, err := c.Raw().JobAPI.ThrowJobError(ctx, camundaapi.JobKey("9")).
		JobErrorRequest(*camundaapi.NewJobErrorRequest("E")).Execute()
	return err
}

// A per-worker job-command retry override with an unknown mode is rejected
// when the worker is built: Run returns an ErrConfig error at once instead of
// silently running with unfenced retries disabled.
func TestWorkerJobCommandRetryModeValidated(t *testing.T) {
	c, _ := newAckClient(t, "http://127.0.0.1:1")
	h := func(context.Context, *Job) (map[string]any, error) { return nil, nil }
	for _, tc := range []struct {
		mode    UnfencedRetryMode
		wantErr bool
	}{
		{"", false}, {UnfencedRetryOff, false}, {UnfencedRetryWithinLease, false},
		{"within_lease", true}, {"Within-Lease", true}, {"on", true},
	} {
		jc := JobCommandRetryConfig{UnfencedFailAndError: tc.mode}
		runners := map[string]func(context.Context) error{
			"rest":   c.NewJobWorker("t", h, WithWorkerJobCommandRetry(jc)).Run,
			"stream": c.NewStreamJobWorker("t", h, WithStreamJobCommandRetry(jc)).Run,
		}
		for kind, run := range runners {
			ctx, cancel := context.WithCancel(context.Background())
			cancel() // a valid worker returns ctx.Err() at once
			err := run(ctx)
			if got := errors.Is(err, ErrConfig); got != tc.wantErr {
				t.Fatalf("%s worker, mode %q: Run err = %v, want ErrConfig=%v", kind, tc.mode, err, tc.wantErr)
			}
		}
	}
}

// A raw command error whose body matches several of the job's failed commands
// cannot be attributed to one of them, but it is still a command error: the
// worker must not take it for a handler failure and fail the job (consuming a
// retry). A plain handler error still fails the job.
func TestAmbiguousRawCommandErrorIsNotAHandlerFailure(t *testing.T) {
	for _, tc := range []struct {
		name         string
		handlerError bool
		wantFailures int32
	}{
		{"command request error", false, 2},
		{"handler error", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAckServer(t, http.StatusBadRequest, http.StatusBadRequest, http.StatusNoContent)
			c, _ := newAckClient(t, srv.URL)
			job := &Job{key: "9", retries: 3}
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				if tc.handlerError {
					return nil, errors.New("business failure")
				}
				var last error
				for i := 0; i < 2; i++ {
					_, last = c.Raw().JobAPI.FailJob(ctx, camundaapi.JobKey(j.key)).
						JobFailRequest(*camundaapi.NewJobFailRequest()).Execute()
					if last == nil {
						t.Fatal("FailJob succeeded, want a 400")
					}
				}
				return nil, last
			}, job, c.resolveJobCommandRetry(nil))
			c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
			if got := srv.failures.Load(); got != tc.wantFailures {
				t.Fatalf("failure requests = %d, want %d", got, tc.wantFailures)
			}
		})
	}
}
