package camunda

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// A raw command's unknown outcome is warned about when it becomes unknown,
// exactly once, even while the handler that sent it stays blocked (#273).
func TestRawUnknownOutcomeWarnedWhileHandlerBlocked(t *testing.T) {
	truncatedOK := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"a":`))
	}))
	t.Cleanup(truncatedOK.Close)

	for _, tc := range []struct {
		name string
		url  func(t *testing.T) string
		send func(ctx context.Context, c *CamundaClient, key string) error
	}{
		{"complete 504", func(t *testing.T) string { return newAckServer(t, 504).URL },
			func(ctx context.Context, c *CamundaClient, key string) error {
				resp, err := c.Raw().JobAPI.CompleteJob(ctx, JobKey(key)).JobCompletionRequest(JobCompletionRequest{}).Execute()
				if resp != nil && resp.Body != nil {
					_ = resp.Body.Close()
				}
				return err
			}},
		{"fail 504", func(t *testing.T) string { return newAckServer(t, 504).URL },
			func(ctx context.Context, c *CamundaClient, key string) error {
				resp, err := c.Raw().JobAPI.FailJob(ctx, JobKey(key)).Execute()
				if resp != nil && resp.Body != nil {
					_ = resp.Body.Close()
				}
				return err
			}},
		{"complete truncated 2xx body", func(t *testing.T) string { return truncatedOK.URL },
			func(ctx context.Context, c *CamundaClient, key string) error {
				resp, err := c.Raw().JobAPI.CompleteJob(ctx, JobKey(key)).JobCompletionRequest(JobCompletionRequest{}).Execute()
				if resp != nil && resp.Body != nil {
					_ = resp.Body.Close()
				}
				return err
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, buf := newAckClient(t, tc.url(t))
			job := &Job{key: "9", retries: 3}
			jc := c.resolveJobCommandRetry(nil)
			sent := make(chan error, 1)
			release := make(chan struct{})
			done := make(chan struct{})
			var (
				vars map[string]any
				err  error
			)
			go func() {
				defer close(done)
				vars, err = c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
					e := tc.send(ctx, c, j.key)
					sent <- e
					<-release // the handler stays blocked
					return nil, e
				}, job, jc)
			}()
			select {
			case e := <-sent:
				if e == nil {
					t.Fatal("raw command succeeded, want an error")
				}
			case <-time.After(10 * time.Second):
				t.Fatal("raw command never returned")
			}
			if n := countLines(buf.String(), "outcome unknown"); n != 1 {
				close(release)
				<-done
				t.Fatalf("warnings while the handler is blocked = %d, want 1; log:\n%s", n, buf.String())
			}
			close(release)
			<-done
			c.restAck(context.Background(), job, vars, err, jc)
			if n := countLines(buf.String(), "outcome unknown"); n != 1 {
				t.Fatalf("warnings after the handler returned = %d, want 1; log:\n%s", n, buf.String())
			}
		})
	}
}

// A command sent without the handler's trace (context.Background()) is never
// the trace's already-warned command of the same kind: its returned error keeps
// its own unknown-outcome warning.
func TestUntracedUnknownNotSilencedByWarnedTracedCommand(t *testing.T) {
	for _, tc := range []struct {
		name string
		send func(ctx context.Context, c *CamundaClient, key string) error
	}{
		{"raw", func(ctx context.Context, c *CamundaClient, key string) error {
			resp, err := c.Raw().JobAPI.CompleteJob(ctx, JobKey(key)).JobCompletionRequest(JobCompletionRequest{}).Execute()
			if resp != nil && resp.Body != nil {
				_ = resp.Body.Close()
			}
			return err
		}},
		{"facade", func(ctx context.Context, c *CamundaClient, key string) error {
			return c.CompleteJob(ctx, JobKey(key), JobCompletionRequest{})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, buf := newAckClient(t, newAckServer(t, 504).URL)
			job := &Job{key: "9", retries: 3}
			jc := c.resolveJobCommandRetry(nil)
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				if e := tc.send(ctx, c, j.key); e == nil {
					t.Fatal("traced command succeeded, want an error")
				}
				return nil, tc.send(context.Background(), c, j.key)
			}, job, jc)
			c.restAck(context.Background(), job, vars, err, jc)
			if n := countLines(buf.String(), "outcome unknown"); n != 2 {
				t.Fatalf("warnings = %d, want 2 (one per command); log:\n%s", n, buf.String())
			}
		})
	}
}
