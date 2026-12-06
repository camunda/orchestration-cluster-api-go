package camunda

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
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

// A returned rejection (400) from a traced raw command is never the trace's
// later, already-warned unknown-outcome command of the same kind: it keeps its
// own failure log instead of adopting the other command's warning.
func TestDefiniteErrorNotSilencedByLaterWarnedCommand(t *testing.T) {
	srv := newAckServer(t, 400, 504, 504, 504, 504, 504, 504, 504, 504)
	c, buf := newAckClient(t, srv.URL)
	job := &Job{key: "9", retries: 3}
	jc := c.resolveJobCommandRetry(nil)
	send := func(ctx context.Context, key string) error {
		resp, err := c.Raw().JobAPI.CompleteJob(ctx, JobKey(key)).JobCompletionRequest(JobCompletionRequest{}).Execute()
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return err
	}
	vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		rejected := send(ctx, j.key)
		if rejected == nil {
			t.Fatal("first command succeeded, want a 400")
		}
		if e := send(ctx, j.key); e == nil {
			t.Fatal("second command succeeded, want a 504")
		}
		return nil, rejected
	}, job, jc)
	before := buf.String()
	c.restAck(context.Background(), job, vars, err, jc)
	after := strings.TrimPrefix(buf.String(), before)
	if n := countLines(buf.String(), "outcome unknown"); n != 1 {
		t.Fatalf("unknown-outcome warnings = %d, want 1; log:\n%s", n, buf.String())
	}
	if countLines(after, "[ERROR] camunda completeJob failed") != 1 {
		t.Fatalf("the returned 400 was not logged; log:\n%s", buf.String())
	}
}

// A single raw command whose retries end in a definite status (504 then 400,
// or 504 then retries exhausted on 503) has an aggregated unknown outcome:
// the warning OnUnknown emitted for it is its log, so restAck must not log it
// again as a definite failure.
func TestMixedStatusRetryKeepsWarnedClaim(t *testing.T) {
	for _, statuses := range [][]int{{504, 400}, {504, 503}} {
		srv := newAckServer(t, statuses...)
		c, buf := newAckClient(t, srv.URL)
		job := &Job{key: "9", retries: 3}
		jc := c.resolveJobCommandRetry(nil)
		vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
			resp, err := c.Raw().JobAPI.CompleteJob(ctx, JobKey(j.key)).JobCompletionRequest(JobCompletionRequest{}).Execute()
			if resp != nil && resp.Body != nil {
				_ = resp.Body.Close()
			}
			if err == nil {
				t.Fatal("command succeeded, want an error")
			}
			return nil, err
		}, job, jc)
		c.restAck(context.Background(), job, vars, err, jc)
		if n := countLines(buf.String(), "outcome unknown"); n != 1 {
			t.Fatalf("%v: unknown-outcome warnings = %d, want 1; log:\n%s", statuses, n, buf.String())
		}
		if n := countLines(buf.String(), "[ERROR] camunda completeJob failed"); n != 0 {
			t.Fatalf("%v: command logged again as a definite failure; log:\n%s", statuses, buf.String())
		}
	}
}

// A caller-supplied HTTP client with a Timeout wraps the request's context
// with a deadline before the trace sees it; the raw error is still matched to
// its own traced command (not a later one of the same kind), so the command
// warned about is not logged a second time.
func TestRawUnknownWarnedOnceWithClientTimeout(t *testing.T) {
	srv := newAckServer(t, 504, 400)
	c, buf := newAckClient(t, srv.URL, WithHTTPClient(&http.Client{Timeout: time.Minute}))
	job := &Job{key: "9", retries: 3}
	jc := c.resolveJobCommandRetry(nil)
	// Distinct lease tokens fence each command, so the trace admits the
	// second one after the first's unknown outcome and it reaches the server.
	req := func(token string) JobCompletionRequest {
		var r JobCompletionRequest
		r.SetJobLeaseToken(JobLeaseToken(token))
		return r
	}
	vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		resp, err := c.Raw().JobAPI.CompleteJob(ctx, JobKey(j.key)).JobCompletionRequest(req("lease-a")).Execute()
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		if err == nil {
			t.Fatal("command succeeded, want an error")
		}
		// A second, definite failure (400) of the same kind is recorded
		// after the warned one; the returned error is still the first's.
		resp2, err2 := c.Raw().JobAPI.CompleteJob(ctx, JobKey(j.key)).JobCompletionRequest(req("lease-b")).Execute()
		if resp2 != nil && resp2.Body != nil {
			_ = resp2.Body.Close()
		}
		if resp2 == nil || resp2.StatusCode != http.StatusBadRequest || err2 == nil {
			t.Fatalf("second command: resp=%v err=%v, want a 400 from the server", resp2, err2)
		}
		return nil, err
	}, job, jc)
	c.restAck(context.Background(), job, vars, err, jc)
	out := buf.String()
	if n := countLines(out, "outcome unknown") + countLines(out, "[ERROR] camunda completeJob failed"); n != 1 {
		t.Fatalf("completeJob failure logged %d times, want 1; log:\n%s", n, out)
	}
}
