package camunda

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

// A raw generated CompleteJob error after exhausted 504s carries no response
// the SDK could attach to its trace entry; it must still share that entry's
// log claim, so the unknown outcome is warned about exactly once.
func TestRawCompleteJobUnknownOutcomeLoggedOnce(t *testing.T) {
	srv := newAckServer(t, 504)
	c, buf := newAckClient(t, srv.URL)
	job := &Job{key: "9", retries: 3}
	jc := c.resolveJobCommandRetry(nil)
	vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		resp, err := c.Raw().JobAPI.CompleteJob(ctx, JobKey(j.key)).JobCompletionRequest(JobCompletionRequest{}).Execute()
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, err
	}, job, jc)
	if err == nil {
		t.Fatal("handler returned nil, want the 504 error")
	}
	c.restAck(context.Background(), job, vars, err, jc)
	if got := srv.failures.Load(); got != 0 {
		t.Fatalf("failJob sent %d times, want 0", got)
	}
	if n := countLines(buf.String(), "outcome unknown"); n != 1 {
		t.Fatalf("unknown-outcome warnings = %d, want 1; log:\n%s", n, buf.String())
	}
}

// A raw CompleteJob sent with context.Background() after a logged helper
// completion failed must keep its own log claim: adopting the earlier
// invocation's claim would silence the new unknown outcome.
func TestUntracedRawCompleteJobDoesNotInheritEarlierLogClaim(t *testing.T) {
	srv := newAckServer(t, 400, 504)
	c, buf := newAckClient(t, srv.URL)
	job := &Job{key: "9", retries: 3}
	jc := c.resolveJobCommandRetry(nil)
	vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		_ = c.CompleteActivatedJob(ctx, j, nil)
		resp, err := c.Raw().JobAPI.CompleteJob(context.Background(), JobKey(j.key)).JobCompletionRequest(JobCompletionRequest{}).Execute()
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, err
	}, job, jc)
	if err == nil {
		t.Fatal("handler returned nil, want the 504 error")
	}
	c.restAck(context.Background(), job, vars, err, jc)
	if got := srv.failures.Load(); got != 0 {
		t.Fatalf("failJob sent %d times, want 0", got)
	}
	if n := countLines(buf.String(), "outcome unknown"); n != 1 {
		t.Fatalf("unknown-outcome warnings = %d, want 1; log:\n%s", n, buf.String())
	}
}

// A raw generated CompleteJob error for a fully read rejected response keeps
// its HTTP status, so it is not reported as an unknown outcome.
func TestRawCompleteJobRejectedIsNotUnknownOutcome(t *testing.T) {
	for _, status := range []int{400, 404, 429, 503} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			srv := newAckServer(t, status, status, status, status, status, status, status, status)
			c, buf := newAckClient(t, srv.URL)
			job := &Job{key: "9", retries: 3}
			jc := c.resolveJobCommandRetry(nil)
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				resp, err := c.Raw().JobAPI.CompleteJob(ctx, JobKey(j.key)).JobCompletionRequest(JobCompletionRequest{}).Execute()
				if resp != nil && resp.Body != nil {
					_ = resp.Body.Close()
				}
				return nil, err
			}, job, jc)
			if err == nil {
				t.Fatalf("handler returned nil, want the %d error", status)
			}
			if got := classifyRESTJobCommandErr(err); got == jobCommandUnknown {
				t.Fatalf("classified %d as unknown outcome", status)
			}
			c.restAck(context.Background(), job, vars, err, jc)
			if n := countLines(buf.String(), "outcome unknown"); n != 0 {
				t.Fatalf("unknown-outcome warnings = %d, want 0; log:\n%s", n, buf.String())
			}
		})
	}
}

// A raw generated CompleteJob whose rejected response body is cut off was
// never read in full: what the server answered is unknown, whatever the
// status line said.
func TestRawCompleteJobTruncatedRejectionIsUnknownOutcome(t *testing.T) {
	for _, status := range []int{400, 404} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hj, ok := w.(http.Hijacker)
				if !ok {
					t.Error("server does not support hijacking")
					return
				}
				conn, rw, err := hj.Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				defer func() { _ = conn.Close() }()
				_, _ = fmt.Fprintf(rw, "HTTP/1.1 %d %s\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{\"tit", status, http.StatusText(status))
				_ = rw.Flush()
			}))
			t.Cleanup(srv.Close)
			c, _ := newAckClient(t, srv.URL)
			_, err := c.Raw().JobAPI.CompleteJob(context.Background(), JobKey("9")).JobCompletionRequest(JobCompletionRequest{}).Execute()
			if err == nil {
				t.Fatal("CompleteJob returned nil, want the body read error")
			}
			if got := classifyRESTJobCommandErr(err); got != jobCommandUnknown {
				t.Fatalf("classified truncated %d response as %v, want unknown outcome (err: %v)", status, got, err)
			}
		})
	}
}
