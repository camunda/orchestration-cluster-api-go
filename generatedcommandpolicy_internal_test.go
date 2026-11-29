package camunda

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// Camunda/orchestration-cluster-api-go#254: a generated job command the handler
// sends for its own job follows the worker's retry policy and lease deadline,
// and an unknown outcome that ends after the handler returned is still warned
// about.

// A generated FailJob on the handler's own job is retried within the lease and
// stops at deadline - margin, exactly like FailActivatedJob.
func TestGeneratedFailJobFollowsWorkerLeasePolicy(t *testing.T) {
	for _, tc := range []struct {
		name string
		send func(ctx context.Context, c *CamundaClient, j *Job) error
	}{
		{"generated", func(ctx context.Context, c *CamundaClient, j *Job) error {
			return c.FailJob(ctx, JobKey(j.key), JobFailRequest{})
		}},
		{"helper", func(ctx context.Context, c *CamundaClient, j *Job) error {
			return c.FailActivatedJob(ctx, j, errors.New("boom"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := &stepClock{now: time.Unix(1000, 0)}
			var mu sync.Mutex
			var sent []time.Time
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				mu.Lock()
				sent = append(sent, clk.Now())
				mu.Unlock()
				w.WriteHeader(http.StatusGatewayTimeout)
			}))
			t.Cleanup(srv.Close)
			c, _ := newAckClient(t, srv.URL, WithClock(clk),
				WithRetry(RetryConfig{MaxAttempts: 50, BaseDelay: 10 * time.Millisecond, MaxDelay: 10 * time.Millisecond}))
			// The client-wide config does not retry unfenced commands; the
			// worker's does. The worker's must win for the handler's job.
			jc := JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryWithinLease, LeaseMargin: 20 * time.Millisecond}
			deadline := clk.Now().Add(80 * time.Millisecond)
			job := &Job{key: "9", retries: 3, deadline: deadline}
			_, _ = c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				return nil, tc.send(ctx, c, j)
			}, job, jc)
			mu.Lock()
			defer mu.Unlock()
			if len(sent) < 2 || len(sent) >= 50 {
				t.Fatalf("attempts = %d, want within-lease retries", len(sent))
			}
			if !sent[len(sent)-1].Before(deadline.Add(-20 * time.Millisecond)) {
				t.Fatal("an attempt was sent after deadline - margin")
			}
		})
	}
}

// The policy only applies to the handler's own job: a generated command on
// another job keeps the client-wide rule (no unfenced retry after unknown).
func TestGeneratedCommandOnOtherJobKeepsClientPolicy(t *testing.T) {
	srv := newAckServer(t, http.StatusGatewayTimeout)
	c, _ := newAckClient(t, srv.URL)
	jc := JobCommandRetryConfig{UnfencedFailAndError: UnfencedRetryWithinLease}
	job := &Job{key: "9", retries: 3, deadline: c.clock.Now().Add(time.Hour)}
	_, _ = c.invokeHandler(context.Background(), func(ctx context.Context, _ *Job) (map[string]any, error) {
		_ = c.FailJob(ctx, JobKey("10"), JobFailRequest{})
		return nil, nil
	}, job, jc)
	if got := srv.failures.Load(); got != 1 {
		t.Fatalf("failJob attempts on another job = %d, want 1", got)
	}
}

// A generated command still in flight when the handler returns, that then
// ends with an unknown outcome, is warned about exactly once.
func TestLateUnknownGeneratedCommandIsWarnedOnce(t *testing.T) {
	srv, _, arrived, release := gatedServer(t, http.StatusGatewayTimeout)
	c, logs := newAckClient(t, srv.URL, WithRetry(RetryConfig{MaxAttempts: 1}))
	job := &Job{key: "9", retries: 3}
	done := make(chan error, 1)
	vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		go func() { done <- c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{}) }()
		<-arrived
		return nil, nil
	}, job, c.resolveJobCommandRetry(nil))
	c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
	if n := countLines(logs.String(), "[WARN]"); n != 0 {
		t.Fatalf("warned before the command finished:\n%s", logs.String())
	}
	close(release)
	if lerr := <-done; lerr == nil {
		t.Fatal("late command error = nil, want the 504")
	}
	if n := countLines(logs.String(), "[WARN] camunda job 9: completeJob"); n != 1 {
		t.Fatalf("late unknown outcome warned %d time(s), want 1:\n%s", n, logs.String())
	}
}

// A late helper command reconciled by the trace is not logged a second time
// by the helper itself.
func TestLateUnknownHelperCommandIsWarnedOnce(t *testing.T) {
	srv, _, arrived, release := gatedServer(t, http.StatusGatewayTimeout)
	c, logs := newAckClient(t, srv.URL, WithRetry(RetryConfig{MaxAttempts: 1}))
	job := &Job{key: "9", retries: 3}
	done := make(chan error, 1)
	vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		go func() { done <- c.CompleteActivatedJob(ctx, j, nil) }()
		<-arrived
		return nil, nil
	}, job, c.resolveJobCommandRetry(nil))
	c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
	close(release)
	<-done
	if n := countLines(logs.String(), "[WARN] camunda job 9: completeJob"); n != 1 {
		t.Fatalf("late unknown outcome warned %d time(s), want 1:\n%s", n, logs.String())
	}
}

// truncatedBodyServer sends 200 headers for a job command, waits for release,
// then ends the response short of its declared Content-Length.
func truncatedBodyServer(t *testing.T) (*httptest.Server, chan struct{}, chan struct{}) {
	t.Helper()
	arrived := make(chan struct{}, 16)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.Path, "/jobs/") {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		select {
		case arrived <- struct{}{}:
		default:
		}
		<-release
		_, _ = w.Write([]byte("{"))
	}))
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		srv.Close()
	})
	return srv, arrived, release
}

// A generated command whose 2xx body is truncated after the handler returned
// is an unknown outcome, warned about exactly once.
func TestLateTruncatedBodyGeneratedCommandIsWarnedOnce(t *testing.T) {
	srv, arrived, release := truncatedBodyServer(t)
	c, logs := newAckClient(t, srv.URL, WithRetry(RetryConfig{MaxAttempts: 1}))
	job := &Job{key: "9", retries: 3}
	done := make(chan error, 1)
	vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		go func() { done <- c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{}) }()
		<-arrived
		return nil, nil
	}, job, c.resolveJobCommandRetry(nil))
	c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
	close(release)
	if lerr := <-done; lerr == nil {
		t.Fatal("late command error = nil, want the body-read error")
	}
	if n := countLines(logs.String(), "[WARN] camunda job 9: completeJob"); n != 1 {
		t.Fatalf("late truncated body warned %d time(s), want 1:\n%s", n, logs.String())
	}
}

// A handler that swallows a truncated-body error still gets the unknown
// outcome reconciled and warned about exactly once.
func TestSwallowedTruncatedBodyGeneratedCommandIsWarnedOnce(t *testing.T) {
	srv, _, release := truncatedBodyServer(t)
	close(release)
	c, logs := newAckClient(t, srv.URL, WithRetry(RetryConfig{MaxAttempts: 1}))
	job := &Job{key: "9", retries: 3}
	vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
		if cerr := c.CompleteJob(ctx, JobKey(j.key), JobCompletionRequest{}); cerr == nil {
			t.Error("CompleteJob error = nil, want the body-read error")
		}
		return nil, nil
	}, job, c.resolveJobCommandRetry(nil))
	c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
	if n := countLines(logs.String(), "[WARN] camunda job 9: completeJob"); n != 1 {
		t.Fatalf("swallowed truncated body warned %d time(s), want 1:\n%s", n, logs.String())
	}
}
