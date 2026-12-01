package camunda

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A completion redirected to another URL whose outcome is unknown (the
// redirect target answers 502, or 500) keeps its original request identity:
// the error is the handler's own completion, so the worker never sends an
// automatic failJob after it (camunda/orchestration-cluster-api-go#303).
// Matrix: default (SDK retry on/off) or custom client x redirect code x
// untraced or traced send.
func TestRedirectedCompletionUnknownNeverFailsJob(t *testing.T) {
	for _, client := range []string{"default", "default-noretry", "custom"} {
		for _, code := range []int{307, 308} {
			for _, status := range []int{http.StatusBadGateway, http.StatusInternalServerError} {
				for _, traced := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/%d/%d/traced=%v", client, code, status, traced), func(t *testing.T) {
						var moved, failures atomic.Int32
						srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							switch {
							case r.URL.Path == "/v2/jobs/9/completion":
								w.Header().Set("Location", "/moved/v2/jobs/9/completion")
								w.WriteHeader(code)
							case strings.HasPrefix(r.URL.Path, "/moved/"):
								moved.Add(1)
								w.WriteHeader(status)
							case strings.HasSuffix(r.URL.Path, "/failure"):
								failures.Add(1)
								w.WriteHeader(http.StatusNoContent)
							default:
								w.WriteHeader(http.StatusNoContent)
							}
						}))
						defer srv.Close()
						var opts []Option
						switch client {
						case "default-noretry":
							opts = append(opts, WithRetry(RetryConfig{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond}))
						case "custom":
							opts = append(opts, WithHTTPClient(&http.Client{}))
						}
						c, _ := newAckClient(t, srv.URL, opts...)
						job := &Job{key: "9", retries: 3}
						vars, err := c.invokeHandler(context.Background(), func(hctx context.Context, _ *Job) (map[string]any, error) {
							ctx := context.Background()
							if traced {
								ctx = hctx
							}
							return nil, c.CompleteJob(ctx, JobKey("9"), JobCompletionRequest{})
						}, job, c.resolveJobCommandRetry(nil))
						c.restAck(context.Background(), job, vars, err, c.resolveJobCommandRetry(nil))
						if moved.Load() == 0 {
							t.Fatal("redirect not followed")
						}
						if failures.Load() != 0 {
							t.Fatalf("sent %d automatic failJob after a completion with an unknown outcome", failures.Load())
						}
					})
				}
			}
		}
	}
}
