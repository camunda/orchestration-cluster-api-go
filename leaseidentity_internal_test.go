package camunda

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
)

// The lease identity of a job command travels with its request on every client
// path, so a handler error from a command on another activation of the same
// job (lease B) is never attributed to the current one (lease A) and never
// suppresses A's automatic failJob, while A's own command error still does
// (camunda/orchestration-cluster-api-go#300).
func TestLeaseIdentityOnEveryClientPath(t *testing.T) {
	for _, path := range []string{"facade/sdk", "facade/custom", "raw/sdk", "raw/custom"} {
		for _, outcome := range []string{"api 400", "transport reset"} {
			for _, ctxKind := range []string{"handler ctx", "background ctx"} {
				for _, tc := range []struct {
					name     string
					token    string
					wantFail int32
				}{
					{"other activation", "B", 1},
					{"own activation", "A", 0},
				} {
					t.Run(strings.Join([]string{path, outcome, ctxKind, tc.name}, "/"), func(t *testing.T) {
						var failures atomic.Int32
						srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							switch {
							case strings.HasSuffix(r.URL.Path, "/failure"):
								failures.Add(1)
								w.WriteHeader(http.StatusNoContent)
							case outcome == "api 400":
								w.WriteHeader(http.StatusBadRequest)
							default:
								hj, ok := w.(http.Hijacker)
								if !ok {
									t.Error("no hijacker")
									return
								}
								c, _, _ := hj.Hijack()
								_ = c.Close()
							}
						}))
						t.Cleanup(srv.Close)
						var opts []Option
						if strings.HasSuffix(path, "/custom") {
							opts = append(opts, WithHTTPClient(&http.Client{}))
						}
						c, _ := newAckClient(t, srv.URL, opts...)
						jc := c.resolveJobCommandRetry(nil)
						job := &Job{key: "9", retries: 3, leaseToken: "A"}
						body := camundaapi.JobCompletionRequest{}
						body.SetJobLeaseToken(camundaapi.JobLeaseToken(tc.token))
						vars, err := c.invokeHandler(context.Background(), func(hctx context.Context, _ *Job) (map[string]any, error) {
							ctx := hctx
							if ctxKind == "background ctx" {
								ctx = context.Background()
							}
							if strings.HasPrefix(path, "raw/") {
								_, err := c.Raw().JobAPI.CompleteJob(ctx, "9").JobCompletionRequest(body).Execute()
								return nil, err
							}
							return nil, c.CompleteJob(ctx, "9", body)
						}, job, jc)
						if err == nil {
							t.Fatal("handler command did not fail")
						}
						c.restAck(context.Background(), job, vars, err, jc)
						if got := failures.Load(); got != tc.wantFail {
							t.Fatalf("failJob sent %d times, want %d (handler error: %v)", got, tc.wantFail, err)
						}
					})
				}
			}
		}
	}
}
