package camunda

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// A raw command's definite-failure response (400, or 429/503 once retries are
// exhausted) is returned by the generated client as a *GenericOpenAPIError with
// no request URL. When the handler returns it, the worker must recognise it as
// the handler's own command failing and send no failJob (which would decrement
// retries), whether one or two activations of the job are running.
func TestRawDefiniteFailureResponseNeverFailsJob(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		send   func(ctx context.Context, c *CamundaClient) error
	}{
		{"complete 400", http.StatusBadRequest, `{"title":"bad","detail":"invalid variables","status":400}`, rawComplete},
		{"throw 400", http.StatusBadRequest, `{"title":"bad","detail":"bad code","status":400}`, rawThrow},
		{"complete 429", http.StatusTooManyRequests, `{"title":"busy"}`, rawComplete},
		{"fail 503", http.StatusServiceUnavailable, "", rawFail},
	} {
		for _, overlap := range []bool{false, true} {
			for _, custom := range []bool{false, true} {
				name := tc.name
				if overlap {
					name += " (overlapping)"
				}
				opts := []Option{WithRetry(RetryConfig{MaxAttempts: 1})}
				if custom {
					name += " (WithHTTPClient)"
					opts = append(opts, WithHTTPClient(&http.Client{}))
				}
				t.Run(name, func(t *testing.T) {
					var failures atomic.Int32
					srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if strings.HasSuffix(r.URL.Path, "/failure") {
							failures.Add(1)
						}
						if tc.body != "" {
							w.Header().Set("Content-Type", "application/problem+json")
						}
						w.WriteHeader(tc.status)
						_, _ = w.Write([]byte(tc.body))
					}))
					t.Cleanup(srv.Close)
					c, _ := newAckClient(t, srv.URL, opts...)
					jc := c.resolveJobCommandRetry(nil)
					jobA := &Job{key: "9", retries: 3}
					jobB := &Job{key: "9", retries: 3}
					release := make(chan struct{})
					doneA := make(chan struct{})
					if overlap {
						started := make(chan struct{})
						go func() {
							defer close(doneA)
							_, _ = c.invokeHandler(context.Background(), func(context.Context, *Job) (map[string]any, error) {
								close(started)
								<-release
								return nil, errBoom
							}, jobA, jc)
						}()
						<-started
					}
					vars, err := c.invokeHandler(context.Background(), func(context.Context, *Job) (map[string]any, error) {
						return nil, tc.send(context.Background(), c)
					}, jobB, jc)
					if err == nil {
						t.Fatal("handler error lost")
					}
					c.restAck(context.Background(), jobB, vars, err, jc)
					close(release)
					if overlap {
						<-doneA
					}
					raw := int32(0)
					if strings.HasSuffix(tc.name, "503") && strings.HasPrefix(tc.name, "fail") {
						raw = 1 // the handler's own raw failJob
					}
					if got := failures.Load() - raw; got != 0 {
						t.Fatalf("worker sent failJob %d times after the raw command's definite failure", got)
					}
				})
			}
		}
	}
}

type boomErr struct{}

func (boomErr) Error() string { return "boom" }

var errBoom error = boomErr{}

// An activation whose handler starts while a raw command for the same job key,
// sent outside any handler's context, is still in flight must observe that
// command: its worker must not send a terminal command after it, whatever
// the command's outcome turns out to be.
func TestActivationRegisteredDuringRawCommandObservesIt(t *testing.T) {
	for _, custom := range []bool{false, true} {
		name := "default transport"
		opts := []Option{WithRetry(RetryConfig{MaxAttempts: 1})}
		if custom {
			name = "WithHTTPClient"
			opts = append(opts, WithHTTPClient(&http.Client{}))
		}
		t.Run(name, func(t *testing.T) {
			var terminal atomic.Int32
			arrived, release := make(chan struct{}), make(chan struct{})
			var first atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				terminal.Add(1)
				if first.CompareAndSwap(false, true) {
					close(arrived)
					<-release
				}
				w.WriteHeader(http.StatusGatewayTimeout)
			}))
			t.Cleanup(srv.Close)
			c, _ := newAckClient(t, srv.URL, opts...)
			jc := c.resolveJobCommandRetry(nil)
			rawDone := make(chan struct{})
			go func() {
				defer close(rawDone)
				_ = rawComplete(context.Background(), c)
			}()
			<-arrived
			job := &Job{key: "9", retries: 3}
			vars, err := c.invokeHandler(context.Background(), func(context.Context, *Job) (map[string]any, error) {
				close(release)
				<-rawDone
				return nil, nil
			}, job, jc)
			c.restAck(context.Background(), job, vars, err, jc)
			if got := terminal.Load(); got != 1 {
				t.Fatalf("terminal commands sent = %d, want 1 (the raw command only)", got)
			}
		})
	}
}
