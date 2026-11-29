package retry

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"
)

// Camunda/orchestration-cluster-api-go#254: every request body the job-command
// layer opens, and every response body it receives, is closed on every path.

type bodyTracker struct {
	mu   sync.Mutex
	open int
}

type trackedReqBody struct {
	io.Reader
	t    *bodyTracker
	once sync.Once
}

func (b *trackedReqBody) Close() error {
	b.once.Do(func() { b.t.mu.Lock(); b.t.open--; b.t.mu.Unlock() })
	return nil
}

func (t *bodyTracker) body(s string) io.ReadCloser {
	t.mu.Lock()
	t.open++
	t.mu.Unlock()
	return &trackedReqBody{Reader: bytes.NewReader([]byte(s)), t: t}
}

func (t *bodyTracker) unclosed() int { t.mu.Lock(); defer t.mu.Unlock(); return t.open }

type failingSleepClock struct{ instantClock }

func (failingSleepClock) Sleep(context.Context, time.Duration) error { return context.Canceled }

func TestJobCommandReleasesBodiesOnEveryPath(t *testing.T) {
	start := time.Unix(1000, 0)
	for _, tc := range []struct {
		name   string
		status int
		clock  Clock
		policy JobCommandPolicy
	}{
		{"backoff interrupted", http.StatusServiceUnavailable, failingSleepClock{}, JobCommandPolicy{}},
		{"lease cutoff before retry", http.StatusServiceUnavailable, instantClock{}, JobCommandPolicy{
			UnfencedWithinLease: true, Deadline: start.Add(time.Millisecond), Now: func() time.Time { return start }}},
		{"unknown not retried", http.StatusGatewayTimeout, instantClock{}, JobCommandPolicy{}},
		{"retries exhausted", http.StatusServiceUnavailable, instantClock{}, JobCommandPolicy{}},
		{"settled on retry", 0, instantClock{}, JobCommandPolicy{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reqs, resps := &bodyTracker{}, &bodyTracker{}
			calls := 0
			tr := strictTransport(nil)
			tr.Clock = tc.clock
			tr.Base = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				_, _ = io.Copy(io.Discard, r.Body)
				_ = r.Body.Close() // as net/http does
				st := tc.status
				if st == 0 {
					st = http.StatusServiceUnavailable
					if calls > 1 {
						st = http.StatusNotFound
					}
				}
				return &http.Response{StatusCode: st, Header: http.Header{}, Body: resps.body("x"), Request: r}, nil
			})
			r, err := http.NewRequestWithContext(WithJobCommandPolicy(context.Background(), tc.policy),
				http.MethodPost, "http://example/v2/jobs/1/failure", nil)
			if err != nil {
				t.Fatal(err)
			}
			r.Body = reqs.body(`{}`)
			r.GetBody = func() (io.ReadCloser, error) { return reqs.body(`{}`), nil }
			resp, err := tr.RoundTrip(r)
			if resp != nil {
				_ = resp.Body.Close()
			}
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if n := reqs.unclosed(); n != 0 {
				t.Fatalf("%d request bod(ies) left open", n)
			}
			if n := resps.unclosed(); n != 0 {
				t.Fatalf("%d response bod(ies) left open", n)
			}
		})
	}
}

// A command sent with a traced context and no policy of its own follows the
// policy registered for its job; other jobs keep the zero policy.
func TestTraceJobPolicyAppliesToUnpoliciedCommand(t *testing.T) {
	start := time.Unix(1000, 0)
	trace := &CommandTrace{}
	var res *JobCommandResult
	trace.SetJobPolicy("1", func() JobCommandPolicy {
		res = &JobCommandResult{}
		return JobCommandPolicy{UnfencedWithinLease: true, Deadline: start.Add(time.Hour),
			Now: func() time.Time { return start }, Result: res}
	})
	for _, tc := range []struct {
		key   string
		calls int
	}{{"1", 4}, {"2", 1}} {
		stub := &stubRT{statuses: []int{http.StatusGatewayTimeout}}
		r, err := http.NewRequestWithContext(WithCommandTrace(context.Background(), &CommandTrace{policies: trace.policies}),
			http.MethodPost, "http://example/v2/jobs/"+tc.key+"/failure", bytes.NewReader([]byte(`{}`)))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := strictTransport(stub).RoundTrip(r)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if stub.calls != tc.calls {
			t.Fatalf("job %s: calls = %d, want %d", tc.key, stub.calls, tc.calls)
		}
	}
	if res == nil || res.Attempts != 4 || !res.Unknown {
		t.Fatalf("registered policy's Result = %+v", res)
	}
}
