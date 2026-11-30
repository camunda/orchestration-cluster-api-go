package camunda

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// overlapServer answers job commands with status (and, when truncate is set,
// a 2xx body cut short of its declared length), counting terminal commands.
type overlapServer struct {
	*httptest.Server
	terminal, failures atomic.Int32
}

func newOverlapServer(t *testing.T, status int, truncate bool) *overlapServer {
	t.Helper()
	s := &overlapServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/failure"):
			s.failures.Add(1)
			s.terminal.Add(1)
		case strings.HasSuffix(r.URL.Path, "/completion"), strings.HasSuffix(r.URL.Path, "/error"):
			s.terminal.Add(1)
		}
		if truncate {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", "100")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("{"))
			return
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(s.Close)
	return s
}

// While handlers for two activations of the same job key overlap, a raw
// command sent with an unrelated context cannot be attributed to one of them.
// It must still count for both: no worker acknowledgement may follow a raw
// terminal command that may have been applied (at most one terminal command),
// and no failJob, which decrements retries, may follow an unknown outcome.
func TestOverlappingRawUntracedCommandIsNeverFollowedByAnotherTerminalCommand(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		truncate bool
		send     func(ctx context.Context, c *CamundaClient) error
		// handlerErr is what activation B's handler returns after the command.
		handlerErr bool
	}{
		{"complete applied, handler then fails", http.StatusNoContent, false, rawComplete, true},
		{"complete 504", http.StatusGatewayTimeout, false, rawComplete, false},
		{"fail 504", http.StatusGatewayTimeout, false, rawFail, false},
		{"throw 500", http.StatusInternalServerError, false, rawThrow, false},
		{"complete truncated body", 0, true, rawComplete, false},
		{"complete truncated body swallowed", 0, true, rawComplete, true},
	} {
		for _, custom := range []bool{false, true} {
			name := tc.name
			opts := []Option{WithRetry(RetryConfig{MaxAttempts: 1})}
			if custom {
				// WithHTTPClient must keep the same guard.
				name += " (WithHTTPClient)"
				opts = append(opts, WithHTTPClient(&http.Client{}))
			}
			t.Run(name, func(t *testing.T) {
				srv := newOverlapServer(t, tc.status, tc.truncate)
				c, logs := newAckClient(t, srv.URL, opts...)
				jc := c.resolveJobCommandRetry(nil)
				jobA := &Job{key: "9", retries: 3}
				jobB := &Job{key: "9", retries: 3}
				started, release := make(chan struct{}), make(chan struct{})
				type out struct {
					vars map[string]any
					err  error
				}
				doneA := make(chan out, 1)
				go func() {
					vars, err := c.invokeHandler(context.Background(), func(context.Context, *Job) (map[string]any, error) {
						close(started)
						<-release
						return nil, nil
					}, jobA, jc)
					doneA <- out{vars, err}
				}()
				<-started
				vars, err := c.invokeHandler(context.Background(), func(context.Context, *Job) (map[string]any, error) {
					cerr := tc.send(context.Background(), c)
					if tc.handlerErr {
						return nil, errors.New("handler failed after its command")
					}
					return nil, cerr
				}, jobB, jc)
				c.restAck(context.Background(), jobB, vars, err, jc)
				close(release)
				a := <-doneA
				c.restAck(context.Background(), jobA, a.vars, a.err, jc)
				if got := srv.terminal.Load(); got != 1 {
					t.Fatalf("terminal commands sent = %d, want 1 (the raw command only)", got)
				}
				if got := countLines(logs.String(), "outcome unknown"); got > 1 {
					t.Fatalf("unknown outcome warned %d times, want at most once:\n%s", got, logs.String())
				}
			})
		}
	}
}

// A raw command with an unknown outcome is warned about exactly once, at the
// point its outcome becomes unknown, however long an observing handler runs:
// here the first-registered activation's handler stays blocked until after
// the warning must already have been emitted.
func TestRawUnknownOutcomeWarnedOnceDespiteBlockedObserver(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		truncate bool
		send     func(ctx context.Context, c *CamundaClient) error
	}{
		{"fail 504", http.StatusGatewayTimeout, false, rawFail},
		{"complete 504", http.StatusGatewayTimeout, false, rawComplete},
		{"complete truncated body", 0, true, rawComplete},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newOverlapServer(t, tc.status, tc.truncate)
			c, logs := newAckClient(t, srv.URL, WithRetry(RetryConfig{MaxAttempts: 1}))
			jc := c.resolveJobCommandRetry(nil)
			jobA := &Job{key: "9", retries: 3}
			started, release := make(chan struct{}), make(chan struct{})
			doneA := make(chan struct{})
			go func() {
				defer close(doneA)
				vars, err := c.invokeHandler(context.Background(), func(context.Context, *Job) (map[string]any, error) {
					close(started)
					<-release // a slow or blocked observer
					return nil, nil
				}, jobA, jc)
				c.restAck(context.Background(), jobA, vars, err, jc)
			}()
			<-started
			_ = tc.send(context.Background(), c) // outside any handler: raw
			if got := countLines(logs.String(), "outcome unknown"); got != 1 {
				t.Fatalf("unknown outcome warned %d times while an observer is blocked, want 1:\n%s", got, logs.String())
			}
			close(release)
			<-doneA
			if got := srv.terminal.Load(); got != 1 {
				t.Fatalf("terminal commands sent = %d, want 1 (the raw command only)", got)
			}
			if got := countLines(logs.String(), "outcome unknown"); got != 1 {
				t.Fatalf("unknown outcome warned %d times, want 1:\n%s", got, logs.String())
			}
		})
	}
}
