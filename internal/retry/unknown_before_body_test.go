package retry

import (
	"context"
	"io"
	"net/http"
	"testing"
	"time"
)

// An unknown outcome (502/504) is warned before its error body is read: a
// stalled body must not delay OnUnknown, on the last attempt or before a retry.
func TestUnknownWarnedBeforeErrorBodyRead(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		max    int
	}{
		{"504 single attempt", http.StatusGatewayTimeout, 1},
		{"502 before retry", http.StatusBadGateway, 2},
		{"504 before retry", http.StatusGatewayTimeout, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			warned := make(chan TracedCommand, 4)
			trace := &CommandTrace{OnUnknown: func(c TracedCommand) { warned <- c }}
			ctx := WithCommandTrace(context.Background(), trace)
			g := &gatedBody{gate: make(chan error, 8)}
			tr := &Transport{Base: &bodyRT{status: tc.status, body: g}, Cfg: Config{MaxAttempts: tc.max}, Clock: instantClock{}, Random: fixedRandom(0), NonIdempotent: productionIsJobCommand}
			tt := &TraceTransport{Base: tr, IsJobCommand: func(*http.Request) bool { return true }}
			done := make(chan struct{})
			go func() {
				defer close(done)
				if resp, err := tt.RoundTrip(jobCmd(t, "completion", `{}`, ctx)); err == nil {
					_, _ = io.ReadAll(resp.Body)
					_ = resp.Body.Close()
				}
			}()
			select {
			case <-warned:
			case <-time.After(2 * time.Second):
				release(g)
				<-done
				t.Fatal("OnUnknown not called while the error body was stalled")
			}
			release(g)
			<-done
			if n := len(warned); n != 0 {
				t.Fatalf("OnUnknown called %d more times, want once in total", n)
			}
		})
	}
}

// release fails every pending and later read of g's body.
func release(g *gatedBody) {
	for i := 0; i < cap(g.gate); i++ {
		g.gate <- io.ErrUnexpectedEOF
	}
}

// seqRT answers a truncated 503 first, then blocks the retry until released.
type seqRT struct {
	calls int
	gate  chan struct{}
}

func (s *seqRT) RoundTrip(req *http.Request) (*http.Response, error) {
	s.calls++
	if s.calls == 1 {
		return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(errReader{io.ErrUnexpectedEOF}), Header: make(http.Header), Request: req}, nil
	}
	<-s.gate
	return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody, Header: make(http.Header), Request: req}, nil
}

// A retryable status whose body read fails is unknown: it is warned before the
// retry, not after the retries finish.
func TestTruncatedRetryableBodyWarnedBeforeRetry(t *testing.T) {
	warned := make(chan TracedCommand, 4)
	trace := &CommandTrace{OnUnknown: func(c TracedCommand) { warned <- c }}
	ctx := WithCommandTrace(context.Background(), trace)
	rt := &seqRT{gate: make(chan struct{})}
	tr := &Transport{Base: rt, Cfg: Config{MaxAttempts: 2}, Clock: instantClock{}, Random: fixedRandom(0), NonIdempotent: productionIsJobCommand}
	tt := &TraceTransport{Base: tr, IsJobCommand: func(*http.Request) bool { return true }}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if resp, err := tt.RoundTrip(jobCmd(t, "completion", `{}`, ctx)); err == nil {
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
		}
	}()
	select {
	case <-warned:
	case <-time.After(2 * time.Second):
		close(rt.gate)
		<-done
		t.Fatal("OnUnknown not called before the retry finished")
	}
	close(rt.gate)
	<-done
	if n := len(warned); n != 0 {
		t.Fatalf("OnUnknown called %d more times, want once in total", n)
	}
}
