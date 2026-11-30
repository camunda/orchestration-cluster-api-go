package retry

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// bodyRT answers once with status and the given body.
type bodyRT struct {
	status int
	body   io.ReadCloser
}

func (b *bodyRT) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: b.status, Body: b.body, Header: make(http.Header), Request: req}, nil
}

type gatedBody struct {
	gate chan error
}

func (g *gatedBody) Read([]byte) (int, error) { return 0, <-g.gate }
func (g *gatedBody) Close() error             { return nil }

// The reservation must last until the response body is finished: a command
// whose 400 headers arrived but whose body read later fails has an unknown
// outcome, so no other terminal command may be sent in between.
func TestReservationHeldUntilBodyFinished(t *testing.T) {
	for _, tc := range []struct {
		name   string
		finish func(io.ReadCloser, *gatedBody)
	}{
		{"read error", func(rc io.ReadCloser, g *gatedBody) {
			g.gate <- io.ErrUnexpectedEOF
			_, _ = rc.Read(make([]byte, 1))
		}},
		{"close", func(rc io.ReadCloser, _ *gatedBody) { _ = rc.Close() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trace := &CommandTrace{}
			ctx := WithCommandTrace(context.Background(), trace)
			g := &gatedBody{gate: make(chan error, 1)}
			tt := &TraceTransport{Base: &bodyRT{status: 400, body: g}, IsJobCommand: func(*http.Request) bool { return true }}
			resp, err := tt.RoundTrip(jobCmd(t, "completion", `{}`, ctx))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tt.RoundTrip(jobCmd(t, "failure", `{}`, ctx)); !errors.Is(err, ErrTerminalCommandRefused) {
				t.Fatalf("command sent while first body unfinished: err = %v", err)
			}
			if trace.Seal("7") {
				t.Fatal("Seal allowed worker ack while first body unfinished")
			}
			tc.finish(resp.Body, g)
			if trace.inFlight[jobKeyOf(resp.Request)] != 0 {
				t.Fatal("reservation not released after body finished")
			}
		})
	}
}

// countRT answers 400 with a gated body for the first request and counts every
// later request that reached the wire.
type countRT struct {
	first *gatedBody
	sent  atomic.Int32
}

func (c *countRT) RoundTrip(req *http.Request) (*http.Response, error) {
	if c.sent.Add(1) == 1 {
		return &http.Response{StatusCode: 400, Body: c.first, Header: make(http.Header), Request: req}, nil
	}
	return &http.Response{StatusCode: 204, Body: http.NoBody, Header: make(http.Header), Request: req}, nil
}

// Concurrent Read failure and Close of the first command's body must record
// the unknown outcome before the reservation is freed: a second terminal
// command or a worker ack racing them must never be admitted. Run with -race.
func TestReservationReleaseRecordsOutcomeFirst(t *testing.T) {
	for i := 0; i < 200; i++ {
		trace := &CommandTrace{}
		ctx := WithCommandTrace(context.Background(), trace)
		g := &gatedBody{gate: make(chan error, 1)}
		rt := &countRT{first: g}
		tt := &TraceTransport{Base: rt, IsJobCommand: func(*http.Request) bool { return true }}
		resp, err := tt.RoundTrip(jobCmd(t, "completion", `{}`, ctx))
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		stop := make(chan struct{})
		var admitted, sealed atomic.Bool
		wg.Add(3)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if r, err := tt.RoundTrip(jobCmd(t, "failure", `{}`, ctx)); err == nil {
					admitted.Store(true)
					_ = r.Body.Close()
				}
				if trace.Seal("7") {
					sealed.Store(true)
				}
			}
		}()
		go func() { defer wg.Done(); _, _ = resp.Body.Read(make([]byte, 1)) }()
		go func() { defer wg.Done(); _ = resp.Body.Close(); g.gate <- io.ErrUnexpectedEOF }()
		time.Sleep(time.Millisecond)
		close(stop)
		wg.Wait()
		if admitted.Load() || rt.sent.Load() != 1 {
			t.Fatalf("iteration %d: second terminal command admitted before the first was settled", i)
		}
		if sealed.Load() {
			t.Fatalf("iteration %d: worker ack sealed before the first command was settled", i)
		}
		if _, ok := trace.PossiblyApplied("7"); !ok {
			t.Fatalf("iteration %d: first command not recorded as possibly applied", i)
		}
	}
}
