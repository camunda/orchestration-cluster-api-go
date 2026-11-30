package retry

import (
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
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
