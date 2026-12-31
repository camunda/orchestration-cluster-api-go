package retry

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type trackedBody struct {
	io.Reader
	closed bool
}

func (b *trackedBody) Close() error { b.closed = true; return nil }

type sleepFunc func(context.Context, time.Duration) error

func (f sleepFunc) Sleep(ctx context.Context, d time.Duration) error { return f(ctx, d) }

// Every body GetBody opens is sent or closed, on each retry path: none is
// opened when the call is not retried, and none is abandoned when the backoff
// is interrupted.
func TestRewoundBodiesAreClosed(t *testing.T) {
	interrupted := errors.New("interrupted")
	paths := map[string]string{
		"initiating":  "http://x/v2/messages/publication",
		"job command": "http://x/v2/jobs/5/completion",
		"generic":     "http://x/v2/other",
	}
	cases := []struct {
		name      string
		status    int
		sleepErr  error
		wantOpens int
		wantSends int
	}{
		{"success", 200, nil, 0, 1},
		{"attempts exhausted", 503, nil, 2, 3},
		{"interrupted backoff", 503, interrupted, -1, 1},
	}
	for pathName, url := range paths {
		for _, tc := range cases {
			t.Run(pathName+"/"+tc.name, func(t *testing.T) {
				var opened []*trackedBody
				open := func() (io.ReadCloser, error) {
					b := &trackedBody{Reader: strings.NewReader("{}")}
					opened = append(opened, b)
					return b, nil
				}
				sends := 0
				tr := &Transport{
					Base: rtFunc(func(r *http.Request) (*http.Response, error) {
						sends++
						_ = r.Body.Close()
						return &http.Response{StatusCode: tc.status, Body: http.NoBody, Header: http.Header{}, Request: r}, nil
					}),
					Cfg:                         Config{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
					Clock:                       sleepFunc(func(context.Context, time.Duration) error { return tc.sleepErr }),
					Random:                      fixedRandom(0.5),
					NonIdempotent:               productionIsJobCommand,
					Initiating:                  func(r *http.Request) bool { return strings.HasSuffix(r.URL.Path, "/publication") },
					RetryInitiationBackpressure: true,
				}
				r, _ := http.NewRequest(http.MethodPost, url, strings.NewReader("{}"))
				r.GetBody = open
				resp, err := tr.RoundTrip(r)
				if err == nil {
					finish(resp)
				}
				if !errors.Is(err, tc.sleepErr) {
					t.Errorf("err = %v, want %v", err, tc.sleepErr)
				}
				// A job command also opens (and closes) one to read its lease token.
				if sends != tc.wantSends || (tc.wantOpens >= 0 && pathName != "job command" && len(opened) != tc.wantOpens) {
					t.Errorf("%d sends, %d opened bodies; want %d, %d", sends, len(opened), tc.wantSends, tc.wantOpens)
				}
				for i, b := range opened {
					if !b.closed {
						t.Errorf("body %d opened by GetBody was never closed", i)
					}
				}
			})
		}
	}
}
