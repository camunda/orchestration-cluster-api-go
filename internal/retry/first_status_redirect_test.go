package retry

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// advancingClock is a fake clock whose sleeps advance now and are counted.
type advancingClock struct {
	now    time.Time
	sleeps []time.Duration
}

func (c *advancingClock) Sleep(_ context.Context, d time.Duration) error {
	c.sleeps = append(c.sleeps, d)
	c.now = c.now.Add(d)
	return nil
}

// The answer a command already got on another transport (FirstStatus) stands
// for the original request's first attempt only. A redirect hop inherits the
// policy but must not replay that answer: it would wait a second backoff, and
// within a short lease the redirected command would never be sent.
func TestFirstStatusNotReplayedOnRedirectHop(t *testing.T) {
	const backoff = 50 * time.Millisecond
	for _, tc := range []struct {
		name     string
		redirect bool
		lease    time.Duration
	}{
		{"redirect, long lease", true, time.Minute},
		{"redirect, lease allows one backoff but not two", true, 80 * time.Millisecond},
		{"no redirect", false, 80 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var original, moved atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				switch r.URL.Path {
				case "/v2/jobs/5/failure":
					original.Add(1)
					if tc.redirect {
						w.Header().Set("Location", "/moved/v2/jobs/5/failure")
						w.WriteHeader(http.StatusTemporaryRedirect)
						return
					}
				case "/moved/v2/jobs/5/failure":
					moved.Add(1)
				default:
					t.Errorf("unexpected path %s", r.URL.Path)
				}
				w.WriteHeader(http.StatusNoContent)
			}))
			defer srv.Close()

			clock := &advancingClock{now: time.Unix(1000, 0)}
			hc := &http.Client{Transport: &Transport{
				Base:          http.DefaultTransport,
				Cfg:           Config{MaxAttempts: 3, BaseDelay: backoff, MaxDelay: backoff},
				Clock:         clock,
				Random:        fixedRandom(1),
				NonIdempotent: productionIsJobCommand,
			}}
			ctx := WithJobCommandPolicy(context.Background(), JobCommandPolicy{
				JobKey:              "5",
				UnfencedWithinLease: true,
				Deadline:            clock.now.Add(tc.lease),
				Now:                 func() time.Time { return clock.now },
				UnknownIsFinal:      true,
				FirstStatus:         http.StatusServiceUnavailable,
				FirstBody:           `{"title":"RESOURCE_EXHAUSTED"}`,
			})
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/failure", strings.NewReader(`{"retries":1}`))
			if err != nil {
				t.Fatal(err)
			}
			resp, err := hc.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			finish(resp)

			wantMoved := int32(0)
			if tc.redirect {
				wantMoved = 1
			}
			if original.Load() != 1 || moved.Load() != wantMoved {
				t.Errorf("original hits %d, redirect target hits %d, want 1 and %d", original.Load(), moved.Load(), wantMoved)
			}
			if resp.StatusCode != http.StatusNoContent {
				t.Errorf("status %d, want 204", resp.StatusCode)
			}
			if len(clock.sleeps) != 1 || clock.sleeps[0] != backoff {
				t.Errorf("slept %v, want exactly one backoff of %v", clock.sleeps, backoff)
			}
		})
	}
}
