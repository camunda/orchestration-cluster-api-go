package camunda

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestActivationErrorDelayDoublesCapsAndJitters(t *testing.T) {
	ms := time.Millisecond
	ceilings := []time.Duration{100 * ms, 200 * ms, 400 * ms, 800 * ms, 1600 * ms, 2000 * ms, 2000 * ms}
	for i, ceiling := range ceilings {
		attempt := i + 1
		if got := activationErrorDelay(fixedRandom(0), attempt, 0); got != ceiling/2 {
			t.Errorf("attempt %d, rand 0: got %v, want %v", attempt, got, ceiling/2)
		}
		if got := activationErrorDelay(fixedRandom(0.5), attempt, 0); got != ceiling*3/4 {
			t.Errorf("attempt %d, rand 0.5: got %v, want %v", attempt, got, ceiling*3/4)
		}
		if got := activationErrorDelay(fixedRandom(0.999999), attempt, 0); got >= ceiling || got < ceiling/2 {
			t.Errorf("attempt %d: got %v, want within [%v, %v)", attempt, got, ceiling/2, ceiling)
		}
	}
	// pollInterval is the floor when it is larger than the computed delay.
	if got := activationErrorDelay(fixedRandom(0), 1, 5*time.Second); got != 5*time.Second {
		t.Errorf("floor: got %v, want 5s", got)
	}
}

// stopAfterClock records waits and cancels the run once it has seen n of them.
type stopAfterClock struct {
	mu     sync.Mutex
	t      time.Time
	sleeps []time.Duration
	n      int
	cancel context.CancelFunc
}

func (c *stopAfterClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }

func (c *stopAfterClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sleeps = append(c.sleeps, d)
	c.t = c.t.Add(d)
	if len(c.sleeps) >= c.n {
		c.cancel()
	}
	return nil
}

func (c *stopAfterClock) After(d time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	c.mu.Lock()
	c.t = c.t.Add(d)
	ch <- c.t
	c.mu.Unlock()
	return ch
}

// TestJobWorkerBacksOffFailedActivations pins that consecutive failed
// activations wait the kernel retry delay (doubling, capped at 2s), that a
// successful activation resets the counter, and that an empty poll still waits
// pollInterval.
func TestJobWorkerBacksOffFailedActivations(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/jobs/activation") {
			rw.WriteHeader(http.StatusNotFound)
			return
		}
		// Calls 1-6 fail, call 7 succeeds empty, then failures resume.
		if calls.Add(1) == 7 {
			rw.Header().Set("Content-Type", "application/json")
			_, _ = rw.Write([]byte(`{"jobs":[]}`))
			return
		}
		rw.Header().Set("Content-Type", "application/problem+json")
		rw.WriteHeader(http.StatusBadRequest)
		_, _ = rw.Write([]byte(`{"title":"bad","status":400}`))
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := &stopAfterClock{t: time.Unix(1_000_000, 0), n: 9, cancel: cancel}
	c, err := New(WithRestAddress(srv.URL), WithLogLevel(LogOff), WithClock(clock), WithRandom(fixedRandom(0)))
	if err != nil {
		t.Fatal(err)
	}
	w := c.NewJobWorker("t", func(context.Context, *Job) (map[string]any, error) { return nil, nil },
		WithPollInterval(10*time.Millisecond))
	_ = w.Run(ctx)

	ms := time.Millisecond
	want := []time.Duration{50 * ms, 100 * ms, 200 * ms, 400 * ms, 800 * ms, 1000 * ms, 10 * ms, 50 * ms, 100 * ms}
	clock.mu.Lock()
	got := append([]time.Duration(nil), clock.sleeps...)
	clock.mu.Unlock()
	if len(got) != len(want) {
		t.Fatalf("waits %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("waits %v, want %v", got, want)
		}
	}
}
