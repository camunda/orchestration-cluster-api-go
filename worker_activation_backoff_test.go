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

// runSidecarScript runs the sidecar poll against a server that fails every
// call except those in okCalls (1-based, which return no jobs), and returns
// the first n waits.
func runSidecarScript(t *testing.T, streamUp bool, okCalls map[int32]bool, n int) []time.Duration {
	return runSidecarScriptMult(t, streamUp, okCalls, n, 10)
}

func runSidecarScriptMult(t *testing.T, streamUp bool, okCalls map[int32]bool, n int, mult float64) []time.Duration {
	t.Helper()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if okCalls[calls.Add(1)] {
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
	clock := &stopAfterClock{t: time.Unix(1_000_000, 0), n: n, cancel: cancel}
	c, err := New(WithRestAddress(srv.URL), WithNoAuth(), WithLogLevel(LogOff), WithClock(clock), WithRandom(fixedRandom(0)))
	if err != nil {
		t.Fatal(err)
	}
	w := c.NewStreamJobWorker("t", func(context.Context, *Job) (map[string]any, error) { return nil, nil },
		WithStreamPollInterval(10*time.Millisecond),
		WithStreamPollBackoff(StreamPollBackoff{Multiplier: mult, Max: time.Second}))
	w.streamUp.Store(streamUp) // set directly: setStreamUp would wake the sleep
	var wg sync.WaitGroup
	w.runSidecarPoll(ctx, make(chan struct{}, 1), &wg)
	wg.Wait()
	clock.mu.Lock()
	defer clock.mu.Unlock()
	return append([]time.Duration(nil), clock.sleeps...)
}

func assertWaits(t *testing.T, got, want []time.Duration) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("waits %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("waits %v, want %v", got, want)
		}
	}
}

// While the stream is down, failed sidecar polls back off with the kernel
// retry delay floored at pollInterval, and a successful poll resets both the
// delay and the failure counter.
func TestSidecarPollBacksOffFailuresStreamDown(t *testing.T) {
	ms := time.Millisecond
	got := runSidecarScript(t, false, map[int32]bool{4: true}, 5)
	assertWaits(t, got, []time.Duration{50 * ms, 100 * ms, 200 * ms, 10 * ms, 50 * ms})
}

// While the stream is up, a failed sidecar poll never waits less than the
// grown idle delay, and grows past it with consecutive failures.
func TestSidecarPollBacksOffFailuresStreamUp(t *testing.T) {
	ms := time.Millisecond
	got := runSidecarScript(t, true, map[int32]bool{1: true, 6: true}, 7)
	// empty→100 (idle growth); fails: max(50,100), max(100,100), 200, 400;
	// success grows the idle delay from 400 to the 1s cap; next fail floors at 1s.
	assertWaits(t, got, []time.Duration{100 * ms, 100 * ms, 100 * ms, 200 * ms, 400 * ms, 1000 * ms, 1000 * ms})
}

// A failed poll's error wait must not inflate the empty-poll cadence: after
// failure -> empty success -> failure, the idle cadence grows from its own
// value, and the next failure restarts the error backoff at the kernel base.
func TestSidecarPollErrorBackoffDoesNotLeakIntoIdleCadence(t *testing.T) {
	ms := time.Millisecond
	got := runSidecarScriptMult(t, true, map[int32]bool{1: true, 5: true}, 6, 2)
	// empty->20; fails 50,100,200 (floor 20); empty->40 (not 400); fail max(50,40).
	assertWaits(t, got, []time.Duration{20 * ms, 50 * ms, 100 * ms, 200 * ms, 40 * ms, 50 * ms})
}

// A flapping stream must not shorten the error backoff of a failing sidecar:
// a stream-state wake keeps the error-retry deadline.
func TestSidecarPollFlappingStreamKeepsErrorBackoff(t *testing.T) {
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		polls.Add(1)
		rw.Header().Set("Content-Type", "application/problem+json")
		rw.WriteHeader(http.StatusBadRequest)
		_, _ = rw.Write([]byte(`{"title":"bad","status":400}`))
	}))
	defer srv.Close()
	c, err := New(WithRestAddress(srv.URL), WithNoAuth(), WithLogLevel(LogOff), WithRandom(fixedRandom(0)))
	if err != nil {
		t.Fatal(err)
	}
	w := c.NewStreamJobWorker("t", func(context.Context, *Job) (map[string]any, error) { return nil, nil },
		WithStreamPollInterval(10*time.Millisecond), WithStreamPollBackoff(StreamPollBackoff{}))
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	done := make(chan struct{})
	go func() { defer close(done); w.runSidecarPoll(ctx, make(chan struct{}, 1), &wg) }()
	stop := time.After(time.Second)
	up := false
flap:
	for {
		select {
		case <-stop:
			break flap
		case <-time.After(5 * time.Millisecond):
			up = !up
			w.setStreamUp(up)
		}
	}
	cancel()
	<-done
	wg.Wait()
	// Error backoff 50+100+200+400ms fits ~5 polls in 1s; a wake-shortened
	// backoff polls every ~10ms (~100 polls).
	if n := polls.Load(); n > 8 {
		t.Fatalf("flapping stream drove %d failing polls in 1s, want <= 8", n)
	}
}
