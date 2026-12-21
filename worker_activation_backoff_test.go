package camunda

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTransientActivationError(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{errors.New("dial: connection refused"), true},
		{&APIError{Status: 500}, true},
		{&APIError{Status: 503}, true},
		{&APIError{Status: 429}, false}, // backpressure, not transient (kernel)
		{&APIError{Status: 400}, true},
		{&APIError{Status: 401}, false},
		{&APIError{Status: 403}, false},
	} {
		if got := transientActivationError(tc.err); got != tc.want {
			t.Errorf("%v: got %v, want %v", tc.err, got, tc.want)
		}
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

// runPollScript runs the REST poll loop against a server that answers the
// n-th activation with statuses[n-1] (200 is an empty success) and returns the
// first len(statuses) waits. The client uses the default retry configuration:
// activations must bypass transport retries so every failure reaches the loop.
func runPollScript(t *testing.T, poll time.Duration, statuses []int) []time.Duration {
	t.Helper()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/jobs/activation") {
			rw.WriteHeader(http.StatusNotFound)
			return
		}
		n := int(calls.Add(1))
		status := http.StatusServiceUnavailable
		if n <= len(statuses) {
			status = statuses[n-1]
		}
		if status == http.StatusOK {
			rw.Header().Set("Content-Type", "application/json")
			_, _ = rw.Write([]byte(`{"jobs":[]}`))
			return
		}
		rw.Header().Set("Content-Type", "application/problem+json")
		rw.WriteHeader(status)
		_, _ = rw.Write([]byte(`{"title":"x","status":` + strconv.Itoa(status) + `}`))
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := &stopAfterClock{t: time.Unix(1_000_000, 0), n: len(statuses), cancel: cancel}
	c, err := New(WithRestAddress(srv.URL), WithNoAuth(), WithLogLevel(LogOff), WithClock(clock), WithRandom(fixedRandom(0)))
	if err != nil {
		t.Fatal(err)
	}
	w := c.NewJobWorker("t", func(context.Context, *Job) (map[string]any, error) { return nil, nil },
		WithPollInterval(poll))
	_ = w.Run(ctx)
	clock.mu.Lock()
	defer clock.mu.Unlock()
	return append([]time.Duration(nil), clock.sleeps...)
}

// activate.error-backoff and activate.backoff-reset: consecutive transient
// failures double the wait from the 2s base (rand 0 draws the window's low
// end D/2), and any successful activation, empty or not, resets the streak.
func TestJobWorkerBacksOffFailedActivations(t *testing.T) {
	s := time.Second
	ms := time.Millisecond
	// poll:transient-errors-then-success / poll:errors-success-empty-polls.
	// A 429 is backpressure: the poll machine holds at the floor and keeps
	// the streak, so the next transient error continues it.
	got := runPollScript(t, 500*ms, []int{503, 503, 503, 200, 503, 500, 429, 503, 200})
	assertWaits(t, got, []time.Duration{1 * s, 2 * s, 4 * s, 500 * ms, 1 * s, 2 * s, 500 * ms, 4 * s, 500 * ms})
}

// poll:floor-above-backoff: a poll interval above the backoff floors it.
func TestJobWorkerActivationBackoffFloor(t *testing.T) {
	got := runPollScript(t, 5*time.Second, []int{503, 503})
	assertWaits(t, got, []time.Duration{5 * time.Second, 5 * time.Second})
}

// poll:auth-rejection-holds-transient-streak: a 401/403 neither extends nor
// resets the transient streak, and its wait is the kernel auth window
// (activate.auth-backoff: 2s, doubling, no jitter), not the error backoff.
func TestJobWorkerAuthRejectionHoldsStreak(t *testing.T) {
	s := time.Second
	got := runPollScript(t, 10*time.Millisecond, []int{503, 401, 503, 403, 503})
	assertWaits(t, got, []time.Duration{1 * s, 2 * s, 2 * s, 4 * s, 4 * s})
}

// activate.auth-backoff: consecutive rejections double the window without
// jitter, and a successful request clears it.
func TestJobWorkerAuthBackoffDoublesAndClears(t *testing.T) {
	s := time.Second
	ms := time.Millisecond
	got := runPollScript(t, 10*ms, []int{401, 401, 403, 200, 401})
	assertWaits(t, got, []time.Duration{2 * s, 4 * s, 8 * s, 10 * ms, 2 * s})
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

// Backpressure is keyed on the exact decoded problem title, not a substring.
func TestClassifyActivationErrorBackpressureTitle(t *testing.T) {
	for _, tc := range []struct {
		body string
		want bool
	}{
		{`{"title":"RESOURCE_EXHAUSTED","status":503}`, false},
		{`{"title":"other","detail":"RESOURCE_EXHAUSTED","status":503}`, true},
		{`{"title":"RESOURCE\u005fEXHAUSTED","status":503}`, false},
		{`not json RESOURCE_EXHAUSTED`, true},
	} {
		got := transientActivationError(&APIError{Status: 503, Body: tc.body})
		if got != tc.want {
			t.Errorf("%s: transient=%v, want %v", tc.body, got, tc.want)
		}
	}
}

// A zero or sub-millisecond poll interval still paces empty polls.
func TestJobWorkerPollIntervalNormalized(t *testing.T) {
	if got := runPollScript(t, 0, []int{200}); len(got) != 1 || got[0] != time.Second {
		t.Fatalf("interval 0: waits %v, want [1s]", got)
	}
	if got := runPollScript(t, time.Microsecond, []int{200}); len(got) != 1 || got[0] != time.Millisecond {
		t.Fatalf("interval 1µs: waits %v, want [1ms]", got)
	}
}

// Clearing the auth window wakes a worker sleeping on it.
func TestAuthGateClearWakesSleepers(t *testing.T) {
	g := newAuthGate(LiveClock{})
	wait, cleared := g.rejected()
	if wait <= 0 {
		t.Fatalf("wait %v", wait)
	}
	done := make(chan error, 1)
	start := time.Now()
	go func() {
		done <- sleepAuth(context.Background(), LiveClock{}, cleared, time.Minute, 10*time.Millisecond)
	}()
	time.Sleep(20 * time.Millisecond)
	g.ok()
	select {
	case err := <-done:
		if err != nil || time.Since(start) > 5*time.Second {
			t.Fatalf("err %v after %v", err, time.Since(start))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("sleeper not woken by auth recovery")
	}
}

// The sidecar honors and opens the client's shared auth window.
func TestSidecarPollSharesAuthWindow(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", "application/problem+json")
		rw.WriteHeader(http.StatusUnauthorized)
		_, _ = rw.Write([]byte(`{"title":"unauthorized","status":401}`))
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := &stopAfterClock{t: time.Unix(1_000_000, 0), n: 2, cancel: cancel}
	c, err := New(WithRestAddress(srv.URL), WithNoAuth(), WithLogLevel(LogOff), WithClock(clock), WithRandom(fixedRandom(0)))
	if err != nil {
		t.Fatal(err)
	}
	w := c.NewStreamJobWorker("t", func(context.Context, *Job) (map[string]any, error) { return nil, nil },
		WithStreamPollInterval(10*time.Millisecond))
	var wg sync.WaitGroup
	w.runSidecarPoll(ctx, make(chan struct{}, 1), &wg)
	wg.Wait()
	assertWaits(t, clock.sleeps, []time.Duration{2 * time.Second, 4 * time.Second})
	c.auth.mu.Lock()
	open := c.auth.open
	c.auth.mu.Unlock()
	if !open {
		t.Fatal("sidecar 401 did not open the client's auth window")
	}
}
