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

func TestActivationErrorDelayDoublesCapsAndJitters(t *testing.T) {
	// activate.error-backoff: D = min(60s, 2s*2^(n-1)), window [D-D/2, D].
	s := time.Second
	ceilings := []time.Duration{2 * s, 4 * s, 8 * s, 16 * s, 32 * s, 60 * s, 60 * s}
	for i, ceiling := range ceilings {
		attempt := i + 1
		if got := activationErrorDelay(fixedRandom(0), attempt, 0); got != ceiling/2 {
			t.Errorf("attempt %d, rand 0: got %v, want %v", attempt, got, ceiling/2)
		}
		if got := activationErrorDelay(fixedRandom(0.5), attempt, 0); got != ceiling*3/4 {
			t.Errorf("attempt %d, rand 0.5: got %v, want %v", attempt, got, ceiling*3/4)
		}
		if got := activationErrorDelay(fixedRandom(0.999999), attempt, 0); got > ceiling || got < ceiling/2 {
			t.Errorf("attempt %d: got %v, want within [%v, %v]", attempt, got, ceiling/2, ceiling)
		}
	}
	// poll:floor-above-backoff: the poll interval floors the window.
	if got := activationErrorDelay(fixedRandom(0), 1, 5*time.Second); got != 5*time.Second {
		t.Errorf("floor: got %v, want 5s", got)
	}
	if got := activationErrorDelay(fixedRandom(0.999999), 1, 5*time.Second); got != 5*time.Second {
		t.Errorf("floor: got %v, want 5s", got)
	}
}

func TestTransientActivationError(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{errors.New("dial: connection refused"), true},
		{&APIError{Status: 500}, true},
		{&APIError{Status: 503}, true},
		{&APIError{Status: 429}, false},
		{&APIError{Status: 400}, false},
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
		title := "x"
		if status == statusResourceExhausted {
			status, title = http.StatusServiceUnavailable, "RESOURCE_EXHAUSTED"
		}
		if status == http.StatusOK {
			rw.Header().Set("Content-Type", "application/json")
			_, _ = rw.Write([]byte(`{"jobs":[]}`))
			return
		}
		rw.Header().Set("Content-Type", "application/problem+json")
		rw.WriteHeader(status)
		_, _ = rw.Write([]byte(`{"title":"` + title + `","status":` + strconv.Itoa(status) + `}`))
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
	got := runPollScript(t, 500*ms, []int{503, 503, 503, 200, 503, 500, 502, 200})
	assertWaits(t, got, []time.Duration{1 * s, 2 * s, 4 * s, 500 * ms, 1 * s, 2 * s, 4 * s, 500 * ms})
}

// statusResourceExhausted scripts a 503 whose problem title is RESOURCE_EXHAUSTED.
const statusResourceExhausted = -503

func TestBackpressureActivationError(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{errors.New("dial: connection refused"), false},
		{&APIError{Status: 429}, true},
		{&APIError{Status: 503, Body: `{"title":"RESOURCE_EXHAUSTED"}`}, true},
		{&APIError{Status: 503, Body: `{"title":"Service Unavailable"}`}, false},
		{&APIError{Status: 500, Body: `{"title":"RESOURCE_EXHAUSTED"}`}, false},
		{&APIError{Status: 401}, false},
		{&APIError{Status: 503, Body: `{"title":"Service Unavailable","detail":"RESOURCE_EXHAUSTED"}`}, false},
		{&APIError{Status: 503, Body: `{"title":"RESOURCE_\u0045XHAUSTED"}`}, true},
		{&APIError{Status: 503, Body: `RESOURCE_EXHAUSTED`}, false},
	} {
		if got := backpressureActivationError(tc.err); got != tc.want {
			t.Errorf("%v: got %v, want %v", tc.err, got, tc.want)
		}
	}
}

// activate.backpressure-pacing: 429 and a RESOURCE_EXHAUSTED 503 run their
// own backoff (500ms doubling to the error cap, equal jitter, floored at
// max(pollInterval, 100ms)) and neither advance nor reset the error streak.
// The fixed random draws the lower bound of each window.
func TestJobWorkerBackpressureHoldsStreak(t *testing.T) {
	s := time.Second
	ms := time.Millisecond
	got := runPollScript(t, 10*ms, []int{503, 429, 503, statusResourceExhausted, 503})
	assertWaits(t, got, []time.Duration{1 * s, 250 * ms, 2 * s, 500 * ms, 4 * s})
	// A poll interval above the window floors it.
	got = runPollScript(t, 300*ms, []int{429, 429})
	assertWaits(t, got, []time.Duration{300 * ms, 500 * ms})
}

// poll:backpressure-exponential-to-cap: the backpressure ceiling doubles up
// to the error cap, and any successful activation (even empty) resets it.
func TestJobWorkerBackpressureBackoffGrowsAndResets(t *testing.T) {
	s := time.Second
	ms := time.Millisecond
	bp := []int{429, 429, 429, 429, 429, 429, 429, 429, 200, 429, 429, 429, 429, 429}
	// The HTTP gate's own admission waits (it narrows on the same answers)
	// and the 10ms empty-poll wait are below the first backpressure window.
	var got []time.Duration
	for _, d := range runPollScript(t, 10*ms, bp) {
		if d >= 250*ms {
			got = append(got, d)
		}
	}
	if len(got) < 9 {
		t.Fatalf("waits %v", got)
	}
	assertWaits(t, got[:9], []time.Duration{250 * ms, 500 * ms, 1 * s, 2 * s, 4 * s, 8 * s, 16 * s, 30 * s, 250 * ms})
}

// The backpressure wait is drawn over [ceiling/2, ceiling], floored.
func TestBackpressureDelayWindow(t *testing.T) {
	ms := time.Millisecond
	for _, tc := range []struct {
		r                   float64
		ceiling, poll, want time.Duration
	}{
		{0, 500 * ms, 0, 250 * ms},
		{1, 500 * ms, 0, 500 * ms},
		{0.5, 1000 * ms, 0, 750 * ms},
		{0, 100 * ms, 0, 100 * ms},
		{0.5, 500 * ms, 400 * ms, 450 * ms},
		{0.5, 500 * ms, 800 * ms, 800 * ms},
	} {
		if got := backpressureDelay(fixedRandom(tc.r), tc.ceiling, tc.poll); got != tc.want {
			t.Errorf("backpressureDelay(%v, %v, %v) = %v, want %v", tc.r, tc.ceiling, tc.poll, got, tc.want)
		}
	}
	if got := nextBackpressureCeiling(0); got != 500*ms {
		t.Errorf("first ceiling %v", got)
	}
	if got := nextBackpressureCeiling(40 * time.Second); got != activationRetryMax {
		t.Errorf("capped ceiling %v", got)
	}
}

// poll:floor-above-backoff: a poll interval above the backoff floors it.
func TestJobWorkerActivationBackoffFloor(t *testing.T) {
	got := runPollScript(t, 5*time.Second, []int{503, 503})
	assertWaits(t, got, []time.Duration{5 * time.Second, 5 * time.Second})
}

// poll:auth-rejection-holds-transient-streak: a non-transient rejection
// neither extends nor resets the transient streak.
func TestJobWorkerAuthRejectionHoldsStreak(t *testing.T) {
	s := time.Second
	got := runPollScript(t, 10*time.Millisecond, []int{503, 401, 503, 403, 503})
	assertWaits(t, got, []time.Duration{1 * s, 1 * s, 2 * s, 2 * s, 4 * s})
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
