package backpressure

import (
	"context"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

// Sleep advances the fake clock instead of waiting, so a gated acquire settles
// immediately and the test still observes the backoff that was asked for.
func (c *fakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.advance(d)
	return nil
}

// newFakeClock returns a clock at a fixed instant, for tests that need a Clock but
// do not care what time it is.
func newFakeClock() *fakeClock { return &fakeClock{t: time.Unix(1_000_000, 0)} }

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func TestIsBackpressureResponse(t *testing.T) {
	cases := []struct {
		status int
		body   string
		want   bool
	}{
		{429, "", true},
		{503, "", true},
		{503, "gateway down", false},
		{503, "RESOURCE_EXHAUSTED", true},
		{500, "RESOURCE_EXHAUSTED", true},
		{500, "boom", false},
		{200, "", false},
		{404, "RESOURCE_EXHAUSTED", true},
	}
	for _, c := range cases {
		if got := IsBackpressureResponse(c.status, c.body); got != c.want {
			t.Errorf("IsBackpressureResponse(%d, %q) = %v, want %v", c.status, c.body, got, c.want)
		}
	}
}

func TestStartsUnlimited(t *testing.T) {
	m := New(Balanced, newFakeClock())
	if st := m.State(); st.PermitsMax != nil {
		t.Errorf("expected unlimited on start, got permitsMax=%v", *st.PermitsMax)
	}
	// Acquire should be an immediate no-op while unlimited.
	if _, err := m.Acquire(context.Background()); err != nil {
		t.Fatalf("Acquire while unlimited: %v", err)
	}
}

func TestBackpressureBootsAndShrinks(t *testing.T) {
	m := New(Balanced, newFakeClock())
	m.RecordBackpressure() // first signal boots to initialMax and enters soft
	st := m.State()
	if st.PermitsMax == nil {
		t.Fatal("expected a permit cap after first backpressure signal")
	}
	if st.Severity != Soft {
		t.Errorf("expected soft severity, got %v", st.Severity)
	}
	// initialMax(16) * 0.70 = 11.2 -> ceil 12
	if *st.PermitsMax != 12 {
		t.Errorf("expected permitsMax 12 after soft shrink, got %d", *st.PermitsMax)
	}
}

func TestEscalatesToSevere(t *testing.T) {
	m := New(Balanced, newFakeClock())
	for i := 0; i < 3; i++ {
		m.RecordBackpressure()
	}
	if st := m.State(); st.Severity != Severe {
		t.Errorf("expected severe after %d signals, got %v", 3, st.Severity)
	}
}

func TestAcquireGatesAndReleaseWakes(t *testing.T) {
	m := New(Balanced, newFakeClock())
	// Force a tiny cap by driving many severe signals down to the floor.
	for i := 0; i < 10; i++ {
		m.RecordBackpressure()
	}
	st := m.State()
	if st.PermitsMax == nil || *st.PermitsMax != 1 {
		t.Fatalf("expected permits at floor(%d), got %v", 1, st.PermitsMax)
	}
	// Clear the backoff-at-floor so Acquire doesn't sleep in this test.
	m.mu.Lock()
	m.backoff = 0
	m.mu.Unlock()

	// Acquire the single permit.
	first, err := m.Acquire(context.Background())
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}

	// Second acquire must block until Release.
	acquired := make(chan struct{})
	go func() {
		_, _ = m.Acquire(context.Background())
		close(acquired)
	}()
	select {
	case <-acquired:
		t.Fatal("second acquire should have blocked while at capacity")
	case <-time.After(50 * time.Millisecond):
	}
	m.Release(first)
	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("second acquire did not wake after Release")
	}
}

func TestAcquireRespectsContext(t *testing.T) {
	m := New(Balanced, newFakeClock())
	for i := 0; i < 10; i++ {
		m.RecordBackpressure()
	}
	m.mu.Lock()
	m.backoff = 0
	m.mu.Unlock()
	if _, err := m.Acquire(context.Background()); err != nil {
		t.Fatalf("acquire permit: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := m.Acquire(ctx); err == nil {
		t.Fatal("expected context deadline error while at capacity")
	}
}

func TestLegacyObserveOnlyNeverGates(t *testing.T) {
	m := New(Legacy, newFakeClock())
	for i := 0; i < 10; i++ {
		m.RecordBackpressure()
	}
	// Severity is still tracked...
	if m.Severity() != Severe {
		t.Errorf("legacy profile should still record severity, got %v", m.Severity())
	}
	// ...but Acquire never blocks, even without releasing.
	for i := 0; i < 100; i++ {
		if _, err := m.Acquire(context.Background()); err != nil {
			t.Fatalf("legacy acquire should never gate: %v", err)
		}
	}
}

func TestRecoversToUnlimited(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1_000_000, 0)}
	m := New(Balanced, clk)
	m.RecordBackpressure() // boot + soft

	// Quiet period elapses; repeated healthy hints decay severity and recover.
	for i := 0; i < 200; i++ {
		clk.advance(2 * time.Second)
		m.RecordHealthyHint()
		if m.State().PermitsMax == nil {
			break
		}
	}
	if st := m.State(); st.PermitsMax != nil {
		t.Errorf("expected to return to unlimited after sustained health, got permitsMax=%d", *st.PermitsMax)
	}
	if m.Severity() != Healthy {
		t.Errorf("expected healthy severity after recovery, got %v", m.Severity())
	}
}

// TestRecoversAfterClockStepsBackward: a clock that steps behind the manager's
// construction time must not pin elapsed time at zero and stall recovery until
// the clock catches up again.
func TestRecoversAfterClockStepsBackward(t *testing.T) {
	clk := &fakeClock{t: time.Unix(1_000_000, 0)}
	m := New(Balanced, clk)
	clk.advance(5 * time.Second)
	m.RecordBackpressure()
	clk.advance(-time.Hour) // wall clock stepped back far past the origin
	for i := 0; i < 200; i++ {
		clk.advance(2 * time.Second)
		m.RecordHealthyHint()
		if m.State().PermitsMax == nil {
			break
		}
	}
	if st := m.State(); st.PermitsMax != nil {
		t.Errorf("recovery stalled after backward clock step, permitsMax=%d", *st.PermitsMax)
	}
}

// TestPermitFromUnlimitedEpochDrainsCarriedOnly pins the kernel's token rule as
// wired through the manager: a call admitted while unlimited keeps counting
// after the cap appears, and its release never frees a capped permit.
func TestPermitFromUnlimitedEpochDrainsCarriedOnly(t *testing.T) {
	m := New(Balanced, newFakeClock())
	old, err := m.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	m.RecordBackpressure() // cap at 12, new generation
	if got := m.State().PermitsCurrent; got != 1 {
		t.Fatalf("PermitsCurrent = %d, want the unlimited-epoch call still counted", got)
	}
	capped, err := m.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	m.Release(old)
	m.mu.Lock()
	inFlight, carried := m.gate.InFlight, m.gate.Carried
	m.mu.Unlock()
	if inFlight != 1 || carried != 0 {
		t.Fatalf("after old release inFlight=%d carried=%d, want 1/0", inFlight, carried)
	}
	m.Release(capped)
	if got := m.State().PermitsCurrent; got != 0 {
		t.Fatalf("PermitsCurrent = %d, want 0", got)
	}
}

// TestNeverGatesBeyondSlotBound pins that Legacy (observe-only) and unlimited
// Balanced admit calls past the kernel's carried-call bound instead of queueing.
func TestNeverGatesBeyondSlotBound(t *testing.T) {
	for _, p := range []Profile{Legacy, Balanced} {
		m := New(p, newFakeClock())
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		for i := 0; i < 10_050; i++ {
			if _, err := m.Acquire(ctx); err != nil {
				t.Fatalf("profile %v: acquire %d: %v", p, i, err)
			}
		}
		cancel()
	}
}
