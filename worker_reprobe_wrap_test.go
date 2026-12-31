package camunda

import (
	"context"
	"testing"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/falcon"
)

// waitClock stands at now and records the wait it is asked for.
type waitClock struct {
	Clock
	now  time.Time
	wait time.Duration
}

func (c *waitClock) Now() time.Time { return c.now }
func (c *waitClock) Sleep(_ context.Context, d time.Duration) error {
	c.wait = d
	return nil
}

// The re-probe wait counts the time already spent when the kernel's millisecond
// reading wraps in between.
func TestWaitForSlotReprobeWaitAcrossTheWrap(t *testing.T) {
	clock := &waitClock{Clock: LiveClock{}, now: time.Now()}
	// Move the clock to the last reading before the wrap.
	clock.now = clock.now.Add(time.Duration(contract.GateMsLast-falcon.LinkNowMs(clock)) * time.Millisecond)
	const reprobeMs = 60_000
	since := falcon.LinkNowMs(clock) - 999
	clock.now = clock.now.Add(4_001 * time.Millisecond)
	if now := falcon.LinkNowMs(clock); now >= since {
		t.Fatalf("the reading went from %d to %d, want it to wrap", since, now)
	}
	r := &workerRun{w: &JobWorker{client: &CamundaClient{clock: clock}}, gate: newSlotGate(1, false),
		link: contract.FalconLink{Phase: contract.LinkRestOnly, Supported: true, ReprobeMs: reprobeMs, SinceMs: since}}
	r.gate.acquire(1)
	if err := runBounded(t, r.waitForSlot); err != nil {
		t.Fatal(err)
	}
	if want := (reprobeMs - 5_000) * time.Millisecond; clock.wait != want {
		t.Fatalf("waited %v, want the remaining %v of %d ms", clock.wait, want, reprobeMs)
	}
}
