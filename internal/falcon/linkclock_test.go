package falcon

import (
	"context"
	"testing"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

// epochClock reads a fixed number of milliseconds after linkEpoch.
type epochClock int64

func (c epochClock) Now() time.Time                                 { return linkEpoch.Add(time.Duration(c) * time.Millisecond) }
func (epochClock) Sleep(ctx context.Context, _ time.Duration) error { return ctx.Err() }

// The kernel takes readings in 0..GateMsLast only, however long the process has
// run and wherever the clock stands relative to linkEpoch.
func TestLinkNowMsStaysInTheKernelsRange(t *testing.T) {
	const last = int64(contract.GateMsLast)
	for _, tc := range []struct{ at, want int64 }{
		{0, 0},
		{last - 1, last - 1},
		{last, last},
		{last + 1, 0},
		{last + 2, 1},
		{1<<31 - 1, 1<<31 - 1 - 2*(last+1)},
		{1 << 31, 1<<31 - 2*(last+1)},
		{1<<31 + 5_000, 1<<31 + 5_000 - 2*(last+1)},
		{1 << 33, 1<<33 - 8*(last+1)},
		{-1, last},
		{-(last + 1), 0},
		{-(1 << 31), 3*(last+1) - 1<<31},
	} {
		got := int64(LinkNowMs(epochClock(tc.at)))
		if got < 0 || got > last || got != tc.want {
			t.Errorf("LinkNowMs at %d ms = %d, want %d (within 0..%d)", tc.at, got, tc.want, last)
		}
	}
}

// A link lost just before the reading wraps, or before 2^31 ms, still waits its backoff out, and no
// longer.
func TestLostLinkWaitsAcrossTheWrap(t *testing.T) {
	const period = int64(contract.GateMsLast) + 1
	// 2^31 is where a 32-bit int overflows; the others are where readings wrap.
	for _, edge := range []int64{period, 2 * period, 1 << 31, 3 * period} {
		lostAt := edge - 10
		link := contract.NewDefaultFalconLink()
		_, link = link.Step(contract.LinkProbeOk, LinkNowMs(epochClock(lostAt)))
		_, link = link.Step(contract.LinkLinkLost, LinkNowMs(epochClock(lostAt)))
		wait := int64(link.WaitMinMs)
		if link.Phase != contract.LinkLost || wait <= 10 {
			t.Fatalf("link = %+v, want it lost with a wait that crosses the wrap", link)
		}
		for _, early := range []int64{0, 9, 10, wait - 1} {
			out, next := link.Step(contract.LinkTick, LinkNowMs(epochClock(lostAt+early)))
			if !out.Ignored || next.Phase != contract.LinkLost {
				t.Errorf("edge %d: a tick after %d of %d ms gave %+v, want it ignored", edge, early, wait, out)
			}
		}
		out, next := link.Step(contract.LinkTick, LinkNowMs(epochClock(lostAt+wait)))
		if out.Action != contract.LinkActionDial || next.Phase != contract.LinkReconnecting {
			t.Errorf("edge %d: a tick after the %d ms wait gave %+v, want a reconnect", edge, wait, out)
		}
	}
}
