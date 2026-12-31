package camunda

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

// authGate is the client-scoped adapter for the kernel auth machine
// (contract.AuthBackoff, decision activate.auth-backoff). Every worker of a
// client shares it: a 401/403 on activation opens a rejection window
// (base 2000 ms, doubling to 60000 ms, no jitter), and any successful request
// through the client clears it for all workers. The adapter only holds the
// lock and the clock; every decision is the kernel's.
type authGate struct {
	mu    sync.Mutex
	state contract.AuthBackoff
	// open is true while a rejection window is in force; cleared is closed
	// (and replaced) when a successful request clears it, waking every worker
	// sleeping on the window.
	open    bool
	cleared chan struct{}
	epoch   time.Time
	clock   Clock
}

func newAuthGate(clock Clock) *authGate {
	return &authGate{
		state:   contract.NewAuthBackoff(contractDefault("auth.backoffBaseMs"), contractDefault("auth.backoffCapMs"), 0),
		epoch:   clock.Now(),
		clock:   clock,
		cleared: make(chan struct{}),
	}
}

// nowMs is the kernel time: milliseconds since the gate was created.
func (g *authGate) nowMs() int {
	return int(g.clock.Now().Sub(g.epoch).Milliseconds())
}

// step advances the kernel machine and returns its output plus the channel
// that closes when the current rejection window is cleared.
func (g *authGate) step(ev contract.AuthEvent) (contract.AuthOutput, <-chan struct{}) {
	if g == nil {
		return contract.AuthOutput{ProbeAllowed: true}, nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	out, next := g.state.Step(ev, g.nowMs())
	g.state = next
	switch ev {
	case contract.AuthRejected:
		g.open = true
	case contract.AuthRequestOk:
		if g.open {
			g.open = false
			close(g.cleared)
			g.cleared = make(chan struct{})
		}
	}
	return out, g.cleared
}

// rejected records a 401/403 and returns the kernel's wait before the next
// probe, plus a channel closed when a successful request clears the window.
func (g *authGate) rejected() (time.Duration, <-chan struct{}) {
	out, ch := g.step(contract.AuthRejected)
	return time.Duration(out.WaitMs) * time.Millisecond, ch
}

// ok records a successful request; it clears the rejection for every worker
// and wakes those sleeping on it.
func (g *authGate) ok() { g.step(contract.AuthRequestOk) }

// probe asks whether an activation may go now; if not, it returns the
// remaining wait of the current window and a channel closed when it clears.
func (g *authGate) probe() (bool, time.Duration, <-chan struct{}) {
	out, ch := g.step(contract.AuthProbe)
	return out.ProbeAllowed, time.Duration(out.WaitMs) * time.Millisecond, ch
}

// sleepAuth waits authWait on clock, cutting it short when cleared closes,
// but never waits less than minWait (an independent poll-machine wait).
func sleepAuth(ctx context.Context, clock Clock, cleared <-chan struct{}, authWait, minWait time.Duration) error {
	start := clock.Now()
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := make(chan struct{})
	defer close(stop)
	if cleared != nil {
		go func() {
			select {
			case <-cleared:
				cancel()
			case <-stop:
			}
		}()
	}
	err := sleepCtx(sctx, clock, max(authWait, minWait))
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err == nil {
		return nil
	}
	if sctx.Err() == nil {
		// Not cut short by recovery: a genuine clock error.
		return err
	}
	if minWait <= 0 {
		return nil
	}
	if rest := minWait - clock.Now().Sub(start); rest > 0 {
		return sleepCtx(ctx, clock, rest)
	}
	return nil
}

// authObserver reports every successful response to the client's auth gate.
type authObserver struct {
	base http.RoundTripper
	gate *authGate
}

func (o authObserver) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := o.base.RoundTrip(req)
	if err == nil && resp != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		o.gate.ok()
	}
	return resp, err
}

// CloseIdleConnections forwards to the base transport so
// http.Client.CloseIdleConnections reaches the wrapped pool.
func (o authObserver) CloseIdleConnections() {
	if c, ok := o.base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}
