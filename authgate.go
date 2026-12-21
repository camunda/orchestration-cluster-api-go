package camunda

import (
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
	epoch time.Time
	clock Clock
}

func newAuthGate(clock Clock) *authGate {
	return &authGate{
		state: contract.NewAuthBackoff(contract.DefaultAuthBaseMs, contract.DefaultAuthCapMs, 0),
		epoch: clock.Now(),
		clock: clock,
	}
}

// nowMs is the kernel time: milliseconds since the gate was created.
func (g *authGate) nowMs() int {
	return int(g.clock.Now().Sub(g.epoch).Milliseconds())
}

func (g *authGate) step(ev contract.AuthEvent) contract.AuthOutput {
	if g == nil {
		return contract.AuthOutput{ProbeAllowed: true}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	out, next := g.state.Step(ev, g.nowMs())
	g.state = next
	return out
}

// rejected records a 401/403 and returns the kernel's wait before the next probe.
func (g *authGate) rejected() time.Duration {
	return time.Duration(g.step(contract.AuthRejected).WaitMs) * time.Millisecond
}

// ok records a successful request; it clears the rejection for every worker.
func (g *authGate) ok() { g.step(contract.AuthRequestOk) }

// probe asks whether an activation may go now; if not, it returns the
// remaining wait of the current window.
func (g *authGate) probe() (bool, time.Duration) {
	out := g.step(contract.AuthProbe)
	return out.ProbeAllowed, time.Duration(out.WaitMs) * time.Millisecond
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
