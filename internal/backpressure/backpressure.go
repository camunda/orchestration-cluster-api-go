// Package backpressure implements an adaptive global backpressure controller.
//
// It escalates on broker backpressure signals (HTTP 429 / 503 / a body carrying
// RESOURCE_EXHAUSTED) and throttles initiating operations via an adaptive
// concurrency limiter, while letting drain operations (job completion/failure)
// bypass the gate. The algorithm is an AIMD-style limiter with multiplicative
// shrink on backpressure and additive-then-multiplicative recovery while healthy.
//
// It is a faithful port of the JS/Python/Rust SDK BackpressureManager, with two
// profiles:
//
//   - Balanced (default): adaptive gating.
//   - Legacy: observe-only — record severity but never gate.
//
// The manager starts unlimited and only boots to an initial permit cap on the
// first backpressure signal; after sustained health it returns to unlimited.
package backpressure

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

// ErrQueueFull is returned by Acquire when the waiter queue is at capacity. It is
// re-exported as the public camunda.ErrBackpressureQueueFull, so its message keeps
// the "camunda:" prefix to stay consistent with the other public SDK sentinels
// and with the pre-fix user-facing text.
var ErrQueueFull = errors.New("camunda: backpressure waiter queue full")

// Severity is the backpressure severity level reported by the manager.
type Severity int

// Severity levels.
const (
	Healthy Severity = iota
	Soft
	Severe
)

func (s Severity) String() string {
	switch s {
	case Soft:
		return "soft"
	case Severe:
		return "severe"
	default:
		return "healthy"
	}
}

// Adapter constants. The gate's tuning (bootstrap 16, floor 1, soft 7/10,
// severe 1/2, growth 3/2, severe threshold 3, recovery 1s / +1, decay 2s,
// unlimited after 30s healthy) lives in the kernel (contract.NewHTTPGate).
const (
	maxWaiters = 1000

	backoffInitial  = 25 * time.Millisecond
	backoffMax      = 2 * time.Second
	backoffEscalate = 2
)

// State is a point-in-time snapshot of the manager's internal state.
type State struct {
	Severity       Severity
	Consecutive    int
	PermitsMax     *int // nil == unlimited
	PermitsCurrent int
	Waiters        int
	BackoffMillis  int64
}

// IsBackpressureResponse reports whether an HTTP status/body pair signals
// cluster backpressure. Mirrors the other SDKs: 429, a bare 503, and any
// response (500 or otherwise) carrying RESOURCE_EXHAUSTED.
func IsBackpressureResponse(status int, body string) bool {
	hasResourceExhausted := strings.Contains(body, "RESOURCE_EXHAUSTED") || problemTitleIs(body, "RESOURCE_EXHAUSTED")
	switch status {
	case 429:
		return true
	case 503:
		return hasResourceExhausted || body == ""
	case 500:
		return hasResourceExhausted
	default:
		return hasResourceExhausted
	}
}

// problemTitleIs reports whether body is a JSON problem document whose decoded
// title equals want, so JSON-escaped spellings (e.g. "RESOURCE_\u0045XHAUSTED")
// classify the same as the literal one.
func problemTitleIs(body, want string) bool {
	var problem struct {
		Title string `json:"title"`
	}
	if json.Unmarshal([]byte(body), &problem) != nil {
		return false
	}
	return problem.Title == want
}

// Manager is the adapter around the contract kernel's HTTP permit gate
// (contract.HTTPGate): it owns the lock, the waiter queue, the clock and the
// severe-floor backoff, and mutates the gate's state only through the kernel.
// It is safe for concurrent use and intended to be shared across all clones of
// a client.
type Manager struct {
	clock  Clock
	origin time.Time // guarded by mu; re-anchored if the clock steps backward
	lastMs int64     // guarded by mu; last elapsed value handed to the kernel

	mu      sync.Mutex
	notify  chan struct{}
	gate    contract.HTTPGate
	waiters int
	backoff time.Duration
}

// Permit is a token for one admitted call; pass it back to Release exactly once.
type Permit = contract.Token

// Profile selects the manager's behavior.
type Profile int

// Profiles.
const (
	Balanced Profile = iota
	Legacy
)

// Clock is the part of the SDK clock this package needs. Declared here rather than
// imported so backpressure stays a leaf package (see architecture_test.go); the
// injected clock satisfies it structurally.
type Clock interface {
	Now() time.Time
	Sleep(ctx context.Context, d time.Duration) error
}

// New builds a manager. clock must not be nil; the client resolves one before
// constructing any collaborator.
func New(profile Profile, clock Clock) *Manager {
	return &Manager{
		clock:  clock,
		origin: clock.Now(),
		notify: make(chan struct{}),
		gate:   contract.NewHTTPGate(profile == Legacy),
	}
}

// nowMs is the kernel's clock argument: milliseconds since the manager was
// built, wrapped the way the kernel's elapsed-time arithmetic expects. The
// elapsed value never decreases: if the clock steps backward (a Clock without
// a monotonic reading), the origin is re-anchored so time resumes from the
// last value instead of pinning at a past instant until the clock catches up,
// which would stall recovery. Callers must hold mu.
func (m *Manager) nowMs() int {
	now := m.clock.Now()
	ms := now.Sub(m.origin).Milliseconds()
	if ms < m.lastMs {
		m.origin = now.Add(-time.Duration(m.lastMs) * time.Millisecond)
		ms = m.lastMs
	}
	m.lastMs = ms
	return int(ms % (contract.GateMsLast + 1))
}

// Severity returns the current severity level.
func (m *Manager) Severity() Severity {
	m.mu.Lock()
	defer m.mu.Unlock()
	return Severity(m.gate.Severity)
}

// State returns a snapshot of the manager's internal state. PermitsCurrent
// counts every live call, including those admitted while unlimited.
func (m *Manager) State() State {
	m.mu.Lock()
	defer m.mu.Unlock()
	sev, pmax, inFlight, consecutive := m.gate.Snapshot()
	var pm *int
	if !m.gate.Unlimited {
		pm = &pmax
	}
	return State{
		Severity:       Severity(sev),
		Consecutive:    consecutive,
		PermitsMax:     pm,
		PermitsCurrent: inFlight,
		Waiters:        m.waiters,
		BackoffMillis:  m.backoff.Milliseconds(),
	}
}

// broadcast wakes all current waiters. Must be called with m.mu held.
func (m *Manager) broadcast() {
	close(m.notify)
	m.notify = make(chan struct{})
}

// Acquire blocks until the kernel admits the call, respecting ctx cancellation,
// and returns the permit to Release. It returns ErrQueueFull if the waiter
// queue is at capacity. In the Legacy profile the kernel always admits.
func (m *Manager) Acquire(ctx context.Context) (Permit, error) {
	for {
		m.mu.Lock()
		backoff := m.backoff
		if m.gate.Unlimited || m.gate.ObserveOnly {
			backoff = 0
		}
		m.mu.Unlock()

		if backoff > 0 {
			if err := m.clock.Sleep(ctx, backoff); err != nil {
				return Permit{}, err
			}
		}

		m.mu.Lock()
		ok, tok, next := m.gate.Acquire()
		if ok {
			m.gate = next
			m.mu.Unlock()
			return tok, nil
		}
		if m.gate.Unlimited || m.gate.ObserveOnly {
			// The kernel bounds its carried-call counter at Slot_Count'Last, but
			// observe-only (Legacy) and unlimited modes never gate: admit beyond
			// that bound with an uncounted permit (its Release is a no-op).
			m.mu.Unlock()
			return Permit{Generation: tok.Generation}, nil
		}
		if m.waiters >= maxWaiters {
			m.mu.Unlock()
			return Permit{}, ErrQueueFull
		}
		m.waiters++
		ch := m.notify
		m.mu.Unlock()

		select {
		case <-ctx.Done():
			m.mu.Lock()
			m.waiters--
			m.mu.Unlock()
			return Permit{}, ctx.Err()
		case <-ch:
			m.mu.Lock()
			m.waiters--
			m.mu.Unlock()
			// retry from the top
		}
	}
}

// Release returns the permit Acquire gave and wakes waiters. Call it once per
// permit: the kernel decrements the counter the token names.
func (m *Manager) Release(p Permit) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, m.gate = m.gate.Release(p)
	// Waking is only needed when someone waits; skipping it keeps the
	// unlimited/legacy hot path free of the notify-channel reallocation.
	if m.waiters > 0 {
		m.broadcast()
	}
}

// RecordBackpressure records a backpressure signal from the server.
func (m *Manager) RecordBackpressure() {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Sample under the lock so timestamps follow state-update order.
	now := m.nowMs()
	m.gate = m.gate.OnBackpressure(now)
	if !m.gate.ObserveOnly && !m.gate.Unlimited && m.gate.PermitsMax <= m.gate.Floor && m.gate.Severity == contract.Severe {
		if m.backoff == 0 {
			m.backoff = backoffInitial
		} else {
			m.backoff = min(m.backoff*backoffEscalate, backoffMax)
		}
	}
}

// RecordHealthyHint records a successful (non-backpressure) completion, which
// triggers passive recovery.
func (m *Manager) RecordHealthyHint() {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Sample under the lock so timestamps follow state-update order.
	now := m.nowMs()
	m.backoff = 0
	before := m.gate
	m.gate = m.gate.OnHealthy(now)
	if m.gate.Unlimited != before.Unlimited || m.gate.PermitsMax != before.PermitsMax {
		m.broadcast()
	}
}
