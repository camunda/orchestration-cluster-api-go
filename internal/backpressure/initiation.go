package backpressure

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

// ErrInitiationLimit is returned when the initiation limiter rejects a call:
// it was not sent.
var ErrInitiationLimit = errors.New("camunda: initiation limiter full")

// WaitClock is the clock InitiationLimiter times its wait with.
type WaitClock interface {
	Now() time.Time
	After(d time.Duration) <-chan time.Time
}

// InitiationLimiter is the adapter around contract.InitiationLimiter: it owns
// the lock, the clock and the wakeups; the kernel decides admission. A nil
// limiter admits every call.
type InitiationLimiter struct {
	clock WaitClock

	mu    sync.Mutex
	state contract.InitiationLimiter
	wake  chan struct{} // closed and replaced on every release
}

// NewInitiationLimiter builds a limiter; maxInFlight <= 0 leaves it disabled.
func NewInitiationLimiter(maxInFlight int, block bool, maxWait time.Duration, clock WaitClock) *InitiationLimiter {
	l := &InitiationLimiter{clock: clock, state: contract.NewDisabledInitiationLimiter(), wake: make(chan struct{})}
	if maxInFlight > 0 {
		overflow := contract.OverflowFailFast
		if block {
			overflow = contract.OverflowBlock
		}
		l.state = contract.NewInitiationLimiter(maxInFlight, overflow, int(maxWait.Milliseconds()))
	}
	return l
}

type initiationAdmittedKey struct{}

// WithInitiationAdmitted marks ctx as holding a slot already, so the requests
// made with it are not admitted a second time.
func WithInitiationAdmitted(ctx context.Context) context.Context {
	return context.WithValue(ctx, initiationAdmittedKey{}, true)
}

// Acquire admits one initiating call and returns the function that frees its
// slot. It fails with ErrInitiationLimit when the kernel rejects the call, or
// with the context's error if that ends first.
func (l *InitiationLimiter) Acquire(ctx context.Context) (func(), error) {
	if held, _ := ctx.Value(initiationAdmittedKey{}).(bool); l == nil || held {
		return func() {}, nil
	}
	// The first probe counts as no wait, so a delayed caller still gets a free
	// slot; time counts only after the kernel answered Wait.
	var start time.Time
	waited := 0
	for {
		l.mu.Lock()
		adm, next := l.state.Acquire(waited)
		l.state = next
		wake := l.wake
		l.mu.Unlock()
		switch adm {
		case contract.Admitted:
			return l.release, nil
		case contract.AdmissionRejected:
			return nil, fmt.Errorf("%w (cap %d); not sent", ErrInitiationLimit, next.Cap)
		}
		if start.IsZero() {
			start = l.clock.Now()
		}
		select {
		case <-wake:
		case <-l.clock.After(time.Duration(max(next.MaxWaitMs-waited, 1)) * time.Millisecond):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		waited = int(l.clock.Now().Sub(start).Milliseconds())
	}
}

func (l *InitiationLimiter) release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.state = l.state.Release()
	close(l.wake)
	l.wake = make(chan struct{})
}
