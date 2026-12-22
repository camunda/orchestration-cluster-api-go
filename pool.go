package camunda

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/retry"
)

// workerPoolHeadroom is the per-worker connection allowance added on top of
// MaxConcurrentJobs when sizing the idle pool: one for the worker's activation
// long-poll (or, for a streaming worker, its REST sidecar poll).
const workerPoolHeadroom = 1

// poolStreamsPerConnection is the streams one connection carries in the
// kernel's wire capacity. HTTP/1.1 carries one request per connection; an
// HTTP/2 connection would multiplex several calls onto one socket, which this
// one-stream model cannot account for, so the SDK-owned transport is pinned to
// HTTP/1.1 (see newSizedTransport).
const poolStreamsPerConnection = 1

// PoolOverflow is the transport pool's overflow policy (contract
// transport.pool-overflow).
type PoolOverflow int

// Transport pool overflow policies.
const (
	// PoolOverflowFailFast fails a call over the cap at once.
	PoolOverflowFailFast PoolOverflow = iota
	// PoolOverflowBlock waits in the kernel for a slot, up to the max wait.
	PoolOverflowBlock
)

func (o PoolOverflow) String() string {
	if o == PoolOverflowBlock {
		return "BLOCK"
	}
	return "FAIL_FAST"
}

func (o PoolOverflow) kernel() contract.Overflow {
	if o == PoolOverflowBlock {
		return contract.OverflowBlock
	}
	return contract.OverflowFailFast
}

// CallTiming is one REST attempt's time split (contract Call_Timing): Queued
// from admission by the transport pool until the request is on the wire,
// Server from then until the response headers arrived.
type CallTiming struct {
	Queued time.Duration
	Server time.Duration
}

type callTimingKey struct{}

// ContextWithCallTimingObserver returns a context whose REST calls report each
// attempt's [CallTiming] to fn once its response (or error) arrived. fn runs
// on the calling goroutine and must not block.
func ContextWithCallTimingObserver(ctx context.Context, fn func(CallTiming)) context.Context {
	return context.WithValue(ctx, callTimingKey{}, fn)
}

// poolGate admits every REST attempt through the kernel transport pool
// (contract.TransportPool): admitted in-flight never exceeds the pool's wire
// capacity, overflow is decided by the kernel, connections opened and closed
// are reported to it, and each attempt's queued/server time is split by it.
type poolGate struct {
	// testHookIdleRetiring runs after an idle socket is marked retired and
	// before it is closed; testHookIdleExpired observes it retired (tests
	// only). Set before the gate is used, so no other gate sees them.
	testHookIdleRetiring func()
	testHookIdleExpired  func()

	base  http.RoundTripper
	clock Clock // wall clock: admission deadlines and timings are real I/O time

	// tracking is set once the gate observes the base transport's dials
	// (trackConnections); only then can an open that dialed nothing be rolled
	// back.
	tracking bool

	// limit, when positive, bounds the admission cap: a caller-supplied
	// transport's MaxConnsPerHost. Calls past it would queue inside net/http,
	// bypassing the overflow policy, so neither the initial cap nor worker
	// growth may exceed it. Set before the gate is used. For a caller
	// transport this is a best-effort bound: the SDK does not own its dialer,
	// so a cancelled dial that is still finishing can hold a MaxConnsPerHost
	// slot net/http counts. Only the SDK-owned transport is strict.
	limit int

	mu    sync.Mutex
	state contract.TransportPool
	wake  chan struct{}
	conns map[*poolConn]int // calls in flight per connection
	// pendingOrphans counts orphans the kernel attributed to a closed
	// connection beyond the calls actually on it: admitted calls not yet
	// handed a socket (counted onto an idle stream of the connection that
	// closed). Such a call is live again once it obtains a socket, and ends
	// its orphan when it releases without one.
	pendingOrphans int
	// live are the tracked sockets a call obtained that have not closed,
	// and reserves the admitted calls holding a new-connection reservation
	// not yet resolved to a socket. With tracking on, the kernel's Open is
	// derived from them (syncOpenLocked) after every change, so a socket
	// that closed or was swapped can never leave Open counting it.
	live     map[*poolConn]struct{}
	reserves int
}

// poolReservation is the new-connection reservation admission hands to one
// call. A reconnectReservation is one the kernel's admission already counted
// as a reconnect of a lost connection; only the attempt holding it commits
// that reconnect (it obtained a fresh live socket) or gives it back (it did
// not), exactly once.
type poolReservation uint8

const (
	noReservation poolReservation = iota
	freshReservation
	reconnectReservation
)

func newPoolGate(base http.RoundTripper, clock Clock, capacity int, overflow PoolOverflow, maxWait time.Duration) *poolGate {
	return &poolGate{base: base, clock: clock, wake: make(chan struct{}), conns: map[*poolConn]int{}, live: map[*poolConn]struct{}{},
		state: contract.NewTransportPool(max(capacity, 1), poolStreamsPerConnection, overflow.kernel(), int(maxWait.Milliseconds()))}
}

// snapshot returns the kernel state.
func (g *poolGate) snapshot() contract.TransportPool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.state
}

// resize re-sizes the pool from a larger cap (Make_Transport_Pool), keeping
// the live counters, and returns the resulting connection count. It never
// shrinks.
func (g *poolGate) resize(capacity int) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	capacity = g.boundLocked(capacity)
	if capacity > g.state.Cap {
		next := contract.NewTransportPool(capacity, g.state.Streams, g.state.Overflow, g.state.MaxWaitMs)
		next.InFlight, next.Open, next.Lost, next.Orphaned, next.Reconnects = g.state.InFlight, g.state.Open, g.state.Lost, g.state.Orphaned, g.state.Reconnects
		g.state = next
		g.broadcastLocked()
	}
	return g.state.Connections
}

// boundLocked clamps capacity to the transport's connection limit.
func (g *poolGate) boundLocked(capacity int) int {
	if g.limit > 0 && capacity > g.limit*g.state.Streams {
		return g.limit * g.state.Streams
	}
	return capacity
}

// bound limits the gate to a caller transport's MaxConnsPerHost, shrinking
// the initial cap to fit. It is called before the gate admits any call.
func (g *poolGate) bound(maxConns int) {
	if maxConns <= 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.limit = maxConns
	if c := g.boundLocked(g.state.Cap); c < g.state.Cap {
		g.state = contract.NewTransportPool(max(c, 1), g.state.Streams, g.state.Overflow, g.state.MaxWaitMs)
	}
}

// connectionsFor is the connection count resize(capacity) results in.
func (g *poolGate) connectionsFor(capacity int) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	capacity = g.boundLocked(capacity)
	if capacity > g.state.Cap {
		return contract.PoolSizeFor(capacity, g.state.Streams)
	}
	return g.state.Connections
}

// syncOpenLocked derives the kernel's Open from the tracked live sockets and
// the outstanding reservations. Untracked gates keep the kernel's own count.
func (g *poolGate) syncOpenLocked() {
	if g.tracking {
		g.state.Open = min(len(g.live)+g.reserves, g.state.Connections)
	}
}

func (g *poolGate) broadcastLocked() {
	close(g.wake)
	g.wake = make(chan struct{})
}

// acquire is Pool_Acquire, waiting in the kernel while it answers Wait. It
// reports whether the kernel reserved a new connection for this call.
func (g *poolGate) acquire(ctx context.Context) (poolReservation, error) {
	// The wait is timed from the first Wait answer, and the first probe always
	// passes zero: time spent before the kernel ever said Wait (scheduling, the
	// mutex) is not waiting, so it must never time out an admissible request.
	var start time.Time
	for {
		g.mu.Lock()
		waited := 0
		if start.IsZero() {
			start = g.clock.Now()
		} else {
			waited = int(g.clock.Now().Sub(start).Milliseconds())
		}
		adm, opened, next := g.state.Acquire(waited)
		switch adm {
		case contract.Admitted:
			res := noReservation
			if opened {
				res = freshReservation
				if g.tracking {
					g.reserves++
					if next.Reconnects > g.state.Reconnects {
						res = reconnectReservation
					}
				}
			}
			g.state = next
			g.syncOpenLocked()
			g.mu.Unlock()
			return res, nil
		case contract.AdmissionRejected:
			limit, ov := g.state.Cap, g.state.Overflow
			g.mu.Unlock()
			if ov == contract.OverflowBlock {
				return noReservation, fmt.Errorf("%w (cap %d, waited %d ms)", ErrTransportPoolFull, limit, waited)
			}
			return noReservation, fmt.Errorf("%w (cap %d)", ErrTransportPoolFull, limit)
		}
		wake, remaining := g.wake, time.Duration(g.state.MaxWaitMs-waited)*time.Millisecond
		g.mu.Unlock()
		select {
		case <-wake:
		case <-g.clock.After(max(remaining, time.Millisecond)):
		case <-ctx.Done():
			return noReservation, ctx.Err()
		}
	}
}

// release is Pool_Release. reserved reports that the kernel counted a new
// connection for this call; when the call obtained no tracked connection (the
// dial failed, or the call ended before one was ready) that reservation is
// rolled back, so a connection that never existed is not counted as open.
func (g *poolGate) release(pc *poolConn, reserved poolReservation) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if reserved != noReservation && g.tracking {
		// The call ended without a socket: its reservation never existed,
		// and neither did the reconnect its admission counted.
		g.reserves--
		if reserved == reconnectReservation {
			g.giveBackReconnectLocked()
		}
	}
	closed := false
	if pc == nil && g.pendingOrphans > 0 {
		// The call never obtained a socket: if a close orphaned it while
		// pending, its release ends that orphan.
		g.pendingOrphans--
		closed = true
	}
	if pc != nil {
		closed = pc.closed.Load()
		if n, ok := g.conns[pc]; ok {
			if n <= 1 {
				delete(g.conns, pc)
			} else {
				g.conns[pc] = n - 1
			}
		}
	}
	g.state = g.state.Release(closed)
	g.pendingOrphans = min(g.pendingOrphans, g.state.Orphaned)
	g.syncOpenLocked()
	g.broadcastLocked()
	if pc != nil && !closed && g.conns[pc] == 0 {
		g.scheduleIdleExpiryLocked(pc)
	}
}

// giveBackReconnectLocked undoes the reconnect a reconnectReservation's
// admission counted; g.mu must be held.
func (g *poolGate) giveBackReconnectLocked() {
	g.state.Lost++
	if g.state.Reconnects > 0 {
		g.state.Reconnects--
	}
}

// connectionClosedLocked is Pool_Connection_Closed; g.mu must be held.
//
// A connection no call ever obtained (its TLS handshake failed, say) is not
// reported: the call that reserved it rolls the reservation back in release,
// so the close is accounted exactly once.
func (g *poolGate) connectionClosedLocked(pc *poolConn) {
	if !pc.used {
		return
	}
	calls := g.conns[pc]
	before := g.state.Orphaned
	g.state = g.state.ConnectionClosed(calls)
	if extra := g.state.Orphaned - before - calls; extra > 0 {
		g.pendingOrphans += extra
	}
	delete(g.live, pc)
	g.syncOpenLocked()
	g.broadcastLocked()
}

// gotConn associates the call with pc and returns whether the call now holds
// a connection reservation. prev is the connection the same
// attempt obtained before (net/http retries a request on a stale keep-alive
// connection within one RoundTrip): its association is retired, and when it
// was closed with this call on it, the call is live again on pc, so the close
// is accounted as a reconnect rather than leaving the call orphaned.
//
// The kernel's reservation is a prediction made at admission; net/http decides
// which socket the call actually gets. It is reconciled here with the
// outcome: a call that reserved a new connection but was handed an
// already-used socket gives its reservation back, and a call that reserved
// nothing but is the first to use a freshly dialed socket (one another call
// dialed, then did not take) counts it as open.
func (g *poolGate) gotConn(prev, pc *poolConn, reserved poolReservation) poolReservation {
	g.mu.Lock()
	defer g.mu.Unlock()
	closed := pc.closed.Load()
	fresh := !pc.used
	reconnected := false
	if prev != nil && prev != pc {
		if n, ok := g.conns[prev]; ok {
			if n <= 1 {
				delete(g.conns, prev)
			} else {
				g.conns[prev] = n - 1
			}
		}
		if prev.closed.Load() && prev.used {
			if g.state.Orphaned > 0 {
				g.state.Orphaned--
			}
			reconnected = true
		}
	}
	if g.tracking {
		// This call's own reconnect is real only if it got a fresh live
		// socket; otherwise it gives it back, once.
		committed := reserved == reconnectReservation && fresh && !closed
		if reserved == reconnectReservation && !committed {
			g.giveBackReconnectLocked()
		}
		// A fresh live socket replacing a lost connection is a reconnect,
		// unless this call's admission already counted it as one.
		if !committed && fresh && !closed && (reconnected || reserved == noReservation) && g.state.Lost > 0 {
			g.state.Lost--
			g.state.Reconnects = min(g.state.Reconnects+1, maxPoolReconnects)
		}
		// The reservation is resolved now, whatever socket net/http handed
		// over: the socket itself is what is counted from here on.
		if reserved != noReservation {
			g.reserves--
		}
		reserved = noReservation
	}
	// A call admitted onto a connection that closed before it was handed a
	// socket was orphaned by that close; it is live again on pc.
	if prev == nil && g.pendingOrphans > 0 && !closed {
		g.pendingOrphans--
		if g.state.Orphaned > 0 {
			g.state.Orphaned--
		}
	}
	if !closed {
		pc.used = true
		pc.idleGen++ // in use: cancels a pending idle expiry
		pc.stopIdleExpiryLocked()
		g.conns[pc]++
		if g.tracking {
			g.live[pc] = struct{}{}
		}
	}
	g.syncOpenLocked()
	g.broadcastLocked()
	return reserved
}

// keepAliveMargin is how long before the server's advertised keep-alive
// timeout an idle socket is retired, as Node's agent and undici do: a request
// written on a socket the server closes at the same moment fails with EOF
// after it may have been sent, which a non-idempotent call cannot retry.
const keepAliveMargin = time.Second

// noteKeepAlive records the server's advertised keep-alive timeout
// (Keep-Alive: timeout=N) for pc.
func (g *poolGate) noteKeepAlive(pc *poolConn, h http.Header) {
	timeout, ok := keepAliveTimeout(h)
	if !ok {
		return
	}
	g.mu.Lock()
	pc.idleTTL = max(timeout-keepAliveMargin, 0)
	pc.hasIdleTTL = true
	g.mu.Unlock()
}

// keepAliveTimeout parses the timeout parameter of a Keep-Alive header.
func keepAliveTimeout(h http.Header) (time.Duration, bool) {
	for _, v := range h.Values("Keep-Alive") {
		for _, part := range strings.Split(v, ",") {
			k, val, ok := strings.Cut(strings.TrimSpace(part), "=")
			if !ok || !strings.EqualFold(strings.TrimSpace(k), "timeout") {
				continue
			}
			n, err := strconv.Atoi(strings.TrimSpace(val))
			if err != nil || n < 0 {
				return 0, false
			}
			return time.Duration(n) * time.Second, true
		}
	}
	return 0, false
}

// errConnRetired fails a write on a socket retired as idle. No byte is
// written, so net/http treats the request as unsent and retries it on
// another connection (a body is replayed through GetBody).
var errConnRetired = errors.New("camunda: idle connection retired")

// scheduleIdleExpiryLocked retires pc, now idle, before the server closes it.
// A socket that a call obtains again first is kept (idleGen changed).
func (g *poolGate) scheduleIdleExpiryLocked(pc *poolConn) {
	if !pc.hasIdleTTL {
		return
	}
	pc.idleGen++
	gen := pc.idleGen
	pc.stopIdleExpiryLocked()
	ctx, cancel := context.WithCancel(context.Background())
	pc.idleCancel = cancel
	ttl := pc.idleTTL
	expire := func() {
		g.mu.Lock()
		stale := pc.idleGen == gen && g.conns[pc] == 0 && !pc.closed.Load()
		if stale {
			// Retire under g.mu, in the same critical section as the idle
			// check: a call that obtains the socket between here and Close
			// then fails its first Write with nothing sent, so net/http
			// retries it on another connection instead of aborting it.
			pc.retired.Store(true)
		}
		g.mu.Unlock()
		if stale {
			if g.testHookIdleRetiring != nil {
				g.testHookIdleRetiring()
			}
			_ = pc.Close()
			if g.testHookIdleExpired != nil {
				g.testHookIdleExpired()
			}
		}
	}
	// The goroutine ends when the wait elapses, or earlier when a call
	// obtains the socket again or it closes (both cancel ctx), so an idle
	// socket never leaks it. expire runs outside g.mu: Close reports to the
	// gate.
	go func() {
		defer cancel()
		if g.clock.Sleep(ctx, ttl) == nil {
			expire()
		}
	}()
}

// callDials counts the dials one call started that are still running. net/http
// detaches a dial from the request's cancellation, so a call can return while
// its dial still holds a MaxConnsPerHost slot; its admission is released only
// once that dial finished, or the next admitted call would queue inside
// net/http past the overflow policy.
//
// A dialed socket counts as running until net/http hands it to the call
// (GotConn) or it closes, whichever is first. That covers every setup step
// net/http runs on it after DialContext returns, with or without a trace
// hook: TLS handshakes (proxy and origin), an HTTP CONNECT and a SOCKS5
// negotiation. When the call ends, its sockets still in setup are closed and
// its running dials canceled, so they cannot hold admission past the call.
type callDials struct {
	mu      sync.Mutex
	running int
	pending func() // the deferred release, run when running drops to 0
	// setup are the call's dialed sockets net/http has not handed it yet,
	// each with its idempotent finisher.
	setup map[*poolConn]func()
	// dialing are the dials still in progress, by cancel func. Once the call
	// is handed a socket it did not dial, its speculative dials are abandoned
	// rather than left holding a MaxConnsPerHost slot.
	dialing map[*int]context.CancelFunc
	// epoch counts net/http's connection acquisitions for the call
	// (GetConn): a stale keep-alive socket makes it acquire again. Reuse
	// abandons only the dials started before it (epoch < abandonedBelow),
	// so a replacement dial in a later acquisition still runs. The end of
	// the call abandons every dial.
	epoch          int
	abandonedBelow int
}

// getConn starts a new connection acquisition for the call.
func (d *callDials) getConn() {
	d.mu.Lock()
	d.epoch++
	d.mu.Unlock()
}

// awaitSetup holds the call's admission for a dialed socket until net/http
// hands it to the call or it closes, whichever is first. It reports false
// when the dial was abandoned (the acquisition already got another socket, or
// the call ended): pc is then closed, its admission hold already released, and
// the dial must fail rather than hand net/http a closed socket.
func (d *callDials) awaitSetup(pc *poolConn, epoch int) bool {
	var once sync.Once
	fin := func() { once.Do(d.finish) }
	// Set before pc is published to setup, where a concurrent gotConn or
	// end may close it.
	pc.established = fin
	pc.owner = d
	d.mu.Lock()
	abandoned := epoch < d.abandonedBelow
	if !abandoned {
		if d.setup == nil {
			d.setup = map[*poolConn]func(){}
		}
		d.setup[pc] = fin
	}
	d.mu.Unlock()
	if abandoned {
		// The acquisition already got another socket, or the call ended:
		// this one would only sit in net/http's slot accounting, so drop
		// it.
		pc.handoff.CompareAndSwap(handoffSetup, handoffClosing)
		_ = pc.Close() // runs its finisher once
		return false
	}
	return true
}

// testHookAfterAwaitSetup, when set, runs between awaitSetup and the dial
// wrapper's return (tests only).
var testHookAfterAwaitSetup func()

// dialStarted registers a running dial's cancel; it reports false (and the
// dial must not run) once its acquisition was abandoned.
func (d *callDials) dialStarted(cancel context.CancelFunc) (*int, int, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.epoch < d.abandonedBelow {
		return nil, 0, false
	}
	if d.dialing == nil {
		d.dialing = map[*int]context.CancelFunc{}
	}
	id := new(int)
	d.dialing[id] = cancel
	// Count the dial as running under the same lock that registered it, so
	// an end/release between here and the dial cannot see zero running
	// dials and release admission while the dial holds a net/http slot.
	d.running++
	return id, d.epoch, true
}

func (d *callDials) dialEnded(id *int) {
	d.mu.Lock()
	delete(d.dialing, id)
	d.mu.Unlock()
}

// gotConn ends the hold of the call's own socket once net/http handed it
// over. A socket the call did not dial abandons its speculative dials: their
// sockets would otherwise hold MaxConnsPerHost slots the kernel does not
// count, so a later admitted call would queue inside net/http past the
// overflow policy.
//
// net/http may hand a socket dialed for one call to another call. Whichever
// call obtains a socket claims it from its dialing call's setup first, so a
// later abandonment by the dialing call never closes a socket in use.
func (d *callDials) gotConn(pc *poolConn) {
	// Decide ownership before touching setup: an abandonment that already
	// copied pc into its closing list skips it once it is handed.
	pc.handoff.CompareAndSwap(handoffSetup, handoffHanded)
	if o := pc.owner; o != nil && o != d {
		o.claim(pc)
	}
	d.mu.Lock()
	if fin, ok := d.setup[pc]; ok {
		delete(d.setup, pc)
		d.mu.Unlock()
		fin()
		return
	}
	d.abandonedBelow = d.epoch + 1
	d.abandonLocked()
}

// claim retires pc from the call's setup: another call obtained it, so the
// dialing call no longer holds admission for it and must not close it.
func (d *callDials) claim(pc *poolConn) {
	d.mu.Lock()
	fin, ok := d.setup[pc]
	delete(d.setup, pc)
	d.mu.Unlock()
	if ok {
		fin()
	}
}

// end abandons every dial of the call when it is done: a socket still in
// setup is closed (ending its handshake or proxy negotiation) and a running
// dial canceled, so neither holds admission or a net/http slot past the call.
func (d *callDials) end() {
	d.mu.Lock()
	d.abandonedBelow = math.MaxInt
	d.abandonLocked()
}

// abandonLocked cancels the running dials and closes the sockets in setup;
// it is called with d.mu held and unlocks it.
func (d *callDials) abandonLocked() {
	cancels := make([]context.CancelFunc, 0, len(d.dialing))
	for _, c := range d.dialing {
		cancels = append(cancels, c)
	}
	closing := make([]*poolConn, 0, len(d.setup))
	for pc := range d.setup {
		closing = append(closing, pc)
	}
	d.setup = nil
	d.mu.Unlock()
	for _, c := range cancels {
		c()
	}
	for _, c := range closing {
		if c.handoff.CompareAndSwap(handoffSetup, handoffClosing) {
			_ = c.Close() // runs its finisher
			continue
		}
		// A call obtained it after it was copied here: it is in use, so
		// keep it open and only end the dialing call's hold.
		if c.established != nil {
			c.established()
		}
	}
}

type callDialsKey struct{}

func (d *callDials) finish() {
	d.mu.Lock()
	d.running--
	var run func()
	if d.running == 0 {
		run, d.pending = d.pending, nil
	}
	d.mu.Unlock()
	if run != nil {
		run()
	}
}

// release runs fn now, or once the call's running dials finished.
func (d *callDials) release(fn func()) {
	d.mu.Lock()
	if d.running > 0 {
		d.pending = fn
		d.mu.Unlock()
		return
	}
	d.mu.Unlock()
	fn()
}

// maxPoolReconnects bounds the reconnect counter like the kernel does.
const maxPoolReconnects = 1_000_000_000

// RoundTrip implements http.RoundTripper.
func (g *poolGate) RoundTrip(req *http.Request) (*http.Response, error) {
	reserved, err := g.acquire(req.Context())
	if err != nil {
		// A RoundTripper must close the body even on failure.
		if req.Body != nil {
			_ = req.Body.Close()
		}
		// Nothing was written: a not-sent failure. A full pool is a
		// decision of the overflow policy, so it is not retried.
		if errors.Is(err, ErrTransportPoolFull) {
			return nil, retry.MarkTerminalPreSend(err)
		}
		return nil, retry.MarkPreSend(err)
	}
	admittedAt := g.clock.Now()
	var (
		mu     sync.Mutex
		conn   *poolConn
		sentAt time.Time
		dials  = &callDials{}
	)
	markSent := func() {
		mu.Lock()
		if sentAt.IsZero() {
			sentAt = g.clock.Now()
		}
		mu.Unlock()
	}
	trace := &httptrace.ClientTrace{
		GetConn: func(string) { dials.getConn() },
		GotConn: func(info httptrace.GotConnInfo) {
			if pc := asPoolConn(info.Conn); pc != nil {
				mu.Lock()
				prev := conn
				conn = pc
				reserved = g.gotConn(prev, pc, reserved)
				mu.Unlock()
				dials.gotConn(pc)
			}
		},
		// The request is on the wire once its headers are written; a slow
		// upload can draw an early response before WroteRequest runs.
		WroteHeaders: markSent,
		WroteRequest: func(httptrace.WroteRequestInfo) { markSent() },
	}
	var once sync.Once
	done := func() {
		once.Do(func() {
			dials.end()
			dials.release(func() {
				mu.Lock()
				pc, res := conn, reserved
				mu.Unlock()
				g.release(pc, res)
			})
		})
	}
	ctx := context.WithValue(httptrace.WithClientTrace(req.Context(), trace), callDialsKey{}, dials)
	resp, err := g.base.RoundTrip(req.WithContext(ctx))
	if fn, ok := req.Context().Value(callTimingKey{}).(func(CallTiming)); ok && fn != nil {
		respondedAt := g.clock.Now()
		mu.Lock()
		sent := sentAt
		mu.Unlock()
		if sent.IsZero() {
			sent = respondedAt // never on the wire: all of it was queued
		}
		t := contract.SplitTiming(0, int(sent.Sub(admittedAt).Milliseconds()), int(respondedAt.Sub(admittedAt).Milliseconds()))
		fn(CallTiming{Queued: time.Duration(t.QueuedMs) * time.Millisecond, Server: time.Duration(t.ServerMs) * time.Millisecond})
	}
	if err == nil && resp != nil {
		mu.Lock()
		pc := conn
		mu.Unlock()
		if pc != nil {
			g.noteKeepAlive(pc, resp.Header)
		}
	}
	if err != nil || resp == nil || resp.Body == nil || resp.Body == http.NoBody {
		done()
		return resp, err
	}
	// The connection stays busy until the body is consumed or closed.
	resp.Body = &releasingBody{ReadCloser: resp.Body, done: done}
	return resp, nil
}

// CloseIdleConnections forwards to the base.
func (g *poolGate) CloseIdleConnections() {
	if c, ok := g.base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

// releasingBody releases the pool slot at EOF or Close, whichever is first.
type releasingBody struct {
	io.ReadCloser
	done func()
}

func (b *releasingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err == io.EOF {
		b.done()
	}
	return n, err
}

func (b *releasingBody) Close() error {
	err := b.ReadCloser.Close()
	b.done()
	return err
}

// poolConn is a dialed connection that reports its close to the kernel.
type poolConn struct {
	net.Conn
	gate   *poolGate
	closed atomic.Bool
	// retired is set under gate.mu when the socket is retired as idle; every
	// later Write fails with nothing written.
	retired atomic.Bool
	used    bool // a call obtained it (GotConn); guarded by gate.mu
	// idleTTL is how long it may sit idle before it is retired ahead of the
	// server's keep-alive timeout (hasIdleTTL: the server advertised one);
	// idleGen invalidates a pending retirement once a call obtains it again.
	// All guarded by gate.mu.
	idleTTL    time.Duration
	hasIdleTTL bool
	idleGen    uint64
	// idleCancel stops the pending idle-expiry wait, if any.
	idleCancel context.CancelFunc
	// established, when set, ends the dialing call's hold on admission; it is
	// idempotent and runs at the latest when the socket closes (a handshake
	// that failed or was abandoned).
	established func()
	// owner is the call that dialed it; set once before it is published.
	owner *callDials
	// handoff decides, once, between a call obtaining the socket
	// (handoffHanded) and its dialing call abandoning it (handoffClosing),
	// so an abandonment never closes a socket a call already got.
	handoff atomic.Int32
}

const (
	handoffSetup int32 = iota
	handoffHanded
	handoffClosing
)

// Write fails, with nothing written, once the pool itself is closing the
// socket: retired as idle, or abandoned by its dialing call (handoffClosing).
// Both states are decided atomically before Close, so a call that obtained
// the socket in that window gets an unsent-request error and net/http
// replays it on another connection.
func (c *poolConn) Write(b []byte) (int, error) {
	if c.retired.Load() || c.handoff.Load() == handoffClosing {
		return 0, errConnRetired
	}
	return c.Conn.Write(b)
}

func (c *poolConn) Close() error {
	err := c.Conn.Close()
	// Publishing closed, stopping the idle expiry and the kernel's close
	// accounting happen in one critical section, so a call admitted
	// concurrently either sees the socket open or sees its close fully
	// counted. Callbacks run after the lock is released.
	c.gate.mu.Lock()
	first := c.closed.CompareAndSwap(false, true)
	if first {
		c.stopIdleExpiryLocked()
		c.gate.connectionClosedLocked(c)
	}
	c.gate.mu.Unlock()
	if first {
		if c.established != nil {
			c.established()
		}
	}
	return err
}

// stopIdleExpiryLocked cancels a pending idle-expiry wait so its goroutine
// ends. Caller holds gate.mu.
func (c *poolConn) stopIdleExpiryLocked() {
	if c.idleCancel != nil {
		c.idleCancel()
		c.idleCancel = nil
	}
}

func asPoolConn(c net.Conn) *poolConn {
	for c != nil {
		if pc, ok := c.(*poolConn); ok {
			return pc
		}
		u, ok := c.(interface{ NetConn() net.Conn })
		if !ok {
			return nil
		}
		c = u.NetConn()
	}
	return nil
}

// errSpeculativeDialAbandoned fails a dial whose call already got a socket.
var errSpeculativeDialAbandoned = errors.New("camunda: speculative dial abandoned: the call reused a connection")

// trackConnections makes tr report the connections it dials to the gate.
func (g *poolGate) trackConnections(tr *http.Transport) {
	g.mu.Lock()
	g.tracking = true
	g.mu.Unlock()
	dial := tr.DialContext
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		d, _ := ctx.Value(callDialsKey{}).(*callDials)
		epoch := 0
		if d != nil {
			dctx, cancel := context.WithCancel(ctx)
			defer cancel()
			id, e, ok := d.dialStarted(cancel)
			if !ok {
				return nil, errSpeculativeDialAbandoned
			}
			epoch = e
			ctx = dctx
			defer d.dialEnded(id)
		}
		c, err := dial(ctx, network, addr)
		if err != nil {
			if d != nil {
				d.finish()
			}
			return nil, err
		}
		pc := &poolConn{Conn: c, gate: g}
		if d != nil {
			// The connection is not established until net/http's setup
			// on it (TLS, CONNECT, SOCKS5) ended; hold admission until
			// the call gets it or it closes.
			ok := d.awaitSetup(pc, epoch)
			if ok && testHookAfterAwaitSetup != nil {
				testHookAfterAwaitSetup()
			}
			// An abandonment can also land after awaitSetup registered pc
			// and before this return; it closed pc (releasing the hold
			// once), so never hand net/http that closed socket: net/http
			// could deliver it to another waiting request.
			if !ok || pc.closed.Load() {
				return nil, errSpeculativeDialAbandoned
			}
		}
		return pc, nil
	}
}

// sizedTransport is the SDK-owned base RoundTripper. It wraps the SDK's own
// *http.Transport and grows its idle-connection pool to cover the in-flight
// capacity of the client's job workers
// (camunda/orchestration-cluster-api-go#196). Its connection limit per host is
// the kernel transport pool's connection count (Pool_Size_For its cap), so the
// HTTP library never opens more connections than the kernel sized, and its
// dialed connections report their close to the kernel.
//
// http.Transport fields must not be mutated while the transport is in use, so
// growing swaps in a resized clone atomically. Requests already in flight finish
// on the old transport; its idle connections are closed so they do not linger.
// Pool dimensions set explicitly (WithMaxIdleConns(PerHost) or
// CAMUNDA_SDK_HTTP_MAX_IDLE_CONNS(_PER_HOST)) are never changed.
type sizedTransport struct {
	cur atomic.Pointer[http.Transport]

	mu               sync.Mutex
	fixedIdle        bool
	fixedIdlePerHost bool
}

func newSizedTransport(tr *http.Transport, gate *poolGate, fixedIdle, fixedIdlePerHost bool) *sizedTransport {
	s := &sizedTransport{fixedIdle: fixedIdle, fixedIdlePerHost: fixedIdlePerHost}
	gate.trackConnections(tr)
	// One call per connection (poolStreamsPerConnection): pin HTTP/1.1 so
	// the connection accounting matches the wire.
	tr.ForceAttemptHTTP2 = false
	tr.TLSNextProto = map[string]func(string, *tls.Conn) http.RoundTripper{}
	// Disabling the HTTP/2 handler does not stop ALPN from offering "h2": a
	// transport cloned after HTTP/2 was initialized carries it in NextProtos,
	// and a server could then negotiate HTTP/2 and receive HTTP/1.1. Offer
	// HTTP/1.1 only, on a copy so a caller-shared config is never mutated.
	if tr.TLSClientConfig != nil {
		tr.TLSClientConfig = tr.TLSClientConfig.Clone()
	} else {
		tr.TLSClientConfig = &tls.Config{}
	}
	tr.TLSClientConfig.NextProtos = []string{"http/1.1"}
	tr.MaxConnsPerHost = gate.snapshot().Connections
	s.cur.Store(tr)
	return s
}

// RoundTrip implements http.RoundTripper.
func (s *sizedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return s.cur.Load().RoundTrip(req)
}

// CloseIdleConnections forwards to the current transport.
func (s *sizedTransport) CloseIdleConnections() {
	s.cur.Load().CloseIdleConnections()
}

// transport returns the transport currently serving requests.
func (s *sizedTransport) transport() *http.Transport {
	return s.cur.Load()
}

// grow sizes the pool for demand in-flight calls and conns connections. It
// never shrinks.
func (s *sizedTransport) grow(demand, conns int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.cur.Load()
	idle, perHost := old.MaxIdleConns, old.MaxIdleConnsPerHost
	if !s.fixedIdle && idle != 0 && idle < demand {
		idle = demand // 0 means unlimited; never lower that
	}
	if !s.fixedIdlePerHost && perHost < demand {
		perHost = demand
	}
	if idle == old.MaxIdleConns && perHost == old.MaxIdleConnsPerHost && conns == old.MaxConnsPerHost {
		return
	}
	next := old.Clone()
	next.MaxIdleConns, next.MaxIdleConnsPerHost, next.MaxConnsPerHost = idle, perHost, conns
	s.cur.Store(next)
	old.CloseIdleConnections()
}

// poolCap is the kernel transport pool's initial in-flight cap: the per-host
// pool size, or the SDK default when that is 0 (Go's "default idle" value,
// which does not limit connections).
func poolCap(cfg *Config) int {
	if cfg.MaxIdleConnsPerHost > 0 {
		return cfg.MaxIdleConnsPerHost
	}
	return defaultMaxIdleConnsPerHost
}

// registerWorkerCapacity grows the kernel transport pool (and, when the SDK
// owns it, the HTTP connection pool) for a new worker, so its in-flight jobs
// and poll fit under the cap.
func (c *CamundaClient) registerWorkerCapacity(maxConcurrent int) {
	if c.gate == nil {
		return
	}
	if maxConcurrent < 1 {
		maxConcurrent = 1
	}
	c.poolMu.Lock()
	defer c.poolMu.Unlock()
	c.poolDemand += maxConcurrent + workerPoolHeadroom
	// Publish the enlarged transport before the kernel admits more calls, so
	// no newly admitted call queues inside the old, saturated transport.
	if c.pool != nil {
		c.pool.grow(c.poolDemand, c.gate.connectionsFor(c.poolDemand))
	}
	c.gate.resize(c.poolDemand)
}
