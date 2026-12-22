package contract

// ---------------------------------------------------------------------------
// Transport pool (Transport_Pool_State): the layer between "the kernel
// admitted this call" and "the bytes are on the wire". Admitted in-flight
// never exceeds wire capacity (connections x streams per connection), so no
// call is parked in the HTTP library's own queue; overflow is decided here;
// connections are reused (a new one only when every open one is busy) and
// reconnects are counted; each call's time splits into queued and server time.
// ---------------------------------------------------------------------------

// maxReconnects is Reconnect_Count'Last.
const maxReconnects = 1_000_000_000

// WireCapacity is Wire_Capacity.
func WireCapacity(connections, streams int) int { return connections * streams }

// PoolSizeFor is Pool_Size_For: the fewest connections whose wire capacity
// covers capacity.
func PoolSizeFor(capacity, streams int) int { return (capacity + streams - 1) / streams }

// TransportPool is Transport_Pool_State.
type TransportPool struct {
	Connections int
	Streams     int
	Cap         int
	Overflow    Overflow
	MaxWaitMs   int
	InFlight    int
	Open        int
	Lost        int
	Orphaned    int
	Reconnects  int
}

// NewTransportPool is Make_Transport_Pool: the pool is sized from capacity.
func NewTransportPool(capacity, streams int, overflow Overflow, maxWaitMs int) TransportPool {
	return TransportPool{Connections: PoolSizeFor(capacity, streams), Streams: streams, Cap: capacity,
		Overflow: overflow, MaxWaitMs: maxWaitMs}
}

// NewBoundedTransportPool is Make_Bounded_Transport_Pool: a fixed pool caps
// admission at its wire capacity.
func NewBoundedTransportPool(connections, streams, capacity int, overflow Overflow, maxWaitMs int) TransportPool {
	return TransportPool{Connections: connections, Streams: streams,
		Cap: min(capacity, WireCapacity(connections, streams)), Overflow: overflow, MaxWaitMs: maxWaitMs}
}

// WireCapacity is the pool's Wire_Capacity.
func (p TransportPool) WireCapacity() int { return WireCapacity(p.Connections, p.Streams) }

// LiveInFlight is Live_In_Flight: calls not orphaned on a closed connection.
func (p TransportPool) LiveInFlight() int { return p.InFlight - p.Orphaned }

// IdleStreams is Idle_Streams.
func (p TransportPool) IdleStreams() int { return max(p.Open*p.Streams-p.LiveInFlight(), 0) }

// closedOrphans is Closed_Orphans (requires Open > 0).
func (p TransportPool) closedOrphans(calls int) int {
	live := p.LiveInFlight()
	return max(min(calls, min(p.Streams, live)), max(live-(p.Open-1)*p.Streams, 0))
}

// Acquire is Pool_Acquire. waitedMs is how long the caller has waited.
func (p TransportPool) Acquire(waitedMs int) (adm Admission, newConnection bool, next TransportPool) {
	switch {
	case p.Overflow == OverflowBlock && waitedMs > 0 && waitedMs >= p.MaxWaitMs:
		return AdmissionRejected, false, p
	case p.InFlight < p.Cap:
		if p.IdleStreams() == 0 {
			newConnection = true
			p.Open++
			if p.Lost > 0 {
				p.Lost--
				p.Reconnects = min(p.Reconnects+1, maxReconnects)
			}
		}
		p.InFlight++
		return Admitted, newConnection, p
	case p.Overflow == OverflowBlock && waitedMs < p.MaxWaitMs:
		return AdmissionWait, false, p
	}
	return AdmissionRejected, false, p
}

// Release is Pool_Release. onClosedConnection reports the call ran on a
// connection that has since closed (an orphaned call).
func (p TransportPool) Release(onClosedConnection bool) TransportPool {
	switch {
	case onClosedConnection && p.Orphaned > 0:
		p.Orphaned--
		p.InFlight--
	case p.InFlight > 0:
		p.InFlight--
		p.Orphaned = min(p.Orphaned, p.InFlight)
	}
	return p
}

// ConnectionClosed is Pool_Connection_Closed: calls is how many calls were in
// flight on the closed connection; they become orphaned.
func (p TransportPool) ConnectionClosed(calls int) TransportPool {
	if p.Open > 0 {
		p.Orphaned += p.closedOrphans(calls)
		p.Open--
		p.Lost++
	}
	return p
}

// CallTiming is Call_Timing.
type CallTiming struct {
	QueuedMs int
	ServerMs int
}

// SplitTiming is Split_Timing.
func SplitTiming(admittedAtMs, sentAtMs, respondedAtMs int) CallTiming {
	return CallTiming{QueuedMs: sentAtMs - admittedAtMs, ServerMs: respondedAtMs - sentAtMs}
}

// PoolCallKind is Pool_Call_Kind: what a call that Pool_Acquire rejected
// locally was.
type PoolCallKind int

// Pool call kinds.
const (
	// PoolCallOrdinary is a user's request: a local rejection is final.
	PoolCallOrdinary PoolCallKind = iota
	// PoolCallJobCommand is a terminal job command (complete / fail / throw
	// error): retried until the job's lease deadline.
	PoolCallJobCommand
)

// PoolRejectionStep is Pool_Rejection_Step (decision
// transport.pool-rejected-command). A rejected call was never sent. An
// ordinary call gives up at once (ReasonTerminal). A job command is retried
// after RetryDelay(attempt, baseMs, maxDelayMs) while that retry would be sent
// before deadlineMs (nowMs + delay < deadlineMs); otherwise it gives up with
// ReasonExhausted. nowMs and deadlineMs share one clock; a deadline at or
// before nowMs (or unknown, passed as 0) never retries. attempt is the
// rejected attempt (1 = the first send).
func PoolRejectionStep(kind PoolCallKind, attempt, nowMs, deadlineMs int, baseMs, maxDelayMs int64) Decision {
	if kind == PoolCallOrdinary {
		return Decision{Action: ActionGiveUp, Reason: ReasonTerminal, NextAttempt: attempt}
	}
	d := RetryDelay(attempt, baseMs, maxDelayMs)
	if deadlineMs > nowMs && d < int64(deadlineMs-nowMs) {
		return Decision{Action: ActionRetry, Reason: ReasonNone, Delay: d, NextAttempt: min(attempt+1, MaxAttemptCount)}
	}
	return Decision{Action: ActionGiveUp, Reason: ReasonExhausted, NextAttempt: attempt}
}
