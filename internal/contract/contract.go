// Package contract is the Camunda SDK contract kernel: the pure state machines
// that every Camunda SDK shares, ported from the SPARK-proved Ada package
// Camunda_Contract (camunda/orchestration-cluster-api-ada, src/camunda_contract.ads).
//
// Every function here is pure: it takes the state and the event's arguments and
// returns the output and the next state. There is no clock, no lock, no sleep, no
// randomness and no I/O; time is an argument (nowMs). Waiter queues, mutexes,
// jitter and the wall clock stay in the adapters (internal/backpressure,
// internal/retry and the worker in the root package), which mutate kernel state
// only by calling these functions.
//
// The golden traces in testdata/traces (vendored from a pinned commit of the Ada
// repository) are replayed against this package by contract_trace_test.go.
//
// The package is a leaf: it imports nothing from the module, and every other
// internal package may import it.
package contract

// ---------------------------------------------------------------------------
// Worker in-flight slots (Worker_Slot_State).
// ---------------------------------------------------------------------------

// SlotState counts a worker's activation slots: activated jobs not yet settled
// or lost, against Capacity (= maxJobs). Invariant: InFlight <= Capacity.
type SlotState struct {
	Capacity int
	InFlight int
	Stopped  bool
}

// NewSlotState is Make_Slot_State.
func NewSlotState(capacity int) SlotState {
	if capacity < 1 {
		capacity = 1
	}
	return SlotState{Capacity: capacity}
}

// FreeSlots is Free_Slots: Capacity - InFlight.
func (s SlotState) FreeSlots() int { return s.Capacity - s.InFlight }

// RequestedBatchSize is Requested_Batch_Size: min(free, permitted), 0 once stopped.
func (s SlotState) RequestedBatchSize(permitted int) int {
	if s.Stopped {
		return 0
	}
	return min(s.FreeSlots(), permitted)
}

// Reserve is Reserve_Slots: it takes up to count free slots.
func (s SlotState) Reserve(count int) (taken int, next SlotState) {
	if s.Stopped || count <= 0 {
		return 0, s
	}
	taken = min(count, s.FreeSlots())
	s.InFlight += taken
	return taken, s
}

// Release is Release_Slots with Wake_Poller: it frees count slots (clamping at
// zero) and reports whether the poller should wake now: the worker is running,
// was full, and no longer is.
func (s SlotState) Release(count int) (wakePoller bool, next SlotState) {
	wasFull := s.InFlight == s.Capacity
	if count >= s.InFlight {
		s.InFlight = 0
	} else {
		s.InFlight -= count
	}
	return !s.Stopped && wasFull && s.InFlight < s.Capacity, s
}

// MarkStopped is Mark_Stopped.
func (s SlotState) MarkStopped() SlotState {
	s.Stopped = true
	return s
}

// IsDrained is Is_Drained: stopped with nothing in flight.
func (s SlotState) IsDrained() bool { return s.Stopped && s.InFlight == 0 }

// ---------------------------------------------------------------------------
// AIMD backpressure for the worker poller (Backpressure_State) and the
// RPC-scoped gate built on it.
// ---------------------------------------------------------------------------

// Backpressure is the worker-poller AIMD limiter. It is not the HTTP permit gate.
type Backpressure struct {
	MinLimit       int
	MaxLimit       int
	CurrentLimit   int
	HealthyStreak  int
	RecoveryWindow int
	ObserveOnly    bool
}

// ActivationFloor is Activation_Floor: max(1, capacity/4).
func ActivationFloor(capacity int) int { return max(1, capacity/4) }

// NewBackpressure is Make_Backpressure.
func NewBackpressure(minLimit, maxLimit, recoveryWindow int, observeOnly bool) Backpressure {
	return Backpressure{
		MinLimit:       minLimit,
		MaxLimit:       maxLimit,
		CurrentLimit:   maxLimit,
		RecoveryWindow: recoveryWindow,
		ObserveOnly:    observeOnly,
	}
}

// OnBackpressure is On_Backpressure: shed about ten percent, at least one, never
// below MinLimit. Observe-only never lowers the limit.
func (b Backpressure) OnBackpressure() Backpressure {
	if b.ObserveOnly {
		return b
	}
	reduced := min(b.CurrentLimit-1, (b.CurrentLimit*9+5)/10)
	b.CurrentLimit = max(reduced, b.MinLimit)
	return b
}

// OnHealthy is On_Healthy: every RecoveryWindow healthy calls the limit grows by
// ceil(MaxLimit/4), clamped at MaxLimit.
func (b Backpressure) OnHealthy() Backpressure {
	step := (b.MaxLimit + 3) / 4
	if b.HealthyStreak+1 >= b.RecoveryWindow {
		b.HealthyStreak = 0
		b.CurrentLimit = min(b.CurrentLimit+step, b.MaxLimit)
	} else {
		b.HealthyStreak++
	}
	return b
}

// RPC is RPC_Kind.
type RPC int

// RPC kinds.
const (
	RPCActivate RPC = iota
	RPCComplete
	RPCFail
	RPCThrow
)

// UsesBackpressureGate is Uses_Backpressure_Gate: only activation is gated.
func UsesBackpressureGate(rpc RPC) bool { return rpc == RPCActivate }

// AdmitsRPC is Admits_RPC: activation is admitted while outstanding is below the
// current limit; settling RPCs are always admitted.
func (b Backpressure) AdmitsRPC(rpc RPC, outstanding int) bool {
	if UsesBackpressureGate(rpc) {
		return outstanding < b.CurrentLimit
	}
	return true
}

// ---------------------------------------------------------------------------
// Retry / backoff classification and the per-call Step.
// ---------------------------------------------------------------------------

// IsRetryableStatus is Is_Retryable_Status (0 = transport error).
func IsRetryableStatus(status int) bool {
	return status == 0 || status == 429 || status == 502 || status == 503 || status == 504
}

// IsBackpressureStatus is Is_Backpressure_Status.
func IsBackpressureStatus(status int) bool { return status == 429 || status == 503 }

// IsJobCommandRetryable is Is_Job_Command_Retryable: the command was not applied.
func IsJobCommandRetryable(status int, requestSent bool) bool {
	return status == 429 || status == 503 || (status == 0 && !requestSent)
}

// IsJobCommandOutcomeUnknown is Is_Job_Command_Outcome_Unknown.
func IsJobCommandOutcomeUnknown(status int, requestSent bool) bool {
	return (status == 0 && requestSent) || (status >= 500 && status != 503)
}

// RetryDelay is Retry_Delay_Ms: base doubled per attempt after the first, capped
// at maxDelay. It is unit-agnostic (the traces use milliseconds; the adapter may
// pass any integer unit) and is the ceiling the adapter's jitter draws under.
func RetryDelay(attempt int, base, maxDelay int64) int64 {
	d := base
	for i := 2; i <= attempt; i++ {
		if d > maxDelay/2 {
			return maxDelay
		}
		d *= 2
	}
	return d
}

// CallClass is Call_Class.
type CallClass int

// Call classes.
const (
	Ordinary CallClass = iota
	Job
)

// Command is Retry_Command.
type Command int

// Retry commands.
const (
	CommandComplete Command = iota
	CommandFail
	CommandThrow
)

// Action is Retry_Action.
type Action int

// Retry actions.
const (
	ActionDone Action = iota
	ActionRetry
	ActionGiveUp
)

// Reason is Give_Up_Reason.
type Reason int

// Give-up reasons.
const (
	ReasonNone Reason = iota
	ReasonExhausted
	ReasonOutcomeUnknown
	ReasonNotFound
	ReasonTerminal
)

// StepInput carries every argument of Step.
type StepInput struct {
	Class       CallClass
	Attempt     int // 1-based
	Status      int // 0 = transport error
	RequestSent bool
	MaxAttempts int
	BaseDelay   int64
	MaxDelay    int64
	Command     Command
	Fenced      bool
	SawUnknown  bool
	// WithinCutoff: an unfenced fail/throw after an unknown outcome may be
	// retried (Within_Lease mode, before deadline - leaseMargin). The adapter
	// owns the clock that produces it.
	WithinCutoff bool
}

// Decision is Retry_Decision.
type Decision struct {
	Action      Action
	Reason      Reason
	Delay       int64
	NextAttempt int
}

// MaxAttemptCount is Attempt_Count'Last: the largest retry budget the kernel
// honors. Configuration rejects larger values rather than silently capping.
const MaxAttemptCount = 100

// Step is the per-call retry decision for ordinary calls and job commands.
func Step(in StepInput) Decision {
	retryNow := func() Decision {
		return Decision{Action: ActionRetry, Delay: RetryDelay(in.Attempt, in.BaseDelay, in.MaxDelay), NextAttempt: in.Attempt + 1}
	}
	stop := func(r Reason) Decision { return Decision{Action: ActionGiveUp, Reason: r, NextAttempt: in.Attempt} }
	success := Decision{Action: ActionDone, NextAttempt: in.Attempt}
	canRetry := in.Attempt < in.MaxAttempts && in.Attempt < MaxAttemptCount

	if in.Status >= 200 && in.Status <= 299 {
		return success
	}
	if in.Class == Job {
		unknownNow := in.SawUnknown || IsJobCommandOutcomeUnknown(in.Status, in.RequestSent)
		maySendRetry := in.Command == CommandComplete || in.Fenced || !unknownNow || in.WithinCutoff
		if in.Attempt > 1 && (in.Status == 404 || (in.Status == 409 && in.Fenced)) {
			return success
		}
		switch {
		case (IsJobCommandRetryable(in.Status, in.RequestSent) || IsJobCommandOutcomeUnknown(in.Status, in.RequestSent)) && maySendRetry:
			if canRetry {
				return retryNow()
			}
			if unknownNow {
				return stop(ReasonOutcomeUnknown)
			}
			return stop(ReasonExhausted)
		case in.Status == 404:
			return stop(ReasonNotFound)
		case IsJobCommandOutcomeUnknown(in.Status, in.RequestSent) || (in.SawUnknown && IsJobCommandRetryable(in.Status, in.RequestSent)):
			return stop(ReasonOutcomeUnknown)
		default:
			return stop(ReasonTerminal)
		}
	}
	if IsRetryableStatus(in.Status) {
		if canRetry {
			return retryNow()
		}
		return stop(ReasonExhausted)
	}
	return stop(ReasonTerminal)
}

// ---------------------------------------------------------------------------
// Job lease (Lease_Status).
// ---------------------------------------------------------------------------

// Lease is Lease_Status.
type Lease int

// Lease states.
const (
	LeaseHeld Lease = iota
	LeaseLost
	LeaseSettled
)

// MaySettle is May_Settle: only a held lease may be settled.
func (l Lease) MaySettle() bool { return l == LeaseHeld }

// Settle is Settle: complete/fail/throw settle the job only while the lease is held.
func (l Lease) Settle() (permitted bool, next Lease) {
	if l == LeaseHeld {
		return true, LeaseSettled
	}
	return false, l
}

// Expire is Expire_Lease (held -> lost).
func (l Lease) Expire() Lease {
	if l == LeaseHeld {
		return LeaseLost
	}
	return l
}

// ---------------------------------------------------------------------------
// HTTP permit gate (Http_Gate_State). Independent of the worker slots.
// ---------------------------------------------------------------------------

// Severity is Gate_Severity.
type Severity int

// Gate severities.
const (
	Healthy Severity = iota
	Soft
	Severe
)

const (
	maxSlots      = 10_000        // Slot_Count'Last
	gateMsLast    = 1_000_000_000 // Gate_Ms'Last
	maxGeneration = 1_000_000_000 // Gate_Generation'Last
)

// GateMsLast is the largest nowMs the gate accepts; elapsed time wraps after it.
const GateMsLast = gateMsLast

// Token is Permit_Token.
type Token struct {
	Counted    bool
	Generation int
}

// HTTPGate is Http_Gate_State, with the JS BackpressureManager knobs.
type HTTPGate struct {
	ObserveOnly        bool
	Unlimited          bool
	PermitsMax         int
	InFlight           int
	Carried            int
	Floor              int
	Bootstrap          int
	SoftNum, SoftDen   int
	SevereNum          int
	SevereDen          int
	GrowNum, GrowDen   int
	GrowEnabled        bool
	SevereThreshold    int
	Consecutive        int
	Severity           Severity
	LastEventMs        int
	LastRecoverMs      int
	HealthySinceMs     int
	HasHealthySince    bool
	RecoveryInterval   int
	RecoveryStep       int
	DecayQuietMs       int
	UnlimitedAfterMs   int
	UnlimitedImmediate bool
	Generation         int
}

// NewHTTPGate is Make_Http_Gate with the default (JS) knobs.
func NewHTTPGate(observeOnly bool) HTTPGate {
	return HTTPGate{
		ObserveOnly: observeOnly, Unlimited: true, PermitsMax: 16, Floor: 1, Bootstrap: 16,
		SoftNum: 7, SoftDen: 10, SevereNum: 1, SevereDen: 2, GrowNum: 3, GrowDen: 2,
		GrowEnabled: true, SevereThreshold: 3, RecoveryInterval: 1_000, RecoveryStep: 1,
		DecayQuietMs: 2_000, UnlimitedAfterMs: 30_000,
	}
}

func elapsedMs(now, since int) int {
	if now >= since {
		return now - since
	}
	return now + (gateMsLast - since) + 1
}

// CanAcquire is Can_Acquire.
func (g HTTPGate) CanAcquire() bool {
	if g.ObserveOnly || g.Unlimited {
		return g.InFlight+g.Carried < maxSlots
	}
	return g.InFlight+g.Carried < g.PermitsMax
}

// Acquire is Acquire_Permit. An unlimited acquire is still counted (in Carried).
func (g HTTPGate) Acquire() (acquired bool, tok Token, next HTTPGate) {
	acquired = g.CanAcquire()
	if acquired {
		if g.ObserveOnly || g.Unlimited {
			g.Carried++
		} else {
			g.InFlight++
		}
	}
	return acquired, Token{Counted: acquired, Generation: g.Generation}, g
}

// Release is Release_Permit: it consumes tok (returned uncounted). A token of an
// earlier generation drains Carried only.
func (g HTTPGate) Release(tok Token) (Token, HTTPGate) {
	live := tok.Counted
	tok.Counted = false
	switch {
	case !live:
	case g.Unlimited || tok.Generation != g.Generation:
		if g.Carried > 0 {
			g.Carried--
		}
	case g.InFlight > 0:
		g.InFlight--
	case g.Carried > 0:
		g.Carried--
	}
	return tok, g
}

func scaleDown(permits, num, den int) int {
	raw := (permits*num + den - 1) / den
	return min(max(raw, 1), permits)
}

func scaleUp(permits, num, den int) int {
	raw := (permits*num + den - 1) / den
	return max(min(raw, maxSlots), permits)
}

// OnBackpressure is On_Http_Backpressure.
func (g HTTPGate) OnBackpressure(nowMs int) HTTPGate {
	g.LastEventMs = nowMs
	g.HasHealthySince = false
	g.HealthySinceMs = 0
	g.Consecutive++
	if g.ObserveOnly {
		if g.Consecutive >= g.SevereThreshold {
			g.Severity = Severe
		} else if g.Severity == Healthy {
			g.Severity = Soft
		}
		return g
	}
	if g.Unlimited {
		g.PermitsMax = g.Bootstrap
		g.Unlimited = false
		g.Generation++
	}
	var next int
	if g.Consecutive >= g.SevereThreshold {
		g.Severity = Severe
		next = scaleDown(g.PermitsMax, g.SevereNum, g.SevereDen)
	} else {
		if g.Severity == Healthy {
			g.Severity = Soft
		}
		next = scaleDown(g.PermitsMax, g.SoftNum, g.SoftDen)
	}
	next = max(next, g.Floor)
	if next < g.PermitsMax {
		kept := min(g.InFlight, next)
		g.Carried += g.InFlight - kept
		g.InFlight = kept
		g.PermitsMax = next
	}
	return g
}

// OnHealthy is On_Http_Healthy (Maybe_Recover).
func (g HTTPGate) OnHealthy(nowMs int) HTTPGate {
	if g.ObserveOnly || g.Unlimited {
		return g
	}
	if elapsedMs(nowMs, g.LastRecoverMs) < g.RecoveryInterval {
		return g
	}
	g.LastRecoverMs = nowMs
	if elapsedMs(nowMs, g.LastEventMs) > g.DecayQuietMs {
		switch g.Severity {
		case Severe:
			g.Severity = Soft
		case Soft:
			g.Severity = Healthy
			g.HasHealthySince = true
			g.HealthySinceMs = nowMs
			g.Consecutive = 0
		}
	}
	if g.Severity != Healthy {
		if g.PermitsMax < g.Bootstrap {
			g.PermitsMax = min(g.PermitsMax+g.RecoveryStep, maxSlots, g.Bootstrap)
		}
		return g
	}
	if g.HasHealthySince && g.Generation <= maxGeneration-2 &&
		(g.UnlimitedImmediate || elapsedMs(nowMs, g.HealthySinceMs) >= g.UnlimitedAfterMs) {
		g.Carried += g.InFlight
		g.InFlight = 0
		g.Generation++
		g.Unlimited = true
		return g
	}
	if g.GrowEnabled {
		g.PermitsMax = scaleUp(g.PermitsMax, g.GrowNum, g.GrowDen)
	}
	return g
}

// PermitsMaxOrZero is Gate_Permits_Max: 0 while unlimited.
func (g HTTPGate) PermitsMaxOrZero() int {
	if g.Unlimited {
		return 0
	}
	return g.PermitsMax
}

// Snapshot is Snapshot: in-flight includes carried permits.
func (g HTTPGate) Snapshot() (severity Severity, permitsMax, inFlight, consecutive int) {
	return g.Severity, g.PermitsMaxOrZero(), g.InFlight + g.Carried, g.Consecutive
}

// ---------------------------------------------------------------------------
// Handler settlement (Decide_Handler).
// ---------------------------------------------------------------------------

// Outcome is Handler_Outcome.
type Outcome int

// Handler outcomes.
const (
	Returned Outcome = iota
	Raised
	CommandError
)

// Kind is Settlement_Kind.
type Kind int

// Settlement kinds a handler can return.
const (
	KindComplete Kind = iota
	KindLeave
	KindFail
	KindThrow
)

// HandlerCommand is Handler_Command.
type HandlerCommand int

// Handler commands.
const (
	HandlerNone HandlerCommand = iota
	HandlerComplete
	HandlerFail
	HandlerThrow
)

// HandlerReason is Handler_Reason.
type HandlerReason int

// Handler reasons.
const (
	ReasonApply HandlerReason = iota
	ReasonLeave
	ReasonSkipLedger
	ReasonCommandError
)

// HandlerDecision is Handler_Decision.
type HandlerDecision struct {
	Command    HandlerCommand
	Retries    int
	Reason     HandlerReason
	Suppressed HandlerCommand
}

func failRetries(asked, jobRetries int) int {
	switch {
	case asked >= 0:
		return asked
	case jobRetries > 0:
		return jobRetries - 1
	default:
		return 0
	}
}

// DecideHandler is Decide_Handler. askedRetries < 0 means jobRetries - 1.
func DecideHandler(outcome Outcome, kind Kind, ledgerTerminal bool, jobRetries, askedRetries int) HandlerDecision {
	if ledgerTerminal && !(outcome == Returned && kind == KindLeave) {
		sup := HandlerFail
		if outcome == Returned {
			switch kind {
			case KindComplete:
				sup = HandlerComplete
			case KindThrow:
				sup = HandlerThrow
			}
		}
		return HandlerDecision{Reason: ReasonSkipLedger, Suppressed: sup}
	}
	switch outcome {
	case CommandError:
		return HandlerDecision{Reason: ReasonCommandError}
	case Raised:
		return HandlerDecision{Command: HandlerFail, Retries: failRetries(-1, jobRetries)}
	}
	switch kind {
	case KindLeave:
		return HandlerDecision{Reason: ReasonLeave}
	case KindThrow:
		return HandlerDecision{Command: HandlerThrow}
	case KindFail:
		return HandlerDecision{Command: HandlerFail, Retries: failRetries(askedRetries, jobRetries)}
	default:
		return HandlerDecision{Command: HandlerComplete}
	}
}

// ---------------------------------------------------------------------------
// Job command settlement (Command_Settle / Settle_Step).
// ---------------------------------------------------------------------------

// Phase is Settle_Phase.
type Phase int

// Settle phases.
const (
	Pending Phase = iota
	Sent
	Confirmed
	Rejected
	Unknown
)

// Final reports whether p is a final (absorbing) phase.
func (p Phase) Final() bool { return p >= Confirmed }

// Transport is Settle_Transport.
type Transport int

// Settle transports.
const (
	REST Transport = iota
	Falcon
)

// SettleEvent is Settle_Event.
type SettleEvent int

// Settle events.
const (
	EvSend SettleEvent = iota
	EvAckOk
	EvAckRejected
	EvAckNotApplied
	EvErrorBeforeSend
	EvErrorAfterSend
	EvDuplicateAck
	EvAckForUnknownCommand
	EvFallbackToRest
	EvAbandon
	EvTick
)

// CommandSettle is Command_Settle.
type CommandSettle struct {
	Phase        Phase
	Transport    Transport
	Attempted    bool
	Released     bool
	Completed    bool
	AckTimeoutMs int
}

// SettleOutput is Settle_Output.
type SettleOutput struct {
	ReleaseSlot    bool
	CountCompleted bool
	Ignored        bool
}

// NewCommandSettle is Make_Command_Settle.
func NewCommandSettle(t Transport, ackTimeoutMs int) CommandSettle {
	return CommandSettle{Transport: t, AckTimeoutMs: ackTimeoutMs}
}

// CountsAsCompleted is Counts_As_Completed.
func (c CommandSettle) CountsAsCompleted() bool { return c.Phase == Confirmed }

// MayReleaseSlot is May_Release_Slot.
func (c CommandSettle) MayReleaseSlot() bool { return c.Phase.Final() }

// MaySend is May_Send.
func (c CommandSettle) MaySend() bool { return c.Phase == Pending }

// MayRetry is May_Retry.
func (c CommandSettle) MayRetry() bool { return c.Phase == Pending && c.Attempted }

// Step is Settle_Step. elapsedMs is used by EvTick only.
func (c CommandSettle) Step(ev SettleEvent, elapsedMs int) (SettleOutput, CommandSettle) {
	out := SettleOutput{Ignored: true}
	if c.Phase.Final() {
		return out, c
	}
	finish := func(p Phase) {
		c.Phase, c.Released, c.Completed = p, true, p == Confirmed
		out = SettleOutput{ReleaseSlot: true, CountCompleted: p == Confirmed}
	}
	switch ev {
	case EvSend:
		if c.Phase == Pending {
			c.Phase, out.Ignored = Sent, false
		}
	case EvAckOk:
		if c.Phase == Sent {
			finish(Confirmed)
		}
	case EvAckRejected:
		if c.Phase == Sent {
			finish(Rejected)
		}
	case EvAckNotApplied:
		if c.Phase == Sent {
			c.Phase, c.Attempted, out.Ignored = Pending, true, false
		}
	case EvErrorBeforeSend:
		if c.Phase == Pending {
			c.Attempted, out.Ignored = true, false
		}
	case EvErrorAfterSend:
		if c.Phase == Sent {
			finish(Unknown)
		}
	case EvFallbackToRest:
		if c.Phase == Sent {
			finish(Unknown)
		} else if c.Transport == Falcon {
			c.Transport, out.Ignored = REST, false
		}
	case EvAbandon:
		if c.Phase == Pending {
			finish(Rejected)
		}
	case EvTick:
		if c.Phase == Sent && elapsedMs >= c.AckTimeoutMs {
			finish(Unknown)
		}
	}
	return out, c
}
