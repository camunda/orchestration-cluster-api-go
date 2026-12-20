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

// IsNotAppliedStatus is Is_Not_Applied_Status: 429 and 503 were rejected, so a
// resend is safe.
func IsNotAppliedStatus(status int) bool { return status == 429 || status == 503 }

// IsOutcomeUnknownStatus is Is_Outcome_Unknown_Status: a 5xx other than 503 may
// have been applied.
func IsOutcomeUnknownStatus(status int) bool { return status >= 500 && status != 503 }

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
	// NonIdempotent is the negation of Step's Idempotent argument (default
	// true there), so the zero value keeps the idempotent behavior. A
	// non-idempotent ordinary call (e.g. a create) is resent only when it was
	// not applied, or, with RetryUnknownOutcome, after an unknown outcome.
	NonIdempotent       bool
	RetryUnknownOutcome bool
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
	if in.NonIdempotent {
		unknownNow := in.SawUnknown || IsJobCommandOutcomeUnknown(in.Status, in.RequestSent)
		switch {
		case IsJobCommandRetryable(in.Status, in.RequestSent) ||
			(in.RetryUnknownOutcome && IsRetryableStatus(in.Status) && IsJobCommandOutcomeUnknown(in.Status, in.RequestSent)):
			if canRetry {
				return retryNow()
			}
			if unknownNow {
				return stop(ReasonOutcomeUnknown)
			}
			return stop(ReasonExhausted)
		case unknownNow:
			// A later rejection does not show the earlier unknown attempt
			// was not applied.
			return stop(ReasonOutcomeUnknown)
		}
		return stop(ReasonTerminal)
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
	// The outcome window judged at each recovery check (Window_Backpressure,
	// Window_Healthy) and the time of the last outcome, for the idle reset.
	WindowBackpressure int
	WindowHealthy      int
	LastOutcomeMs      int
	HasLastOutcome     bool
}

// Outcome-window constants (Min_Ratio_Samples, Low_Ratio_Percent,
// Window_Idle_Reset_Ms, Window_Count'Last).
const (
	minRatioSamples   = 10
	lowRatioPercent   = 10
	windowIdleResetMs = 10_000
	windowCountLast   = 1_000_000
)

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

// countOutcome is Count_Outcome: when either counter is full, both are halved
// first so the judged ratio is preserved.
func (g *HTTPGate) countOutcome(isBackpressure bool) {
	if g.WindowBackpressure == windowCountLast || g.WindowHealthy == windowCountLast {
		g.WindowBackpressure /= 2
		g.WindowHealthy /= 2
	}
	if isBackpressure {
		g.WindowBackpressure++
	} else {
		g.WindowHealthy++
	}
}

func (g *HTTPGate) clearHealthySince() {
	g.HasHealthySince = false
	g.HealthySinceMs = 0
}

// judgeWindow is Judge_Window: it judges the window ending now and resets it
// when sampled.
func (g *HTTPGate) judgeWindow() (sampled, low bool) {
	bp := g.WindowBackpressure
	total := bp + g.WindowHealthy
	sampled = total >= minRatioSamples
	if sampled {
		g.WindowBackpressure = 0
		g.WindowHealthy = 0
	}
	return sampled, sampled && bp*100 < total*lowRatioPercent
}

// beginOutcome is Begin_Outcome: it stamps an outcome and drops a carried
// window after an idle gap.
func (g *HTTPGate) beginOutcome(nowMs int) {
	if g.HasLastOutcome && elapsedMs(nowMs, g.LastOutcomeMs) > windowIdleResetMs {
		if g.WindowBackpressure > 0 {
			g.clearHealthySince()
		}
		g.WindowBackpressure = 0
		g.WindowHealthy = 0
	}
	g.LastOutcomeMs = nowMs
	g.HasLastOutcome = true
}

// judgeUnlimitedWindow is Judge_Unlimited_Window: while unlimited with a
// sustained-health clock, once per RecoveryInterval a sampled window that is
// not low-ratio clears the clock.
func (g *HTTPGate) judgeUnlimitedWindow(nowMs int) {
	if g.ObserveOnly || !g.Unlimited || !g.HasHealthySince {
		return
	}
	if elapsedMs(nowMs, g.LastRecoverMs) < g.RecoveryInterval {
		return
	}
	g.LastRecoverMs = nowMs
	if sampled, low := g.judgeWindow(); sampled && !low {
		g.clearHealthySince()
	}
}

// OnBackpressure is On_Http_Backpressure.
func (g HTTPGate) OnBackpressure(nowMs int) HTTPGate {
	// A signal after a long silence while unlimited is a fresh episode.
	if g.Unlimited && g.HasHealthySince && elapsedMs(nowMs, g.LastEventMs) >= g.UnlimitedAfterMs {
		g.clearHealthySince()
	}
	g.beginOutcome(nowMs)
	g.LastEventMs = nowMs
	g.Consecutive++
	g.countOutcome(true)
	g.judgeUnlimitedWindow(nowMs)
	if g.Consecutive > 1 || g.Consecutive >= g.SevereThreshold {
		g.clearHealthySince()
	}
	if !g.ObserveOnly && g.Unlimited && !g.HasHealthySince {
		g.PermitsMax = g.Bootstrap
		g.Unlimited = false
		g.Generation++
		g.WindowBackpressure = 0
		g.WindowHealthy = 0
	}
	var next int
	if g.Consecutive >= g.SevereThreshold {
		g.Severity = Severe
		if g.ObserveOnly || g.Unlimited {
			return g
		}
		next = scaleDown(g.PermitsMax, g.SevereNum, g.SevereDen)
	} else {
		// A trickle signal while the sustained-health clock runs is judged
		// by the window ratio: no Soft, no shrink.
		if g.Severity == Healthy && !g.HasHealthySince {
			g.Severity = Soft
		}
		if g.ObserveOnly || g.Unlimited || g.Severity == Healthy || g.HasHealthySince {
			return g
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

// growLow is the low-ratio growth: at least RecoveryStep, or the multiplier.
func (g HTTPGate) growLow() int {
	grown := min(g.PermitsMax+g.RecoveryStep, maxSlots)
	if g.GrowEnabled {
		grown = max(grown, scaleUp(g.PermitsMax, g.GrowNum, g.GrowDen))
	}
	return grown
}

// maybeRecover is Maybe_Recover.
func (g HTTPGate) maybeRecover(nowMs int) HTTPGate {
	if g.ObserveOnly || g.Unlimited {
		return g
	}
	if elapsedMs(nowMs, g.LastRecoverMs) < g.RecoveryInterval {
		return g
	}
	g.LastRecoverMs = nowMs
	sampled, low := g.judgeWindow()
	worsening := sampled && !low
	if worsening {
		g.clearHealthySince()
		if g.Severity == Healthy {
			g.Severity = Soft
		}
	}
	quiet := elapsedMs(nowMs, g.LastEventMs) > g.DecayQuietMs && g.WindowBackpressure == 0
	if (quiet || low) && !worsening {
		switch g.Severity {
		case Severe:
			g.Severity = Soft
		case Soft:
			g.Severity = Healthy
		}
		if g.Severity == Healthy {
			g.Consecutive = 0
			if !g.HasHealthySince {
				g.HasHealthySince = true
				g.HealthySinceMs = nowMs
			}
		}
	}
	if g.Severity == Healthy {
		if g.WindowBackpressure > 0 {
			return g
		}
		if g.HasHealthySince && g.Generation <= maxGeneration-2 &&
			(g.UnlimitedImmediate || elapsedMs(nowMs, g.HealthySinceMs) >= g.UnlimitedAfterMs) {
			g.Carried += g.InFlight
			g.InFlight = 0
			g.Generation++
			g.Unlimited = true
			g.WindowBackpressure = 0
			g.WindowHealthy = 0
			return g
		}
		if low {
			g.PermitsMax = g.growLow()
		} else if g.GrowEnabled {
			g.PermitsMax = scaleUp(g.PermitsMax, g.GrowNum, g.GrowDen)
		}
		return g
	}
	if low {
		g.PermitsMax = g.growLow()
		return g
	}
	if g.PermitsMax < g.Bootstrap {
		g.PermitsMax = min(g.PermitsMax+g.RecoveryStep, maxSlots, g.Bootstrap)
	}
	return g
}

// OnHealthy is On_Http_Healthy.
func (g HTTPGate) OnHealthy(nowMs int) HTTPGate {
	g.beginOutcome(nowMs)
	// A success breaks the run: Consecutive counts back-to-back signals.
	g.Consecutive = 0
	if !g.Unlimited || g.HasHealthySince {
		g.countOutcome(false)
	}
	g.judgeUnlimitedWindow(nowMs)
	return g.maybeRecover(nowMs)
}

// AtFloor is At_Floor: capped at the floor.
func (g HTTPGate) AtFloor() bool { return !g.Unlimited && g.PermitsMax == g.Floor }

// Floor backoff defaults (Default_Floor_Backoff_Base_Ms / _Cap_Ms).
const (
	DefaultFloorBackoffBaseMs = 25
	DefaultFloorBackoffCapMs  = 2_000
)

// FloorBackoff is Gate_Floor_Backoff: the jittered range [minMs, maxMs] to wait
// before a call while the gate is at its floor and has seen backpressure;
// zero otherwise.
func (g HTTPGate) FloorBackoff(baseMs, capMs int) (minMs, maxMs int) {
	if g.AtFloor() && g.Consecutive > 0 {
		d := int(RetryDelay(min(g.Consecutive, MaxAttemptCount), int64(baseMs), int64(capMs)))
		return JitterMin(d), d
	}
	return 0, 0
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
	if ledgerTerminal && (outcome != Returned || kind != KindLeave) {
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

// ---------------------------------------------------------------------------
// Activation poll pacing (Poll_State / Poll_Step).
// ---------------------------------------------------------------------------

// Poll defaults (Default_Poll_Error_Base_Ms / _Cap_Ms) and Error_Streak'Last.
const (
	DefaultPollErrorBaseMs = 2_000
	DefaultPollErrorCapMs  = 60_000
	maxErrorStreak         = 100

	// DefaultPollIntervalMs is Default_Poll_Interval_Ms (decision
	// activate.empty-pacing): the empty-poll wait and the floor of every wait.
	DefaultPollIntervalMs = 100
	// DefaultBackpressureBaseMs is Default_Backpressure_Base_Ms (decision
	// activate.backpressure-pacing): the first backpressure ceiling. The HTTP
	// gate limits concurrency; this independent backoff limits the rate of
	// rejected activations, even for a single outstanding request.
	DefaultBackpressureBaseMs = 500
	// MinBackpressureHoldMs is Min_Backpressure_Hold_Ms: every backpressure
	// wait is floored at max(pollInterval, this), so a zero poll interval
	// never re-activates at response speed against a busy broker.
	MinBackpressureHoldMs = DefaultPollIntervalMs
)

// JitterMin is Jitter_Min: equal jitter, half fixed and half random; never zero
// for a positive d.
func JitterMin(d int) int { return d - d/2 }

func floored(d, floor int) int { return max(d, floor) }

// NextPressureBackoff is Next_Pressure_Backoff: min(DefaultBackpressureBaseMs,
// capMs) on the first rejection since the last success (previous == 0), then
// doubling up to capMs.
func NextPressureBackoff(previous, capMs int) int {
	switch {
	case previous == 0:
		return min(DefaultBackpressureBaseMs, capMs)
	case previous > capMs/2:
		return capMs
	default:
		return 2 * previous
	}
}

// PressureFloor is Pressure_Floor: max(MinBackpressureHoldMs, pollInterval).
func PressureFloor(intervalMs int) int { return floored(MinBackpressureHoldMs, intervalMs) }

// ActivateErrorClass is Activate_Error_Class.
type ActivateErrorClass int

// Activation error classes.
const (
	ErrTransient ActivateErrorClass = iota
	ErrAuth
	ErrBackpressure
)

// ClassifyActivateError is Classify_Activate_Error: 401/403 are auth errors;
// 429, or a 503 whose problem title is RESOURCE_EXHAUSTED (resourceExhausted,
// decided by the adapter from the response body), is backpressure; everything
// else (status 0, other 5xx, other 4xx) is transient.
func ClassifyActivateError(status int, resourceExhausted bool) ActivateErrorClass {
	switch {
	case status == 401 || status == 403:
		return ErrAuth
	case status == 429 || (status == 503 && resourceExhausted):
		return ErrBackpressure
	}
	return ErrTransient
}

// Pacing is Poll_Pacing.
type Pacing int

// Poll pacings.
const (
	PacingImmediate Pacing = iota
	PacingEmpty
	PacingError
	PacingAuthHold
	PacingBackpressureHold
)

// PollEvent is Poll_Event_Kind.
type PollEvent int

// Poll events.
const (
	PollTick PollEvent = iota
	PollActivateOk
	PollActivateError
)

// PollState is Poll_State.
type PollState struct {
	ErrorBaseMs    int
	ErrorCapMs     int
	PollIntervalMs int
	Streak         int
	BackoffMs      int
	// PressureBackoffMs is the un-jittered backpressure ceiling: zero until
	// the first rejection since the last successful activation.
	PressureBackoffMs int
	Pacing            Pacing
	WaitMinMs         int
	WaitMaxMs         int
}

// PollOutput is Poll_Output: the next activation waits a uniform draw in
// [MinMs, MaxMs]; Ready reports it may go now.
type PollOutput struct {
	MinMs  int
	MaxMs  int
	Pacing Pacing
	Ready  bool
}

// NewPoll is Make_Poll (Make_Poll's default interval is DefaultPollIntervalMs).
// pollIntervalMs paces empty polls and floors every wait.
func NewPoll(pollIntervalMs, errorBaseMs, errorCapMs int) PollState {
	return PollState{ErrorBaseMs: errorBaseMs, ErrorCapMs: errorCapMs, PollIntervalMs: pollIntervalMs}
}

// ShouldRepoll is Should_Repoll: running, and at least ActivationFloor slots free.
func (s SlotState) ShouldRepoll() bool {
	return !s.Stopped && s.FreeSlots() >= ActivationFloor(s.Capacity)
}

// Step is Poll_Step. nJobs is used by PollActivateOk, class by
// PollActivateError, elapsedMs (since the wait began) by PollTick.
func (p PollState) Step(ev PollEvent, nJobs int, class ActivateErrorClass, elapsedMs int) (PollOutput, PollState) {
	floor := p.PollIntervalMs
	switch ev {
	case PollTick:
		return PollOutput{MinMs: p.WaitMinMs, MaxMs: p.WaitMaxMs, Pacing: p.Pacing, Ready: elapsedMs >= p.WaitMinMs}, p
	case PollActivateOk:
		p.Streak, p.BackoffMs, p.PressureBackoffMs = 0, 0, 0
		if nJobs == 0 {
			p.Pacing, p.WaitMinMs, p.WaitMaxMs = PacingEmpty, floor, floor
		} else {
			// A full batch re-polls at once; the interval paces empty polls only.
			p.Pacing, p.WaitMinMs, p.WaitMaxMs = PacingImmediate, 0, 0
		}
	case PollActivateError:
		if class == ErrAuth {
			p.Pacing, p.WaitMinMs, p.WaitMaxMs = PacingAuthHold, floor, floor
			break
		}
		if class == ErrBackpressure {
			// An independent backoff: the transient streak is neither
			// advanced nor reset, and only success resets this clock.
			next := NextPressureBackoff(p.PressureBackoffMs, p.ErrorCapMs)
			pf := PressureFloor(floor)
			p.PressureBackoffMs = next
			p.Pacing = PacingBackpressureHold
			p.WaitMinMs = floored(JitterMin(next), pf)
			p.WaitMaxMs = floored(next, pf)
			break
		}
		var next int
		switch {
		case p.Streak == 0:
			next = p.ErrorBaseMs
		case p.BackoffMs > p.ErrorCapMs/2:
			next = p.ErrorCapMs
		default:
			next = 2 * p.BackoffMs
		}
		if p.Streak < maxErrorStreak {
			p.Streak++
		}
		p.BackoffMs = next
		p.Pacing = PacingError
		p.WaitMinMs = floored(JitterMin(next), floor)
		p.WaitMaxMs = floored(next, floor)
	}
	return PollOutput{MinMs: p.WaitMinMs, MaxMs: p.WaitMaxMs, Pacing: p.Pacing, Ready: p.WaitMinMs == 0}, p
}

// ---------------------------------------------------------------------------
// Client-scoped auth backoff (Auth_Backoff_State / Auth_Step).
// ---------------------------------------------------------------------------

// Auth backoff defaults (Default_Auth_Base_Ms / _Cap_Ms).
const (
	DefaultAuthBaseMs = 2_000
	DefaultAuthCapMs  = 60_000
)

// AuthEvent is Auth_Event_Kind.
type AuthEvent int

// Auth events.
const (
	AuthRejected AuthEvent = iota
	AuthRequestOk
	AuthTransientError
	AuthProbe
	AuthTick
)

// AuthBackoff is Auth_Backoff_State.
type AuthBackoff struct {
	BaseMs        int
	CapMs         int
	ReminderMs    int
	IsRejected    bool
	Streak        int
	WindowMs      int
	WindowStartMs int
	ProbeTaken    bool
	LastLogMs     int
}

// AuthOutput is Auth_Output.
type AuthOutput struct {
	ProbeAllowed bool
	LogRejected  bool
	LogRecovered bool
	LogReminder  bool
	WaitMs       int
}

// NewAuthBackoff is Make_Auth_Backoff. reminderMs 0 disables reminders.
func NewAuthBackoff(baseMs, capMs, reminderMs int) AuthBackoff {
	return AuthBackoff{BaseMs: baseMs, CapMs: capMs, ReminderMs: reminderMs}
}

// Step is Auth_Step.
func (a AuthBackoff) Step(ev AuthEvent, nowMs int) (AuthOutput, AuthBackoff) {
	was := a.IsRejected
	out := AuthOutput{ProbeAllowed: true}
	switch ev {
	case AuthRejected:
		if !a.IsRejected {
			a = AuthBackoff{BaseMs: a.BaseMs, CapMs: a.CapMs, ReminderMs: a.ReminderMs,
				IsRejected: true, Streak: 1, WindowMs: a.BaseMs, WindowStartMs: nowMs,
				ProbeTaken: true, LastLogMs: nowMs}
		} else {
			if a.WindowMs > a.CapMs/2 {
				a.WindowMs = a.CapMs
			} else {
				a.WindowMs *= 2
			}
			if a.Streak < maxErrorStreak {
				a.Streak++
			}
			a.WindowStartMs = nowMs
			a.ProbeTaken = true
		}
	case AuthRequestOk:
		lastLog := a.LastLogMs
		if was {
			lastLog = nowMs
		}
		a = AuthBackoff{BaseMs: a.BaseMs, CapMs: a.CapMs, ReminderMs: a.ReminderMs, LastLogMs: lastLog}
	case AuthTransientError:
	case AuthProbe:
		if a.IsRejected {
			if !a.ProbeTaken || elapsedMs(nowMs, a.WindowStartMs) >= a.WindowMs {
				a.WindowStartMs = nowMs
				a.ProbeTaken = true
			} else {
				out.ProbeAllowed = false
			}
		}
	case AuthTick:
		if a.IsRejected && a.ReminderMs > 0 && elapsedMs(nowMs, a.LastLogMs) >= a.ReminderMs {
			a.LastLogMs = nowMs
			out.LogReminder = true
		}
	}
	if ev != AuthProbe {
		out.ProbeAllowed = !a.IsRejected
	}
	out.LogRejected = a.IsRejected && !was
	out.LogRecovered = was && !a.IsRejected
	if a.IsRejected {
		if e := elapsedMs(nowMs, a.WindowStartMs); e < a.WindowMs {
			out.WaitMs = a.WindowMs - e
		}
	}
	return out, a
}

// ---------------------------------------------------------------------------
// Call-class routing and the initiation limiter.
// ---------------------------------------------------------------------------

// SignalClass is Signal_Class.
type SignalClass int

// Signal classes.
const (
	SignalActivation SignalClass = iota
	SignalInitiation
	SignalExempt
)

// SignalRoute is Signal_Route.
type SignalRoute int

// Signal routes.
const (
	RouteHTTPGate SignalRoute = iota
	RouteCaller
	RouteNowhere
)

// RouteOf is Route_Of.
func RouteOf(c SignalClass) SignalRoute {
	switch c {
	case SignalActivation:
		return RouteHTTPGate
	case SignalInitiation:
		return RouteCaller
	default:
		return RouteNowhere
	}
}

// RouteOutcome is Route_Outcome: only activation outcomes change the gate.
func (g HTTPGate) RouteOutcome(c SignalClass, status, nowMs int) HTTPGate {
	if c != SignalActivation {
		return g
	}
	switch {
	case status >= 200 && status <= 299:
		return g.OnHealthy(nowMs)
	case IsBackpressureStatus(status):
		return g.OnBackpressure(nowMs)
	}
	return g
}

// Overflow is Initiation_Overflow.
type Overflow int

// Initiation overflow policies.
const (
	OverflowFailFast Overflow = iota
	OverflowBlock
)

// Admission is Initiation_Admission.
type Admission int

// Initiation admissions.
const (
	Admitted Admission = iota
	AdmissionWait
	AdmissionRejected
)

// DefaultInitiationCap is Default_Initiation_Cap.
const DefaultInitiationCap = 256

// InitiationLimiter is Initiation_Limiter_State.
type InitiationLimiter struct {
	Enabled   bool
	Cap       int
	Overflow  Overflow
	MaxWaitMs int
	InFlight  int
}

// NewDisabledInitiationLimiter is Make_Initiation_Limiter without arguments.
func NewDisabledInitiationLimiter() InitiationLimiter {
	return InitiationLimiter{Cap: DefaultInitiationCap}
}

// NewInitiationLimiter is Make_Initiation_Limiter (enabled).
func NewInitiationLimiter(capacity int, overflow Overflow, maxWaitMs int) InitiationLimiter {
	return InitiationLimiter{Enabled: true, Cap: max(capacity, 1), Overflow: overflow, MaxWaitMs: maxWaitMs}
}

// Acquire is Initiation_Acquire. waitedMs is how long the caller has waited.
func (l InitiationLimiter) Acquire(waitedMs int) (Admission, InitiationLimiter) {
	switch {
	case !l.Enabled:
		return Admitted, l
	case l.Overflow == OverflowBlock && waitedMs > 0 && waitedMs >= l.MaxWaitMs:
		// The deadline expired while waiting: never admit late.
		return AdmissionRejected, l
	case l.InFlight < l.Cap:
		l.InFlight++
		return Admitted, l
	case l.Overflow == OverflowBlock && waitedMs < l.MaxWaitMs:
		return AdmissionWait, l
	}
	return AdmissionRejected, l
}

// Release is Initiation_Release (clamps at zero).
func (l InitiationLimiter) Release() InitiationLimiter {
	if l.InFlight > 0 {
		l.InFlight--
	}
	return l
}

// InitiationStepInput carries the arguments of Initiation_Step.
type InitiationStepInput struct {
	Attempt             int
	Status              int
	RequestSent         bool
	MaxAttempts         int
	BaseDelay           int64
	MaxDelay            int64
	SawUnknown          bool
	Idempotent          bool
	RetryUnknownOutcome bool
	RetryBackpressure   bool
}

// InitiationStep is Initiation_Step: 429/503 give up at once unless
// RetryBackpressure; otherwise the ordinary Step (not idempotent by default).
func InitiationStep(in InitiationStepInput) Decision {
	if IsBackpressureStatus(in.Status) && !in.RetryBackpressure {
		r := ReasonTerminal
		if in.SawUnknown {
			r = ReasonOutcomeUnknown
		}
		return Decision{Action: ActionGiveUp, Reason: r, NextAttempt: in.Attempt}
	}
	return Step(StepInput{
		Class: Ordinary, Attempt: in.Attempt, Status: in.Status, RequestSent: in.RequestSent,
		MaxAttempts: in.MaxAttempts, BaseDelay: in.BaseDelay, MaxDelay: in.MaxDelay,
		SawUnknown: in.SawUnknown, NonIdempotent: !in.Idempotent, RetryUnknownOutcome: in.RetryUnknownOutcome,
	})
}
