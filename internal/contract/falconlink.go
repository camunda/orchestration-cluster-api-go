package contract

// ---------------------------------------------------------------------------
// Falcon adapter kernel (falconLink): Map_Frame, Settle_On_Link_Loss,
// Rest_Resend_Safe, Falcon_Link_State / Link_Step.
//
// How Falcon's own events become kernel events. Sockets, frames, clocks and
// random draws stay in the adapter; the kernel decides.
// ---------------------------------------------------------------------------

// Falcon link defaults (Default_Link_*).
const (
	DefaultLinkBaseMs      = 250
	DefaultLinkCapMs       = 30_000
	DefaultLinkMaxFailures = 6
	DefaultLinkReprobeMs   = 30_000
	DefaultLinkMinUpMs     = 5_000
)

// FalconFrame is Falcon_Frame.
type FalconFrame int

// Falcon frames.
const (
	FrameCommandResult FalconFrame = iota
	FrameCreateResult
	FrameActivationResponse
	FrameActivationError
	FrameProtocolError
)

// FrameRoute is Frame_Route: where a frame goes. Settle is meaningful only
// when HasSettle.
type FrameRoute struct {
	Class     SignalClass
	HasSettle bool
	Settle    SettleEvent
	Fallback  bool
	Status    int
	LoseLink  bool
}

// MapFrame is Map_Frame. A command result settles (429/503: not applied, then
// fall back to REST; other 4xx: rejected; anything not 2xx/4xx: unknown) and
// never reaches the HTTP gate; activation frames reach the gate like REST
// (a pushed job as a 200); create results go to the caller; a protocol error
// loses the link.
func MapFrame(frame FalconFrame, status int) FrameRoute {
	switch frame {
	case FrameCommandResult:
		r := FrameRoute{Class: SignalExempt, HasSettle: true, Status: status}
		switch {
		case status >= 200 && status <= 299:
			r.Settle = EvAckOk
		case IsBackpressureStatus(status):
			r.Settle, r.Fallback = EvAckNotApplied, true
		case status >= 400 && status <= 499:
			r.Settle = EvAckRejected
		default:
			r.Settle = EvErrorAfterSend
		}
		return r
	case FrameCreateResult:
		return FrameRoute{Class: SignalInitiation, Settle: EvTick, Status: status}
	case FrameActivationResponse:
		return FrameRoute{Class: SignalActivation, Settle: EvTick, Status: 200}
	case FrameActivationError:
		return FrameRoute{Class: SignalActivation, Settle: EvTick, Status: status}
	default:
		return FrameRoute{Class: SignalExempt, Settle: EvTick, Status: status, LoseLink: true}
	}
}

// SettleOnLinkLoss is Settle_On_Link_Loss: a command sent on a lost link
// becomes Unknown (never completed, slot released once); one not yet sent
// stays Pending and moves to REST.
func (c CommandSettle) SettleOnLinkLoss() (SettleOutput, CommandSettle) {
	return c.Step(EvFallbackToRest, 0)
}

// RestResendSafe is Rest_Resend_Safe: a port MAY send a fresh REST command for
// an Unknown one only for complete/fail with a job key.
func RestResendSafe(kind Kind, hasJobKey bool) bool {
	return hasJobKey && (kind == KindComplete || kind == KindFail)
}

// LinkPhase is Link_Phase.
type LinkPhase int

// Link phases.
const (
	LinkProbing LinkPhase = iota
	LinkUp
	LinkLost
	LinkReconnecting
	LinkRestOnly
)

// LinkEvent is Link_Event.
type LinkEvent int

// Link events.
const (
	LinkProbeOk LinkEvent = iota
	LinkProbeRejected
	LinkProbeUnsupported
	LinkLinkLost
	LinkReconnectOk
	LinkReconnectFailed
	LinkTick
)

// LinkAction is Link_Action.
type LinkAction int

// Link actions.
const (
	LinkActionNone LinkAction = iota
	LinkActionDial
	LinkActionUseFalcon
	LinkActionUseRest
)

// FalconLink is Falcon_Link_State.
type FalconLink struct {
	Phase       LinkPhase
	BaseMs      int
	CapMs       int
	MaxFailures int
	ReprobeMs   int
	MinUpMs     int
	Supported   bool
	Failures    int
	BackoffMs   int
	WaitMinMs   int
	WaitMaxMs   int
	SinceMs     int
}

// LinkOutput is Link_Output.
type LinkOutput struct {
	Action       LinkAction
	FailInFlight bool
	WaitMinMs    int
	WaitMaxMs    int
	LogGiveUp    bool
	Ignored      bool
}

// NewFalconLink is Make_Falcon_Link.
func NewFalconLink(baseMs, capMs, maxFailures, reprobeMs, minUpMs, nowMs int) FalconLink {
	return FalconLink{Phase: LinkProbing, BaseMs: baseMs, CapMs: capMs, MaxFailures: maxFailures,
		ReprobeMs: reprobeMs, MinUpMs: minUpMs, Supported: true, SinceMs: nowMs}
}

// NewDefaultFalconLink is Make_Falcon_Link with every default.
func NewDefaultFalconLink() FalconLink {
	return NewFalconLink(DefaultLinkBaseMs, DefaultLinkCapMs, DefaultLinkMaxFailures,
		DefaultLinkReprobeMs, DefaultLinkMinUpMs, 0)
}

// nextBackoff is Next_Link_Backoff: Base, doubling up to Cap.
func (l FalconLink) nextBackoff() int {
	switch {
	case l.BackoffMs == 0:
		return l.BaseMs
	case l.BackoffMs > l.CapMs/2:
		return l.CapMs
	}
	return 2 * l.BackoffMs
}

// UsesFalcon is Uses_Falcon.
func (l FalconLink) UsesFalcon() bool { return l.Phase == LinkUp }

// Step is Link_Step.
func (l FalconLink) Step(ev LinkEvent, nowMs int) (LinkOutput, FalconLink) {
	elapsed := elapsedMs(nowMs, l.SinceMs)
	out := LinkOutput{}
	changed := true
	lose := func() {
		next := l.nextBackoff()
		l.Phase, l.BackoffMs, l.WaitMinMs, l.WaitMaxMs, l.SinceMs = LinkLost, next, JitterMin(next), next, nowMs
	}
	restOnly := func(supported bool) {
		w := 0
		if supported {
			w = l.ReprobeMs
		}
		l.Phase, l.Supported, l.Failures, l.BackoffMs = LinkRestOnly, supported, 0, 0
		l.WaitMinMs, l.WaitMaxMs, l.SinceMs = w, w, nowMs
		out.Action = LinkActionUseRest
	}
	switch l.Phase {
	case LinkProbing:
		switch ev {
		case LinkProbeOk:
			l.Phase, l.WaitMinMs, l.WaitMaxMs, l.SinceMs = LinkUp, 0, 0, nowMs
			out.Action = LinkActionUseFalcon
		case LinkProbeRejected, LinkProbeUnsupported:
			restOnly(ev == LinkProbeRejected)
		default:
			changed = false
		}
	case LinkUp:
		switch {
		case ev == LinkLinkLost:
			lose()
			out.FailInFlight = true
		case ev == LinkTick && elapsed >= l.MinUpMs:
			l.Failures, l.BackoffMs = 0, 0
		default:
			changed = false
		}
	case LinkLost:
		if ev == LinkTick && elapsed >= l.WaitMinMs {
			l.Phase, l.WaitMinMs, l.WaitMaxMs, l.SinceMs = LinkReconnecting, 0, 0, nowMs
			out.Action = LinkActionDial
		} else {
			changed = false
		}
	case LinkReconnecting:
		switch ev {
		case LinkReconnectOk:
			l.Phase, l.SinceMs = LinkUp, nowMs
			out.Action = LinkActionUseFalcon
		case LinkReconnectFailed:
			if l.Failures+1 >= l.MaxFailures {
				restOnly(l.Supported)
				out.LogGiveUp = true
			} else {
				l.Failures++
				lose()
			}
		default:
			changed = false
		}
	case LinkRestOnly:
		if ev == LinkTick && l.Supported && l.ReprobeMs > 0 && elapsed >= l.ReprobeMs {
			l.Phase, l.WaitMinMs, l.WaitMaxMs, l.SinceMs = LinkProbing, 0, 0, nowMs
			out.Action = LinkActionDial
		} else {
			changed = false
		}
	}
	out.WaitMinMs, out.WaitMaxMs, out.Ignored = l.WaitMinMs, l.WaitMaxMs, !changed
	return out, l
}
