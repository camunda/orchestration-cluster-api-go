package contract

import (
	"encoding/json"
	"testing"
)

// --- falconLink ----------------------------------------------------------

var (
	linkEvents = map[string]LinkEvent{"probeOk": LinkProbeOk, "probeRejected": LinkProbeRejected,
		"probeUnsupported": LinkProbeUnsupported, "linkLost": LinkLinkLost, "reconnectOk": LinkReconnectOk,
		"reconnectFailed": LinkReconnectFailed, "tick": LinkTick}
	linkPhaseNames = map[LinkPhase]string{LinkProbing: "probing", LinkUp: "up", LinkLost: "lost",
		LinkReconnecting: "reconnecting", LinkRestOnly: "restOnly"}
	linkActionNames = map[LinkAction]string{LinkActionNone: "none", LinkActionDial: "dial",
		LinkActionUseFalcon: "useFalcon", LinkActionUseRest: "useRest"}
	frameNames = map[string]FalconFrame{"commandResult": FrameCommandResult, "createResult": FrameCreateResult,
		"activationResponse": FrameActivationResponse, "activationError": FrameActivationError,
		"protocolError": FrameProtocolError}
	signalClassNames = map[SignalClass]string{SignalActivation: "activation", SignalInitiation: "initiation", SignalExempt: "exempt"}
	settleEventNames = map[SettleEvent]string{}
)

func init() {
	for k, v := range settleEvents {
		settleEventNames[v] = k
	}
}

func linkJSON(l FalconLink) map[string]any {
	return map[string]any{"phase": linkPhaseNames[l.Phase], "supported": l.Supported, "failures": l.Failures,
		"backoffMs": l.BackoffMs, "waitMinMs": l.WaitMinMs, "waitMaxMs": l.WaitMaxMs, "sinceMs": l.SinceMs,
		"usesFalcon": l.UsesFalcon()}
}

func replayFalconLink(t *testing.T, c traceCase) {
	in := c.Initial
	l := NewFalconLink(num(t, in, "baseMs"), num(t, in, "capMs"), num(t, in, "maxFailures"),
		num(t, in, "reprobeMs"), num(t, in, "minUpMs"), num(t, in, "nowMs"))
	for i, st := range c.Steps {
		ev := st.Event
		var out map[string]any
		switch typ := evType(t, ev); typ {
		case "mapFrame":
			f, ok := frameNames[str(t, ev, "frame")]
			if !ok {
				unknownEvent(t, i, ev)
			}
			r := MapFrame(f, num(t, ev, "status"))
			var settle any
			if r.HasSettle {
				settle = settleEventNames[r.Settle]
			}
			out = map[string]any{"class": signalClassNames[r.Class], "route": linkRouteNames[RouteOf(r.Class)],
				"hasSettle": r.HasSettle, "settle": settle, "fallback": r.Fallback, "status": r.Status,
				"loseLink": r.LoseLink}
		case "settleOnLinkLoss":
			k, ok := kindNames[str(t, ev, "kind")]
			if !ok {
				unknownEvent(t, i, ev)
			}
			cs := NewCommandSettle(Falcon, 5_000)
			switch str(t, ev, "commandPhase") {
			case "sent":
				_, cs = cs.Step(EvSend, 0)
			case "pending":
			default:
				unknownEvent(t, i, ev)
			}
			var o SettleOutput
			o, cs = cs.SettleOnLinkLoss()
			tr := "rest"
			if cs.Transport == Falcon {
				tr = "falcon"
			}
			out = map[string]any{"phase": phaseNames[cs.Phase], "transport": tr, "releaseSlot": o.ReleaseSlot,
				"countCompleted": o.CountCompleted, "restResendSafe": RestResendSafe(k, flag(t, ev, "hasJobKey"))}
		default:
			e, ok := linkEvents[typ]
			if !ok {
				unknownEvent(t, i, ev)
			}
			var o LinkOutput
			o, l = l.Step(e, num(t, ev, "nowMs"))
			out = map[string]any{"action": linkActionNames[o.Action], "failInFlight": o.FailInFlight,
				"waitMinMs": o.WaitMinMs, "waitMaxMs": o.WaitMaxMs, "logGiveUp": o.LogGiveUp, "ignored": o.Ignored}
		}
		check(t, i, ev, "output", out, st.Output)
		check(t, i, ev, "state", linkJSON(l), st.State)
	}
}

// The falconLink trace names RouteNowhere "nowhere" (the initiation trace
// uses "none").
var linkRouteNames = map[SignalRoute]string{RouteHTTPGate: "httpGate", RouteCaller: "caller", RouteNowhere: "nowhere"}

// --- transportPool -------------------------------------------------------

func poolJSON(p TransportPool) map[string]any {
	ov := map[Overflow]string{OverflowFailFast: "failFast", OverflowBlock: "block"}[p.Overflow]
	return map[string]any{"connections": p.Connections, "streamsPerConnection": p.Streams,
		"wireCapacity": p.WireCapacity(), "cap": p.Cap, "overflow": ov, "maxWaitMs": p.MaxWaitMs,
		"inFlight": p.InFlight, "openConnections": p.Open, "lostConnections": p.Lost,
		"orphanedCalls": p.Orphaned, "idleStreams": p.IdleStreams(), "reconnects": p.Reconnects}
}

func replayTransportPool(t *testing.T, c traceCase) {
	in := c.Initial
	ov, ok := overflowNames[str(t, in, "overflow")]
	if !ok {
		t.Fatalf("unknown overflow %v", in)
	}
	var p TransportPool
	switch str(t, in, "sizing") {
	case "fromCap":
		p = NewTransportPool(num(t, in, "cap"), num(t, in, "streamsPerConnection"), ov, num(t, in, "maxWaitMs"))
	case "boundedToPool":
		p = NewBoundedTransportPool(num(t, in, "connections"), num(t, in, "streamsPerConnection"),
			num(t, in, "cap"), ov, num(t, in, "maxWaitMs"))
	default:
		t.Fatalf("unknown sizing %v", in)
	}
	for i, st := range c.Steps {
		ev := st.Event
		out := map[string]any{}
		switch evType(t, ev) {
		case "acquire":
			var adm Admission
			var nc bool
			adm, nc, p = p.Acquire(num(t, ev, "waitedMs"))
			out = map[string]any{"admission": admissionNames[adm], "newConnection": nc}
		case "release":
			p = p.Release(flag(t, ev, "onClosedConnection"))
		case "connectionClosed":
			p = p.ConnectionClosed(num(t, ev, "callsOnConnection"))
		case "timing":
			tm := SplitTiming(num(t, ev, "admittedAtMs"), num(t, ev, "sentAtMs"), num(t, ev, "respondedAtMs"))
			out = map[string]any{"queuedMs": tm.QueuedMs, "serverMs": tm.ServerMs}
		case "rejectionStep":
			kind, ok := map[string]PoolCallKind{"ordinary": PoolCallOrdinary, "jobCommand": PoolCallJobCommand}[str(t, ev, "kind")]
			if !ok {
				t.Fatalf("step %d: unknown kind %v", i, ev)
			}
			d := PoolRejectionStep(kind, num(t, ev, "attempt"), int64(num(t, ev, "nowMs")), int64(num(t, ev, "deadlineMs")),
				int64(num(t, ev, "baseMs")), int64(num(t, ev, "maxDelayMs")))
			out = map[string]any{"action": actionNames[d.Action], "reason": reasonNames[d.Reason],
				"delayMs": d.Delay, "nextAttempt": d.NextAttempt}
		default:
			unknownEvent(t, i, ev)
		}
		check(t, i, ev, "output", out, st.Output)
		check(t, i, ev, "state", poolJSON(p), st.State)
	}
}

// --- defaults ------------------------------------------------------------

// replayDefaults resolves the case's key with no configuration and at most the
// one env var the case sets, and asserts the value (or that resolution fails).
func replayDefaults(t *testing.T, c traceCase) {
	getenv := func(name string) string {
		if c.Env != nil && name == c.Env["name"] {
			return c.Env["value"]
		}
		return ""
	}
	got, err := ResolveDefault(c.Key, getenv)
	if wantErr, _ := c.Expect["error"].(bool); wantErr {
		if err == nil {
			t.Fatalf("%s: resolved %v, expected an error", c.Key, got)
		}
		return
	}
	if err != nil {
		t.Fatalf("%s: %v", c.Key, err)
	}
	gj, _ := json.Marshal(got)
	wj, _ := json.Marshal(c.Expect["value"])
	if string(gj) != string(wj) {
		t.Fatalf("%s: resolved %s, expected %s", c.Key, gj, wj)
	}
}

// A lease deadline beyond 32-bit int range in nanoseconds (~2.147s) must still
// bound the retry, so the pool-rejection step is not architecture-bounded.
func TestPoolRejectionStepDeadlineBeyondInt32Nanos(t *testing.T) {
	const ms = int64(1_000_000) // nanoseconds per millisecond
	d := PoolRejectionStep(PoolCallJobCommand, 6, 0, 60_000*ms, 100*ms, 5_000*ms)
	if d.Action != ActionRetry {
		t.Fatalf("action = %v, want retry with ~60s of lease left", d.Action)
	}
}
