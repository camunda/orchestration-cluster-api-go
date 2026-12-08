package contract

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
)

// pinnedAdaCommit is the camunda/orchestration-cluster-api-ada commit the traces
// in testdata/traces were vendored from (see testdata/SOURCE.md).
const pinnedAdaCommit = "d9f9bb04f4169495fab79ff06b3e465b7def2b3b"

type traceFile struct {
	SchemaVersion int         `json:"schemaVersion"`
	Machine       string      `json:"machine"`
	Cases         []traceCase `json:"cases"`
}

type traceCase struct {
	Name    string         `json:"name"`
	Initial map[string]any `json:"initial"`
	Steps   []traceStep    `json:"steps"`
}

type traceStep struct {
	Event  map[string]any `json:"event"`
	Output map[string]any `json:"output"`
	State  map[string]any `json:"state"`
}

// expectedMachines lists every trace file the replay must cover; a new machine
// upstream fails TestTraceCorpusCoverage until it has a replayer here.
var replayers = map[string]func(t *testing.T, c traceCase){
	"slots":        replaySlots,
	"backpressure": replayBackpressure,
	"rpcGate":      replayBackpressure,
	"lease":        replayLease,
	"retry":        replayRetry,
	"httpGate":     replayHTTPGate,
	"handler":      replayHandler,
	"settle":       replaySettle,
}

func loadTraces(t *testing.T) map[string]traceFile {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("testdata", "traces", "*.json"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("no vendored traces (pinned %s): %v", pinnedAdaCommit, err)
	}
	sort.Strings(paths)
	out := map[string]traceFile{}
	for _, p := range paths {
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		var f traceFile
		if err := json.Unmarshal(data, &f); err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		if f.SchemaVersion != 1 {
			t.Fatalf("%s: unsupported schemaVersion %d", p, f.SchemaVersion)
		}
		out[filepath.Base(p)] = f
	}
	return out
}

func TestTraceCorpusCoverage(t *testing.T) {
	files := loadTraces(t)
	for _, want := range []string{"slots.json", "backpressure.json", "lease.json", "rpc_gate.json",
		"retry.json", "http_gate.json", "handler.json", "settle.json"} {
		if _, ok := files[want]; !ok {
			t.Errorf("trace %s missing from testdata/traces", want)
		}
	}
	for name, f := range files {
		if replayers[f.Machine] == nil {
			t.Errorf("%s: no replayer for machine %q", name, f.Machine)
		}
	}
}

// TestGoldenTraces replays every case of every vendored trace file: construct the
// state from initial, apply each event, and assert the output and next state
// match exactly.
func TestGoldenTraces(t *testing.T) {
	for name, f := range loadTraces(t) {
		replay := replayers[f.Machine]
		if replay == nil {
			continue // reported by TestTraceCorpusCoverage
		}
		for _, c := range f.Cases {
			t.Run(name+"/"+c.Name, func(t *testing.T) { replay(t, c) })
		}
	}
}

// --- helpers -------------------------------------------------------------

func num(t *testing.T, m map[string]any, k string) int {
	t.Helper()
	v, ok := m[k].(float64)
	if !ok {
		t.Fatalf("field %q missing or not a number in %v", k, m)
	}
	return int(v)
}

func numOr(m map[string]any, k string, def int) int {
	if v, ok := m[k].(float64); ok {
		return int(v)
	}
	return def
}

func flag(t *testing.T, m map[string]any, k string) bool {
	t.Helper()
	v, ok := m[k].(bool)
	if !ok {
		t.Fatalf("field %q missing or not a bool in %v", k, m)
	}
	return v
}

func flagOr(m map[string]any, k string, def bool) bool {
	if v, ok := m[k].(bool); ok {
		return v
	}
	return def
}

func str(t *testing.T, m map[string]any, k string) string {
	t.Helper()
	v, ok := m[k].(string)
	if !ok {
		t.Fatalf("field %q missing or not a string in %v", k, m)
	}
	return v
}

// normalize turns a Go map into its JSON shape so it compares with decoded JSON.
func normalize(t *testing.T, v any) map[string]any {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]any{}
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func check(t *testing.T, i int, ev map[string]any, what string, got any, want map[string]any) {
	t.Helper()
	g := normalize(t, got)
	if want == nil {
		want = map[string]any{}
	}
	if !reflect.DeepEqual(g, want) {
		t.Fatalf("step %d %v: %s\n got  %v\n want %v", i, ev, what, g, want)
	}
}

func evType(t *testing.T, ev map[string]any) string { return str(t, ev, "type") }

func unknownEvent(t *testing.T, i int, ev map[string]any) {
	t.Helper()
	t.Fatalf("step %d: unknown event %v", i, ev)
}

// --- slots ---------------------------------------------------------------

func slotsJSON(s SlotState) map[string]any {
	return map[string]any{"capacity": s.Capacity, "inFlight": s.InFlight, "stopped": s.Stopped}
}

func replaySlots(t *testing.T, c traceCase) {
	s := NewSlotState(num(t, c.Initial, "capacity"))
	for i, st := range c.Steps {
		var out map[string]any
		switch evType(t, st.Event) {
		case "observe":
			out = map[string]any{"freeSlots": s.FreeSlots(), "isDrained": s.IsDrained()}
		case "requestedBatchSize":
			out = map[string]any{"requestedBatchSize": s.RequestedBatchSize(num(t, st.Event, "permitted"))}
		case "reserve":
			var taken int
			taken, s = s.Reserve(num(t, st.Event, "count"))
			out = map[string]any{"taken": taken}
		case "release":
			var wake bool
			wake, s = s.Release(num(t, st.Event, "count"))
			out = map[string]any{"wakePoller": wake}
		case "markStopped":
			s = s.MarkStopped()
			out = map[string]any{}
		default:
			unknownEvent(t, i, st.Event)
		}
		check(t, i, st.Event, "output", out, st.Output)
		check(t, i, st.Event, "state", slotsJSON(s), st.State)
	}
}

// --- backpressure / rpcGate -----------------------------------------------

func bpJSON(b Backpressure) map[string]any {
	return map[string]any{
		"minLimit": b.MinLimit, "maxLimit": b.MaxLimit, "currentLimit": b.CurrentLimit,
		"healthyStreak": b.HealthyStreak, "recoveryWindow": b.RecoveryWindow, "observeOnly": b.ObserveOnly,
	}
}

var rpcNames = map[string]RPC{"activate": RPCActivate, "complete": RPCComplete, "fail": RPCFail, "throw": RPCThrow}

func replayBackpressure(t *testing.T, c traceCase) {
	b := NewBackpressure(num(t, c.Initial, "minLimit"), num(t, c.Initial, "maxLimit"),
		num(t, c.Initial, "recoveryWindow"), flagOr(c.Initial, "observeOnly", false))
	for i, st := range c.Steps {
		out := map[string]any{}
		switch evType(t, st.Event) {
		case "observe":
		case "backpressure":
			b = b.OnBackpressure()
		case "healthy":
			b = b.OnHealthy()
		case "admits":
			rpc, ok := rpcNames[str(t, st.Event, "rpc")]
			if !ok {
				unknownEvent(t, i, st.Event)
			}
			out = map[string]any{
				"usesBackpressureGate": UsesBackpressureGate(rpc),
				"admitted":             b.AdmitsRPC(rpc, num(t, st.Event, "outstanding")),
			}
		default:
			unknownEvent(t, i, st.Event)
		}
		check(t, i, st.Event, "output", out, st.Output)
		check(t, i, st.Event, "state", bpJSON(b), st.State)
	}
}

// --- lease ---------------------------------------------------------------

var leaseNames = map[Lease]string{LeaseHeld: "held", LeaseLost: "lost", LeaseSettled: "settled"}

func replayLease(t *testing.T, c traceCase) {
	l := LeaseHeld
	for i, st := range c.Steps {
		out := map[string]any{}
		switch evType(t, st.Event) {
		case "observe":
			out["maySettle"] = l.MaySettle()
		case "settle":
			if _, ok := rpcNames[str(t, st.Event, "kind")]; !ok {
				unknownEvent(t, i, st.Event)
			}
			var ok bool
			ok, l = l.Settle()
			out["permitted"] = ok
		case "expire":
			l = l.Expire()
		default:
			unknownEvent(t, i, st.Event)
		}
		check(t, i, st.Event, "output", out, st.Output)
		check(t, i, st.Event, "state", map[string]any{"lease": leaseNames[l]}, st.State)
	}
}

// --- retry ---------------------------------------------------------------

var (
	classNames   = map[string]CallClass{"ordinary": Ordinary, "jobCommand": Job}
	commandNames = map[string]Command{"complete": CommandComplete, "fail": CommandFail, "throw": CommandThrow}
	actionNames  = map[Action]string{ActionDone: "done", ActionRetry: "retry", ActionGiveUp: "giveUp"}
	reasonNames  = map[Reason]string{ReasonNone: "none", ReasonExhausted: "exhausted",
		ReasonOutcomeUnknown: "outcomeUnknown", ReasonNotFound: "notFound", ReasonTerminal: "terminal"}
)

func replayRetry(t *testing.T, c traceCase) {
	for i, st := range c.Steps {
		ev := st.Event
		var out map[string]any
		switch evType(t, ev) {
		case "classifyStatus":
			s := num(t, ev, "status")
			out = map[string]any{"isRetryable": IsRetryableStatus(s), "isBackpressure": IsBackpressureStatus(s)}
		case "classifyJobCommand":
			s, sent := num(t, ev, "status"), flag(t, ev, "requestSent")
			out = map[string]any{"retryable": IsJobCommandRetryable(s, sent), "outcomeUnknown": IsJobCommandOutcomeUnknown(s, sent)}
		case "retryDelay":
			d := RetryDelay(num(t, ev, "attempt"), int64(num(t, c.Initial, "baseMs")), int64(num(t, c.Initial, "maxDelayMs")))
			out = map[string]any{"delayMs": d}
		case "step":
			class, ok := classNames[str(t, c.Initial, "class")]
			cmd, ok2 := commandNames[str(t, ev, "command")]
			if !ok || !ok2 {
				unknownEvent(t, i, ev)
			}
			d := Step(StepInput{
				Class: class, Attempt: num(t, ev, "attempt"), Status: num(t, ev, "status"),
				RequestSent: flag(t, ev, "requestSent"), MaxAttempts: num(t, c.Initial, "maxAttempts"),
				BaseDelay: int64(num(t, c.Initial, "baseMs")), MaxDelay: int64(num(t, c.Initial, "maxDelayMs")),
				Command: cmd, Fenced: flag(t, ev, "fenced"), SawUnknown: flag(t, ev, "sawUnknown"),
				WithinCutoff: flag(t, ev, "withinCutoff"),
			})
			out = map[string]any{"action": actionNames[d.Action], "reason": reasonNames[d.Reason],
				"delayMs": d.Delay, "nextAttempt": d.NextAttempt}
		default:
			unknownEvent(t, i, ev)
		}
		check(t, i, ev, "output", out, st.Output)
		check(t, i, ev, "state", map[string]any{}, st.State)
	}
}

// --- httpGate ------------------------------------------------------------

var severityNames = map[Severity]string{Healthy: "healthy", Soft: "soft", Severe: "severe"}

func gateJSON(g HTTPGate) map[string]any {
	return map[string]any{
		"observeOnly": g.ObserveOnly, "unlimited": g.Unlimited, "permitsMax": g.PermitsMax,
		"inFlight": g.InFlight, "carried": g.Carried, "floor": g.Floor, "bootstrap": g.Bootstrap,
		"severity": severityNames[g.Severity], "consecutive": g.Consecutive,
		"lastEventMs": g.LastEventMs, "lastRecoverMs": g.LastRecoverMs,
		"healthySinceMs": g.HealthySinceMs, "hasHealthySince": g.HasHealthySince,
		"generation": g.Generation,
	}
}

func tokenJSON(tok Token) map[string]any {
	return map[string]any{"counted": tok.Counted, "generation": tok.Generation}
}

func replayHTTPGate(t *testing.T, c traceCase) {
	g := NewHTTPGate(flagOr(c.Initial, "observeOnly", false))
	for i, st := range c.Steps {
		ev := st.Event
		out := map[string]any{}
		switch evType(t, ev) {
		case "observe":
			out = map[string]any{"unlimited": g.Unlimited, "permitsMax": g.PermitsMaxOrZero(), "inFlight": g.InFlight,
				"severity": severityNames[g.Severity], "consecutive": g.Consecutive}
		case "acquire":
			var ok bool
			var tok Token
			ok, tok, g = g.Acquire()
			out = map[string]any{"acquired": ok, "token": tokenJSON(tok)}
		case "release":
			// The event is the token as it was before the call; nothing is
			// reconstructed from earlier steps.
			tok := Token{Counted: flag(t, ev, "counted"), Generation: num(t, ev, "generation")}
			tok, g = g.Release(tok)
			out = map[string]any{"token": tokenJSON(tok)}
		case "backpressure":
			g = g.OnBackpressure(num(t, ev, "nowMs"))
		case "healthy":
			g = g.OnHealthy(num(t, ev, "nowMs"))
		default:
			unknownEvent(t, i, ev)
		}
		want := map[string]any{}
		for k, v := range st.State {
			want[k] = v
		}
		if _, ok := want["generation"]; !ok {
			want["generation"] = float64(0) // optional; absent means 0
		}
		check(t, i, ev, "output", out, st.Output)
		check(t, i, ev, "state", gateJSON(g), want)
	}
}

// --- handler -------------------------------------------------------------

var (
	outcomeNames = map[string]Outcome{"returned": Returned, "raised": Raised, "commandError": CommandError}
	kindNames    = map[string]Kind{"complete": KindComplete, "leave": KindLeave, "fail": KindFail, "throw": KindThrow}
	hcmdNames    = map[HandlerCommand]string{HandlerNone: "none", HandlerComplete: "complete", HandlerFail: "fail", HandlerThrow: "throw"}
	hreasonNames = map[HandlerReason]string{ReasonApply: "apply", ReasonLeave: "leave",
		ReasonSkipLedger: "skipLedger", ReasonCommandError: "commandError"}
)

func replayHandler(t *testing.T, c traceCase) {
	for i, st := range c.Steps {
		ev := st.Event
		if evType(t, ev) != "decide" {
			unknownEvent(t, i, ev)
		}
		o, ok := outcomeNames[str(t, ev, "outcome")]
		k, ok2 := kindNames[str(t, ev, "kind")]
		if !ok || !ok2 {
			unknownEvent(t, i, ev)
		}
		d := DecideHandler(o, k, flag(t, ev, "ledgerTerminal"), num(t, ev, "jobRetries"), numOr(ev, "askedRetries", -1))
		check(t, i, ev, "output", map[string]any{"command": hcmdNames[d.Command], "retries": d.Retries,
			"reason": hreasonNames[d.Reason], "suppressed": hcmdNames[d.Suppressed]}, st.Output)
		check(t, i, ev, "state", map[string]any{}, st.State)
	}
}

// --- settle --------------------------------------------------------------

var (
	settleEvents = map[string]SettleEvent{
		"send": EvSend, "ackOk": EvAckOk, "ackRejected": EvAckRejected, "ackNotApplied": EvAckNotApplied,
		"errorBeforeSend": EvErrorBeforeSend, "errorAfterSend": EvErrorAfterSend, "duplicateAck": EvDuplicateAck,
		"ackForUnknownCommand": EvAckForUnknownCommand, "fallbackToRest": EvFallbackToRest,
		"abandon": EvAbandon, "tick": EvTick,
	}
	transportNames = map[string]Transport{"rest": REST, "falcon": Falcon}
	phaseNames     = map[Phase]string{Pending: "pending", Sent: "sent", Confirmed: "confirmed", Rejected: "rejected", Unknown: "unknown"}
)

func replaySettle(t *testing.T, c traceCase) {
	tr, ok := transportNames[str(t, c.Initial, "transport")]
	if !ok {
		t.Fatalf("unknown transport %v", c.Initial)
	}
	cs := NewCommandSettle(tr, num(t, c.Initial, "ackTimeoutMs"))
	trNames := map[Transport]string{REST: "rest", Falcon: "falcon"}
	for i, st := range c.Steps {
		ev := st.Event
		e, ok := settleEvents[evType(t, ev)]
		if !ok {
			unknownEvent(t, i, ev)
		}
		var o SettleOutput
		o, cs = cs.Step(e, numOr(ev, "elapsedMs", 0))
		check(t, i, ev, "output", map[string]any{
			"releaseSlot": o.ReleaseSlot, "countCompleted": o.CountCompleted, "ignored": o.Ignored,
			"countsAsCompleted": cs.CountsAsCompleted(), "mayReleaseSlot": cs.MayReleaseSlot(),
			"maySend": cs.MaySend(), "mayRetry": cs.MayRetry(),
		}, st.Output)
		check(t, i, ev, "state", map[string]any{"phase": phaseNames[cs.Phase], "transport": trNames[cs.Transport],
			"attempted": cs.Attempted, "released": cs.Released, "completed": cs.Completed}, st.State)
	}
}
