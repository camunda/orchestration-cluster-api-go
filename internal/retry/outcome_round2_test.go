package retry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// productionIsJobCommand mirrors the SDK's predicate (client.go isJobCommand):
// POST to .../jobs/{key}/{completion|failure|error}.
func productionIsJobCommand(req *http.Request) bool {
	if req.Method != http.MethodPost {
		return false
	}
	segs := strings.Split(strings.TrimSuffix(req.URL.Path, "/"), "/")
	n := len(segs)
	if n < 3 || segs[n-3] != "jobs" {
		return false
	}
	switch segs[n-1] {
	case "completion", "failure", "error":
		return true
	}
	return false
}

// A redirect hop that changes the method (303: POST to GET) or leaves the
// job-command path still belongs to the original command: its unknown
// outcome is recorded against the original job and kind.
func TestRedirectHopOffJobCommandPathIsTraced(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		target string
	}{
		{"303 POST to GET", http.StatusSeeOther, "/v2/jobs/5/completion-moved"},
		{"307 to other path", http.StatusTemporaryRedirect, "/elsewhere"},
		{"303 same path", http.StatusSeeOther, "/v2/jobs/5/completion"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasPrefix(r.URL.Path, "/a/") {
					w.Header().Set("Location", tc.target)
					w.WriteHeader(tc.status)
					return
				}
				w.WriteHeader(http.StatusGatewayTimeout)
			}))
			defer srv.Close()
			trace := &CommandTrace{Scope: 9}
			ctx := WithCommandTrace(context.Background(), trace)
			hc := &http.Client{Transport: &TraceTransport{Base: http.DefaultTransport, IsJobCommand: productionIsJobCommand, Scope: 9}}
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/a/v2/jobs/5/completion", strings.NewReader(`{}`))
			resp, err := hc.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			finish(resp)
			got, ok := trace.PossiblyApplied("5")
			if !ok || got.Outcome() != OutcomeUnknown || got.Kind != "completion" {
				t.Fatalf("possibly applied = %v %+v, want the completion with unknown outcome", ok, got)
			}
			if trace.Seal("5") {
				t.Fatal("worker allowed a follow-up after an unknown redirected command")
			}
		})
	}
}

// A command for another lease token of the job is another activation's: it
// neither blocks this activation's acknowledgement nor counts as applied for
// it. An unfenced command cannot be told apart, so it still does.
func TestSealAndPossiblyAppliedArePerActivation(t *testing.T) {
	trace := &CommandTrace{Scope: 1}
	trace.record(TracedCommand{JobKey: "7", Kind: "completion", scope: 1, token: "A", Failed: true, Result: JobCommandResult{Unknown: true}})
	if _, ok := trace.PossiblyAppliedActivation("7", "B"); ok {
		t.Fatal("token A's unknown command counted for token B")
	}
	if !trace.SealActivation("7", "B") {
		t.Fatal("token A's command suppressed token B's acknowledgement")
	}
	if _, ok := trace.PossiblyAppliedActivation("7", "A"); !ok {
		t.Fatal("token A's own command not seen")
	}
	// Sealing B does not seal A's other activations, but does seal B.
	if err := trace.begin(reservation{scope: 1, jobKey: "7", token: "B"}); err == nil {
		t.Fatal("sealed activation B accepted a command")
	}
	if err := trace.begin(reservation{scope: 1, jobKey: "7", token: "C"}); err != nil {
		t.Fatalf("sealing B blocked token C: %v", err)
	}

	unfenced := &CommandTrace{Scope: 1}
	unfenced.record(TracedCommand{JobKey: "7", Kind: "failure", scope: 1, Failed: true, Result: JobCommandResult{Unknown: true}})
	if _, ok := unfenced.PossiblyAppliedActivation("7", "B"); !ok {
		t.Fatal("unfenced unknown command ignored for a fenced activation")
	}
	if unfenced.SealActivation("7", "B") {
		t.Fatal("unfenced unknown command did not suppress the acknowledgement")
	}

	inflight := &CommandTrace{Scope: 1}
	if err := inflight.begin(reservation{scope: 1, jobKey: "7", token: "A"}); err != nil {
		t.Fatal(err)
	}
	if !inflight.SealActivation("7", "B") {
		t.Fatal("token A in flight suppressed token B's acknowledgement")
	}
	if inflight.SealActivation("7", "A") {
		t.Fatal("token A in flight did not suppress its own acknowledgement")
	}
}

// Every independent unknown command is claimable once, even when a later
// command for the job (another token) succeeded or was already logged.
func TestClaimUnloggedUnknownDrainsAll(t *testing.T) {
	trace := &CommandTrace{}
	trace.record(TracedCommand{JobKey: "7", Kind: "failure", token: "A", Failed: true, Result: JobCommandResult{Unknown: true}})
	trace.record(TracedCommand{JobKey: "7", Kind: "error", token: "C", Failed: true, Result: JobCommandResult{Unknown: true}})
	trace.record(TracedCommand{JobKey: "7", Kind: "completion", token: "B"}) // success
	claimed := map[string]bool{}
	for {
		tc, ok := trace.ClaimUnloggedUnknown("7")
		if !ok {
			break
		}
		if claimed[tc.Kind] {
			t.Fatalf("%s claimed twice", tc.Kind)
		}
		claimed[tc.Kind] = true
	}
	if !claimed["failure"] || !claimed["error"] || len(claimed) != 2 {
		t.Fatalf("claimed %v, want failure and error", claimed)
	}
}

// A scoped policy applies only to commands sent through its own client.
func TestScopedPolicyNotInheritedByOtherClient(t *testing.T) {
	p := JobCommandPolicy{JobKey: "7", Scope: 1}
	mk := func(inv *invocation) *http.Request {
		ctx := context.Background()
		if inv != nil {
			inv.active.Store(true)
			ctx = context.WithValue(ctx, invocationKey{}, inv)
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://x/v2/jobs/7/failure", nil)
		return req
	}
	if !p.appliesTo(mk(&invocation{res: reservation{scope: 1}}), "7") {
		t.Fatal("policy not applied on its own client")
	}
	if p.appliesTo(mk(&invocation{res: reservation{scope: 2}}), "7") {
		t.Fatal("client 2 inherited client 1's policy")
	}
	if p.appliesTo(mk(nil), "7") {
		t.Fatal("policy applied with no known sending client")
	}
}
