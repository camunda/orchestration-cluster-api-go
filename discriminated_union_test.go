package camunda_test

import (
	"encoding/json"
	"strings"
	"testing"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
)

// The spec defaults a runtime instruction's type to TERMINATE_PROCESS_INSTANCE, so an
// instruction without one must keep its fields through a decode and re-encode.
// Decoded through the create request so the test holds whether the instruction is a
// single model or a discriminated union.
func TestRuntimeInstructionWithoutTypeRoundTrips(t *testing.T) {
	var req camundaapi.ProcessInstanceCreationInstructionById
	in := `{"processDefinitionId":"p","runtimeInstructions":[{"afterElementId":"Activity_1"}]}`
	if err := json.Unmarshal([]byte(in), &req); err != nil {
		t.Fatalf("decode: %v", err)
	}
	out, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if !strings.Contains(string(out), `"afterElementId":"Activity_1"`) {
		t.Fatalf("instruction lost in round trip: %s", out)
	}

	for _, instruction := range []string{`{}`, `null`} {
		in = `{"processDefinitionId":"p","runtimeInstructions":[` + instruction + `]}`
		if err := json.Unmarshal([]byte(in), &req); err == nil {
			t.Errorf("%s: decoded an instruction without its required afterElementId", instruction)
		}
	}
}

// A request-only union fails on a tag it cannot dispatch rather than decoding to an
// empty wrapper that MarshalJSON cannot send (#239).
func TestRequestUnionRejectsUnknownOrMissingTag(t *testing.T) {
	unions := []struct {
		tag  string
		zero func() json.Unmarshaler
	}{
		{"outcome", func() json.Unmarshaler { return &camundaapi.ProbeAnswerRequest{} }},
		{"type", func() json.Unmarshaler { return &camundaapi.JobResult{} }},
		{"ancestorScopeType", func() json.Unmarshaler { return &camundaapi.AncestorScopeInstruction{} }},
		{"sourceType", func() json.Unmarshaler { return &camundaapi.SourceElementInstruction{} }},
	}
	for _, u := range unions {
		for _, in := range []string{`null`, `{}`, `{"` + u.tag + `":null}`, `{"` + u.tag + `":"NOT_A_TAG"}`} {
			v := u.zero()
			if err := json.Unmarshal([]byte(in), v); err == nil {
				t.Errorf("%T %s: decoded without error", v, in)
			}
		}
	}
	var a camundaapi.ProbeAnswerRequest
	if err := json.Unmarshal([]byte(`{"outcome":"UNSUPPORTED"}`), &a); err != nil || a.ProbeUnsupportedAnswerRequest == nil {
		t.Fatalf("known tag: err=%v, value=%+v", err, a)
	}
}

// A response union stays lenient: a newer server may send a variant this SDK does
// not know, which must not fail the whole call. The wrapper keeps it raw so the
// caller can tell it apart from an empty result, and re-encodes it unchanged.
func TestResponseUnionKeepsUnknownTagRaw(t *testing.T) {
	in := `{"outcome":"FROM_A_NEWER_SERVER","worker":"w"}`
	var r camundaapi.ProbeResult
	if err := json.Unmarshal([]byte(in), &r); err != nil {
		t.Fatalf("unknown response variant failed to decode: %v", err)
	}
	if r.UnknownVariant == nil || string(*r.UnknownVariant) != in {
		t.Fatalf("unknown variant not kept: %+v", r)
	}
	out, err := json.Marshal(r)
	if err != nil || string(out) != in {
		t.Fatalf("re-encode: %s, %v", out, err)
	}
	// Decoding a known variant over it drops the raw value (#238).
	if err := json.Unmarshal([]byte(`{"outcome":"OK","worker":"w","data":{}}`), &r); err != nil {
		t.Fatalf("known variant failed to decode: %v", err)
	}
	if r.ProbeOkResult == nil || r.UnknownVariant != nil {
		t.Fatalf("known variant not set or stale unknown variant kept: %+v", r)
	}
}

// A response without its tag is malformed, not a newer variant (#239).
func TestResponseUnionRejectsMissingTag(t *testing.T) {
	for _, in := range []string{`{}`, `{"outcome":null}`, `null`} {
		var r camundaapi.ProbeResult
		if err := json.Unmarshal([]byte(in), &r); err == nil {
			t.Errorf("%s: decoded without error to %+v", in, r)
		}
	}
}

// An empty wrapper fails to encode with a clear error, not "unexpected end of
// JSON input" (#239).
func TestEmptyUnionFailsToMarshal(t *testing.T) {
	for _, v := range []any{camundaapi.ProbeResult{}, camundaapi.ProbeAnswerRequest{}} {
		if _, err := json.Marshal(v); err == nil || !strings.Contains(err.Error(), "no oneOf variant is set") {
			t.Errorf("%T: err=%v", v, err)
		}
	}
}
