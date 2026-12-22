package camunda_test

import (
	"encoding/json"
	"testing"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
)

// Issue #232: an enum value added by a newer server must not fail decoding.
func TestResponseEnumKeepsUnknownValue(t *testing.T) {
	var s camundaapi.ProcessInstanceStateEnum
	if err := json.Unmarshal([]byte(`"FUTURE_STATE"`), &s); err != nil {
		t.Fatalf("decode unknown enum value: %v", err)
	}
	if s != "FUTURE_STATE" || s.IsValid() {
		t.Fatalf("got %q valid=%v, want kept unknown value", s, s.IsValid())
	}
	if err := json.Unmarshal([]byte(`"ACTIVE"`), &s); err != nil || s != camundaapi.PROCESSINSTANCESTATEENUM_ACTIVE {
		t.Fatalf("known value: %q %v", s, err)
	}
	if err := json.Unmarshal([]byte(`42`), &s); err == nil {
		t.Fatal("non-string must still fail")
	}
}

func TestResponseModelWithUnknownEnumDecodes(t *testing.T) {
	var items []camundaapi.ProcessInstanceStateEnum
	if err := json.Unmarshal([]byte(`["ACTIVE","NEW_ONE"]`), &items); err != nil {
		t.Fatalf("decode: %v", err)
	}
	var n camundaapi.NullableProcessInstanceStateEnum
	if err := json.Unmarshal([]byte(`"NEW_ONE"`), &n); err != nil || *n.Get() != "NEW_ONE" {
		t.Fatalf("nullable decode: %v", err)
	}
}

func TestEnumFromValueStillValidates(t *testing.T) {
	if _, err := camundaapi.NewProcessInstanceStateEnumFromValue("FUTURE_STATE"); err == nil {
		t.Fatal("constructor must reject unknown values")
	}
}

// JSON null must not silently become "" in a bare enum; nullable wrappers still accept it.
func TestResponseEnumRejectsNull(t *testing.T) {
	s := camundaapi.PROCESSINSTANCESTATEENUM_ACTIVE
	if err := json.Unmarshal([]byte(`null`), &s); err == nil {
		t.Fatalf("null must fail for a bare enum, got %q", s)
	}
	var n camundaapi.NullableProcessInstanceStateEnum
	if err := json.Unmarshal([]byte(`null`), &n); err != nil || n.Get() != nil {
		t.Fatalf("nullable null: %v", err)
	}
}

// The hook classifies enums by response reachability: a request-only enum keeps
// strict decoding, and response enums from other models are lenient too.
func TestEnumClassificationByResponseReachability(t *testing.T) {
	var so camundaapi.SortOrderEnum
	if err := json.Unmarshal([]byte(`"SIDEWAYS"`), &so); err == nil {
		t.Fatalf("request-only enum must reject unknown value, got %q", so)
	}
	var r camundaapi.AuditLogResultEnum
	if err := json.Unmarshal([]byte(`"PARTIAL"`), &r); err != nil || r != "PARTIAL" {
		t.Fatalf("response enum must keep unknown value: %q %v", r, err)
	}
}
