package camunda

import (
	"encoding/json"
	"testing"
)

// An empty filter property (`{}`) decodes to an unset union. Re-encoding it in a
// request must omit the key instead of sending `null`, and a filter whose
// properties are all unset is dropped (orchestration-cluster-api-go#167).
func TestUnsetFilterUnionOmittedOnWire(t *testing.T) {
	t.Run("all properties empty drops filter", func(t *testing.T) {
		in := `{"filter":{"agentDefinitionKey":{},"name":{},"tenantId":{}},"sort":[]}`
		var q AgentDefinitionSearchQuery
		if err := json.Unmarshal([]byte(in), &q); err != nil {
			t.Fatal(err)
		}
		out, err := json.Marshal(q)
		if err != nil {
			t.Fatal(err)
		}
		if string(out) != `{"sort":[]}` {
			t.Errorf("marshal = %s, want {\"sort\":[]}", out)
		}
	})
	t.Run("empty properties omitted, set ones kept", func(t *testing.T) {
		in := `{"filter":{"agentDefinitionKey":{},"name":"x"}}`
		var q AgentDefinitionSearchQuery
		if err := json.Unmarshal([]byte(in), &q); err != nil {
			t.Fatal(err)
		}
		out, err := json.Marshal(q)
		if err != nil {
			t.Fatal(err)
		}
		if string(out) != `{"filter":{"name":"x"}}` {
			t.Errorf("marshal = %s", out)
		}
	})
	t.Run("set-but-empty union field omitted", func(t *testing.T) {
		f := AgentDefinitionFilter{}
		f.SetAgentDefinitionKey(AgentDefinitionKeyFilterProperty{})
		out, err := json.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		if string(out) != `{}` {
			t.Errorf("marshal = %s, want {}", out)
		}
	})
}
