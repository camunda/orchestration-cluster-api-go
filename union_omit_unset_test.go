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

// Round-trips across union kinds (integer, date-time, enum, string) and ordinary
// fields: unset unions are omitted while populated advanced branches and
// explicit zero values (0, "", false) survive.
func TestUnsetFilterUnionRoundTripAcrossKinds(t *testing.T) {
	cases := []struct{ name, in, want string }{
		{"integer, date-time, enum unset drops filter",
			`{"filter":{"retries":{},"endTime":{},"state":{},"type":{}}}`,
			`{}`},
		{"explicit zero values kept",
			`{"filter":{"retries":0,"type":"","hasFailedWithRetriesLeft":false,"state":{}}}`,
			`{"filter":{"hasFailedWithRetriesLeft":false,"retries":0,"type":""}}`},
		{"populated advanced branches kept",
			`{"filter":{"retries":{"$gt":0},"endTime":{"$lt":"2024-01-01T00:00:00Z"},"state":{"$eq":"CREATED"},"type":{"$like":"a*"},"priority":{}}}`,
			`{"filter":{"endTime":{"$lt":"2024-01-01T00:00:00Z"},"retries":{"$gt":0},"state":{"$eq":"CREATED"},"type":{"$like":"a*"}}}`},
		{"ordinary field alone keeps filter",
			`{"filter":{"hasFailedWithRetriesLeft":true,"retries":{}}}`,
			`{"filter":{"hasFailedWithRetriesLeft":true}}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var q JobSearchQuery
			if err := json.Unmarshal([]byte(c.in), &q); err != nil {
				t.Fatal(err)
			}
			out, err := json.Marshal(q)
			if err != nil {
				t.Fatal(err)
			}
			// Normalise key order via a generic re-encode.
			var got, want any
			_ = json.Unmarshal(out, &got)
			_ = json.Unmarshal([]byte(c.want), &want)
			g, _ := json.Marshal(got)
			w, _ := json.Marshal(want)
			if string(g) != string(w) {
				t.Errorf("marshal = %s, want %s", g, w)
			}
		})
	}
}
