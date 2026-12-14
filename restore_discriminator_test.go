package camunda

import (
	"encoding/json"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
)

// The ClusterRestoreOperation discriminator maps several values to one schema
// (UpdateIncarnationNumberOperation, SchemaInitializationOperation and
// UpdateRoutingState all map to ClusterRestoreBrokerOperation). A generated
// union that only recognises one value per schema decodes the others into an
// empty union, dropping the operation. The cases are read from the bundled
// spec, so a value added upstream is covered as soon as the spec is re-bundled.
func TestClusterRestoreOperationDecodesEveryDiscriminatorValue(t *testing.T) {
	schemas := loadBundledSchemas(t)
	union := schemas["ClusterRestoreOperation"]
	disc, _ := union["discriminator"].(map[string]any)
	prop, _ := disc["propertyName"].(string)
	mapping, _ := disc["mapping"].(map[string]any)
	if prop == "" || len(mapping) == 0 {
		t.Fatalf("ClusterRestoreOperation has no discriminator mapping in %s", bundledSpecPath)
	}

	values := make([]string, 0, len(mapping))
	for v := range mapping {
		values = append(values, v)
	}
	sort.Strings(values)

	for _, value := range values {
		ref, _ := mapping[value].(string)
		schemaName := strings.TrimPrefix(ref, "#/components/schemas/")
		t.Run(value, func(t *testing.T) {
			payload := samplePayload(t, schemas, schemaName)
			payload[prop] = value
			raw, err := json.Marshal(payload)
			if err != nil {
				t.Fatalf("marshal sample: %v", err)
			}

			var op camundaapi.ClusterRestoreOperation
			if err := json.Unmarshal(raw, &op); err != nil {
				t.Fatalf("decode %s: %v", raw, err)
			}
			assertRestoreOperation(t, op, schemaName, prop, value)

			resp := []byte(`{"changeId":"7","plannedChanges":[{"physicalTenantId":null,"operations":[` + string(raw) + `]}]}`)
			var cr camundaapi.ClusterRestoreResponse
			if err := json.Unmarshal(resp, &cr); err != nil {
				t.Fatalf("decode ClusterRestoreResponse: %v", err)
			}
			if len(cr.PlannedChanges) != 1 || len(cr.PlannedChanges[0].Operations) != 1 {
				t.Fatalf("ClusterRestoreResponse lost its operation: %+v", cr)
			}
			assertRestoreOperation(t, cr.PlannedChanges[0].Operations[0], schemaName, prop, value)

			out, err := json.Marshal(cr)
			if err != nil {
				t.Fatalf("marshal ClusterRestoreResponse: %v", err)
			}
			if !strings.Contains(string(out), `"`+prop+`":"`+value+`"`) {
				t.Errorf("ClusterRestoreResponse marshalled to %s, want %s %q", out, prop, value)
			}
		})
	}
}

func assertRestoreOperation(t *testing.T, op camundaapi.ClusterRestoreOperation, schemaName, prop, value string) {
	t.Helper()
	inst := op.GetActualInstance()
	if inst == nil {
		t.Fatalf("%s %q decoded into an empty ClusterRestoreOperation", prop, value)
	}
	if got := reflect.TypeOf(inst).Elem().Name(); got != schemaName {
		t.Errorf("%s %q decoded as %s, want %s", prop, value, got, schemaName)
	}
	out, err := json.Marshal(op)
	if err != nil {
		t.Fatalf("marshal ClusterRestoreOperation: %v", err)
	}
	var back map[string]any
	if err := json.Unmarshal(out, &back); err != nil {
		t.Fatalf("re-read %s: %v", out, err)
	}
	if back[prop] != value {
		t.Errorf("marshalled %s, want %s %q", out, prop, value)
	}
}

func loadBundledSchemas(t *testing.T) map[string]map[string]any {
	t.Helper()
	raw, err := os.ReadFile(bundledSpecPath)
	if err != nil {
		t.Fatalf("read bundled spec: %v", err)
	}
	var spec struct {
		Components struct {
			Schemas map[string]map[string]any `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("parse bundled spec: %v", err)
	}
	return spec.Components.Schemas
}

// samplePayload fills every required property of a flat object schema from its
// example, or a zero value of the declared type.
func samplePayload(t *testing.T, schemas map[string]map[string]any, name string) map[string]any {
	t.Helper()
	schema, ok := schemas[name]
	if !ok {
		t.Fatalf("schema %s not found in %s", name, bundledSpecPath)
	}
	props, _ := schema["properties"].(map[string]any)
	required, _ := schema["required"].([]any)
	payload := map[string]any{}
	for _, r := range required {
		field, _ := r.(string)
		p, _ := props[field].(map[string]any)
		if ex, ok := p["example"]; ok {
			payload[field] = ex
			continue
		}
		switch p["type"] {
		case "integer", "number":
			payload[field] = 1
		case "boolean":
			payload[field] = false
		case "array":
			payload[field] = []any{}
		default:
			payload[field] = "x"
		}
	}
	return payload
}
