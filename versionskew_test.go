package camunda_test

import (
	"encoding/json"
	"testing"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
)

// TestActivatedJobDecodesWithoutPhysicalTenantId is a regression guard for
// issue #3. The bundled spec (which tracks camunda `main`) requires
// physicalTenantId, but the pinned integration server (8.10.0-alpha3) does not
// emit it, so the generated strict decoder must tolerate its absence (relaxed by
// the version-skew post-processing hook). Guarding the defect class: a
// spec-required-but-server-omitted field must not break decoding.
//
// The payload is copied verbatim from a live /v2/jobs/activation response, with
// physicalTenantId absent exactly as the server sends it.
func TestActivatedJobDecodesWithMissingVersionSkewFields(t *testing.T) {
	const realResponse = `{
  "jobs": [
    {
      "type": "check-inventory",
      "processDefinitionId": "order-process",
      "processDefinitionVersion": 1,
      "elementId": "CheckInventory",
      "customHeaders": {},
      "worker": "check-inventory-worker",
      "retries": 3,
      "deadline": 1784256664927,
      "variables": {"item": "Widget", "quantity": 3},
      "tenantId": "<default>",
      "jobKey": "2251799813685424",
      "processInstanceKey": "2251799813685417",
      "processDefinitionKey": "2251799813685416",
      "elementInstanceKey": "2251799813685423",
      "kind": "BPMN_ELEMENT",
      "listenerEventType": "UNSPECIFIED",
      "userTask": null,
      "tags": [],
      "rootProcessInstanceKey": "2251799813685417",
      "businessId": null,
      "priority": 0
    }
  ]
}`

	var result camundaapi.JobActivationResult
	if err := json.Unmarshal([]byte(realResponse), &result); err != nil {
		t.Fatalf("a real activate-jobs response must decode despite a missing spec-required field: %v", err)
	}
	jobs := result.GetJobs()
	if len(jobs) != 1 {
		t.Fatalf("expected 1 job, got %d", len(jobs))
	}
	if jobs[0].GetType() != "check-inventory" {
		t.Errorf("job type = %q, want check-inventory", jobs[0].GetType())
	}
	if jobs[0].GetPhysicalTenantId() != "" {
		t.Errorf("omitted physicalTenantId should default to empty, got %q", jobs[0].GetPhysicalTenantId())
	}
}

// TestDeploymentMetadataDecodesWithOnlyProcessDefinition guards the deployment
// response defect class: DeploymentMetadataResult declares processDefinition,
// decisionDefinition, decisionRequirements, form, and resource all required, but
// a deployment populates only the members matching the deployed resource kinds.
// A BPMN-only deployment therefore omits every key except processDefinition, and
// the strict all-required decoder rejected it until hook_05 relaxed the check
// (scoped to this model). The payload mirrors a real /v2/deployments response
// item for a single deployed process.
func TestDeploymentMetadataDecodesWithOnlyProcessDefinition(t *testing.T) {
	const realItem = `{
  "processDefinition": {
    "processDefinitionId": "demo-process",
    "processDefinitionVersion": 1,
    "resourceName": "greet.bpmn",
    "tenantId": "<default>",
    "processDefinitionKey": "2251799813685249"
  }
}`

	var meta camundaapi.DeploymentMetadataResult
	if err := json.Unmarshal([]byte(realItem), &meta); err != nil {
		t.Fatalf("a BPMN-only deployment item must decode despite the other union members being absent: %v", err)
	}
	proc := meta.GetProcessDefinition()
	if got := proc.GetProcessDefinitionId(); got != "demo-process" {
		t.Errorf("processDefinitionId = %q, want demo-process", got)
	}
	if meta.DecisionDefinition.IsSet() {
		t.Error("decisionDefinition should be unset for a BPMN-only deployment")
	}
	if meta.Form.IsSet() {
		t.Error("form should be unset for a BPMN-only deployment")
	}
}

// TestCreateProcessInstanceResultDecodesWithoutBusinessId guards businessId, a
// field required in the bundled spec (which tracks camunda `main`) but observed
// absent from release-server responses during integration testing. Relaxed
// globally by the version-skew hook across the result schemas that declare it.
// The payload mirrors a real /v2/process-instances create response with
// businessId absent.
func TestCreateProcessInstanceResultDecodesWithoutBusinessId(t *testing.T) {
	const realResponse = `{
  "processDefinitionId": "demo-process",
  "processDefinitionVersion": 1,
  "tenantId": "<default>",
  "variables": {"name": "REST"},
  "processDefinitionKey": "2251799813685249",
  "processInstanceKey": "2251799813685260",
  "tags": []
}`

	var result camundaapi.CreateProcessInstanceResult
	if err := json.Unmarshal([]byte(realResponse), &result); err != nil {
		t.Fatalf("a create-process-instance response must decode despite a missing spec-required businessId: %v", err)
	}
	if got := result.GetProcessDefinitionId(); got != "demo-process" {
		t.Errorf("processDefinitionId = %q, want demo-process", got)
	}
	if result.BusinessId.IsSet() {
		t.Error("omitted businessId should be unset")
	}
}

// TestProcessDefinitionResultDecodesWithState guards the opposite skew
// direction: upstream `main` replaced ProcessDefinitionResult.isDeleted (bool)
// with the required state enum (ACTIVE|DELETED), and the strict generated
// decoder rejects any field the bundled spec does not declare — so a server
// running ahead of the bundled spec broke GetProcessDefinition outright
// (`json: unknown field "state"`). The payload mirrors a real
// /v2/process-definitions/{key} response from an 8.10-SNAPSHOT server.
func TestProcessDefinitionResultDecodesWithState(t *testing.T) {
	const realResponse = `{
  "name": "Demo Process",
  "resourceName": "greet.bpmn",
  "version": 1,
  "versionTag": "",
  "processDefinitionId": "demo-process",
  "tenantId": "<default>",
  "processDefinitionKey": "2251799813685330",
  "hasStartForm": false,
  "state": "ACTIVE"
}`

	var result camundaapi.ProcessDefinitionResult
	if err := json.Unmarshal([]byte(realResponse), &result); err != nil {
		t.Fatalf("a process-definition response must decode: %v", err)
	}
	if got := result.GetProcessDefinitionId(); got != "demo-process" {
		t.Errorf("processDefinitionId = %q, want demo-process", got)
	}
	if got := result.GetState(); got != "ACTIVE" {
		t.Errorf("state = %q, want ACTIVE", got)
	}
}

// TestProcessInstanceResultDecodesWithoutSuspendedDate guards suspendedDate, a
// field added in 8.10 and required on ProcessInstanceResult in the bundled spec
// (which tracks camunda `main`) but not emitted by the pinned integration server
// (8.10.0-alpha3). Relaxed by the version-skew hook. The payload mirrors a real
// /v2/process-instances/{key} response with suspendedDate absent.
func TestProcessInstanceResultDecodesWithoutSuspendedDate(t *testing.T) {
	const realResponse = `{
  "processDefinitionId": "demo-process",
  "processDefinitionName": "Demo Process",
  "processDefinitionVersion": 1,
  "processDefinitionVersionTag": null,
  "startDate": "2026-07-24T10:00:00.000Z",
  "endDate": null,
  "state": "ACTIVE",
  "hasIncident": false,
  "tenantId": "<default>",
  "processInstanceKey": "2251799813685340",
  "processDefinitionKey": "2251799813685330",
  "parentProcessInstanceKey": null,
  "parentElementInstanceKey": null,
  "rootProcessInstanceKey": null,
  "tags": []
}`

	var result camundaapi.ProcessInstanceResult
	if err := json.Unmarshal([]byte(realResponse), &result); err != nil {
		t.Fatalf("a process-instance response must decode despite a missing spec-required suspendedDate: %v", err)
	}
	if got := result.GetProcessDefinitionId(); got != "demo-process" {
		t.Errorf("processDefinitionId = %q, want demo-process", got)
	}
	if result.SuspendedDate.IsSet() {
		t.Error("omitted suspendedDate should be unset")
	}
}

// TestVariableResultsDecodeWithoutMetadata guards variable `metadata`: required on
// camunda `main` but not emitted by 8.10.0-alpha3, so GetVariable and non-empty
// SearchVariables failed to decode. Relaxed per model (not globally) because
// `metadata` is genuinely required on cluster-variable and document models.
func TestVariableResultsDecodeWithoutMetadata(t *testing.T) {
	const base = `"name": "orderId", "tenantId": "<default>", "variableKey": "2251799813685300",
  "scopeKey": "2251799813685251", "processInstanceKey": "2251799813685251",
  "rootProcessInstanceKey": "2251799813685251"`

	cases := map[string]struct {
		body string
		into any
	}{
		"VariableResult":       {`{` + base + `, "value": "\"A-1\""}`, &camundaapi.VariableResult{}},
		"VariableSearchResult": {`{` + base + `, "value": "\"A-1\"", "isTruncated": false}`, &camundaapi.VariableSearchResult{}},
		"VariableResultBase":   {`{` + base + `}`, &camundaapi.VariableResultBase{}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if err := json.Unmarshal([]byte(tc.body), tc.into); err != nil {
				t.Fatalf("a variable response must decode without metadata: %v", err)
			}
		})
	}
}

// TestUserTaskResultsDecodeWithoutDisplayName guards user task `displayName`:
// added in 8.11 and required on both user-task result models, but servers
// predating it omit the field, so GetUserTask, SearchUserTasks and the user
// task lookup would fail to decode. Relaxed per model (not globally) because
// `displayName` is genuinely required on the user models. The UserTaskResult
// body also omits `variables` (required on main, absent from older servers).
func TestUserTaskResultsDecodeWithoutDisplayName(t *testing.T) {
	const base = `"userTaskKey": "2251799813685300", "state": "CREATED", "elementId": "review",
  "elementInstanceKey": "2251799813685299", "processInstanceKey": "2251799813685251",
  "rootProcessInstanceKey": "2251799813685251", "processDefinitionId": "order",
  "processDefinitionKey": "2251799813685249", "processDefinitionVersion": 1,
  "tenantId": "<default>", "assignee": null, "candidateGroups": [], "candidateUsers": [],
  "dueDate": null, "followUpDate": null, "formKey": null, "externalFormReference": null,
  "customHeaders": {}, "priority": 50, "tags": [], "creationDate": "2026-12-08T10:00:00.000Z"`

	cases := map[string]struct {
		body string
		into any
	}{
		"UserTaskResult": {
			`{` + base + `, "name": "Review", "completionDate": null, "isSuspended": false, "processName": "Order"}`,
			&camundaapi.UserTaskResult{},
		},
		"UserTaskLookupResult": {`{` + base + `, "variables": {}}`, &camundaapi.UserTaskLookupResult{}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if err := json.Unmarshal([]byte(tc.body), tc.into); err != nil {
				t.Fatalf("a user task response must decode without displayName: %v", err)
			}
		})
	}
}

// Hook 05b relaxes response fields the spec dates after the oldest supported server
// (8.10), with no hand-kept list. These configuration flags arrived in 8.11, so an 8.10
// server omits them; the fields that predate it stay required.
func TestConfigurationResponsesDecodeWithoutFieldsAddedAfter810(t *testing.T) {
	var auth camundaapi.AuthenticationConfigurationResponse
	if err := json.Unmarshal([]byte(`{"canLogout": true, "isLoginDelegated": false}`), &auth); err != nil {
		t.Fatalf("an 8.10 authentication configuration must decode: %v", err)
	}
	var deploy camundaapi.DeploymentConfigurationResponse
	if err := json.Unmarshal([]byte(`{"isMultiTenancyEnabled": false, "maxRequestSize": 4194304}`), &deploy); err != nil {
		t.Fatalf("an 8.10 deployment configuration must decode: %v", err)
	}
	if err := json.Unmarshal([]byte(`{"isLoginDelegated": false}`), &auth); err == nil {
		t.Fatal("canLogout predates 8.10 and must stay required")
	}
}

// Issue #458: a property the spec dates after its operation (x-properties-added-in-version)
// may be missing from an older server's response. It must decode, read as absent rather
// than as an invented zero value, and stay out of the re-encoded JSON.
func TestVersionAddedPropertyAbsentIsDistinguishable(t *testing.T) {
	body := `{"username":"demo","displayName":"Demo","email":null,"authorizedComponents":[],"tenants":[],"groups":[],"roles":[],"salesPlanType":null,"c8Links":{},"canLogout":true}`
	var u camundaapi.CamundaUserResult
	if err := json.Unmarshal([]byte(body), &u); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if u.HasIsAnonymous() {
		t.Fatal("HasIsAnonymous must be false when the server omitted isAnonymous")
	}
	if _, ok := u.GetIsAnonymousOk(); ok {
		t.Fatal("GetIsAnonymousOk must report the omitted isAnonymous as unset")
	}
	out, err := json.Marshal(u)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	_ = json.Unmarshal(out, &m)
	if _, ok := m["isAnonymous"]; ok {
		t.Fatalf("re-encoded response must not invent isAnonymous: %s", out)
	}
	u.SetIsAnonymous(false)
	if !u.HasIsAnonymous() {
		t.Fatal("SetIsAnonymous must mark the property present")
	}

	var sent camundaapi.CamundaUserResult
	if err := json.Unmarshal([]byte(body[:len(body)-1]+`,"isAnonymous":false}`), &sent); err != nil {
		t.Fatal(err)
	}
	if !sent.HasIsAnonymous() {
		t.Fatal("a sent isAnonymous=false must read as present")
	}
	if !camundaapi.NewCamundaUserResultWithDefaults().HasIsAnonymous() {
		t.Fatal("a value built by the caller has every property present")
	}
}

// A required property the spec does not date keeps its presence check.
func TestUndatedRequiredPropertyStillChecked(t *testing.T) {
	var u camundaapi.CamundaUserResult
	err := json.Unmarshal([]byte(`{"isAnonymous":false,"displayName":"Demo","email":null,"authorizedComponents":[],"tenants":[],"groups":[],"roles":[],"salesPlanType":null,"c8Links":{},"canLogout":true}`), &u)
	if err == nil {
		t.Fatal("username is not version-marked and must stay required")
	}
}

// TestToleratedNullableFieldsRoundTripAsOmitted guards that a version-added Nullable
// field an older server omits re-marshals as omitted, not as an explicit null.
func TestToleratedNullableFieldsRoundTripAsOmitted(t *testing.T) {
	var page camundaapi.SearchQueryPageResponse
	if err := json.Unmarshal([]byte(`{"totalItems":0,"hasMoreTotalItems":false}`), &page); err != nil {
		t.Fatalf("decode: %v", err)
	}
	out, err := json.Marshal(page)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	var raw map[string]any
	if err := json.Unmarshal(out, &raw); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"startCursor", "endCursor"} {
		if _, ok := raw[k]; ok {
			t.Errorf("%s re-marshalled although the server omitted it: %s", k, out)
		}
	}
	var again camundaapi.SearchQueryPageResponse
	if err := json.Unmarshal(out, &again); err != nil {
		t.Fatalf("re-decode: %v", err)
	}
	if _, ok := again.GetStartCursorOk(); ok {
		t.Error("startCursor reads as set after a round trip")
	}

	// An explicit null still round-trips as null.
	var explicit camundaapi.SearchQueryPageResponse
	if err := json.Unmarshal([]byte(`{"totalItems":0,"hasMoreTotalItems":false,"startCursor":null,"endCursor":null}`), &explicit); err != nil {
		t.Fatal(err)
	}
	out, _ = json.Marshal(explicit)
	raw = nil
	_ = json.Unmarshal(out, &raw)
	if _, ok := raw["startCursor"]; !ok {
		t.Errorf("explicit null startCursor dropped: %s", out)
	}
}

// A nonzero value written straight to a version-added field after decoding an older
// server's response must read back as present and serialise; the absence bit only
// describes the decoded response.
func TestVersionAddedFieldDirectWriteIsPresent(t *testing.T) {
	var p camundaapi.Partition
	if err := json.Unmarshal([]byte(`{}`), &p); err != nil {
		t.Fatalf("decode: %v", err)
	}
	p.Role = "LEADER"
	if !p.HasRole() {
		t.Fatal("HasRole must report a directly assigned Role")
	}
	if _, ok := p.GetRoleOk(); !ok {
		t.Fatal("GetRoleOk must report a directly assigned Role")
	}
	out, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	_ = json.Unmarshal(out, &m)
	if m["role"] != "LEADER" {
		t.Fatalf("directly assigned role dropped on encode: %s", out)
	}
	if _, ok := m["health"]; ok {
		t.Fatalf("untouched omitted health must stay omitted: %s", out)
	}
}

// A schema reached only through a property or array item of an older schema's allOf
// member keeps its own operation floor: DocumentCreationBatchResponse's arrays exist
// since its operation and stay required.
func TestPropertyReferenceDoesNotLowerVersionFloor(t *testing.T) {
	var r camundaapi.DocumentCreationBatchResponse
	if err := json.Unmarshal([]byte(`{}`), &r); err == nil {
		t.Fatal("an empty upload response must fail the required checks")
	}
}
