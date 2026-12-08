package camunda

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// The hand-written job surfaces (a handler's *JobFailure / *BpmnError /
// JobCompletion, and the *ActivatedJob helpers) must be able to set every
// property of the matching spec request schema, on every transport. The
// property lists come from the bundled spec, so a property added to the spec
// later fails these tests until the surfaces support it.
//
// jobLeaseToken is excluded: the runtime injects it from the job.

// runtimeOwned lists the request properties the SDK fills in itself.
var runtimeOwned = map[string]bool{"jobLeaseToken": true}

// specRequestProperties returns the user-settable properties of a schema.
func specRequestProperties(t *testing.T, schema string) []string {
	t.Helper()
	raw, err := os.ReadFile(bundledSpecPath)
	if err != nil {
		t.Fatalf("read bundled spec: %v", err)
	}
	var spec struct {
		Components struct {
			Schemas map[string]struct {
				Properties map[string]json.RawMessage `json:"properties"`
			} `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("parse bundled spec: %v", err)
	}
	s, ok := spec.Components.Schemas[schema]
	if !ok || len(s.Properties) == 0 {
		t.Fatalf("schema %s has no properties in the bundled spec", schema)
	}
	var out []string
	for p := range s.Properties {
		if !runtimeOwned[p] {
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}

// fullJobFailure populates every user-settable JobFailRequest field.
func fullJobFailure() *JobFailure {
	retries := int32(7)
	return &JobFailure{
		Message:      "payment service down",
		Retries:      &retries,
		RetryBackOff: 1500 * time.Millisecond,
		Variables:    map[string]any{"attempt": 2},
	}
}

func fullBpmnError() *BpmnError {
	return &BpmnError{Code: "OUT_OF_STOCK", Message: "no mugs", Variables: map[string]any{"sku": "mug"}}
}

func fullJobCompletion() JobCompletion {
	bid := BusinessId("order-42")
	return JobCompletion{
		Variables:  map[string]any{"ok": true},
		Result:     DenyUserTask("not yet"),
		BusinessID: &bid,
	}
}

// fullHandler returns a handler that, by job type, fails, throws or completes
// the job with every field set.
func fullHandler() JobHandler {
	return CompletionHandler(func(_ context.Context, job *Job) (JobCompletion, error) {
		switch job.Type() {
		case "fail":
			return JobCompletion{}, fullJobFailure()
		case "error":
			return JobCompletion{}, fullBpmnError()
		default:
			return fullJobCompletion(), nil
		}
	})
}

// commandSchemas maps a job command to its spec request schema.
var commandSchemas = map[string]string{
	"failJob":     "JobFailRequest",
	"throwError":  "JobErrorRequest",
	"completeJob": "JobCompletionRequest",
}

// assertCarries checks that body carries every user-settable property of the
// command's schema, except those listed in unsupported.
func assertCarries(t *testing.T, surface, command string, body map[string]any, unsupported ...string) {
	t.Helper()
	skip := map[string]bool{}
	for _, u := range unsupported {
		skip[u] = true
	}
	for _, p := range specRequestProperties(t, commandSchemas[command]) {
		if skip[p] {
			continue
		}
		got, ok := body[p]
		if !ok {
			t.Errorf("%s %s: request lacks %s %q: %v", surface, command, commandSchemas[command], p, body)
			continue
		}
		if want, ok := expectedValues[command][p]; ok && !sameWireValue(got, want) {
			t.Errorf("%s %s: %s = %#v, want %#v", surface, command, p, got, want)
		}
	}
}

// expectedValues are the values the full* fixtures put on the wire, so a
// surface that drops a setting (sending a generated default instead) fails.
var expectedValues = map[string]map[string]any{
	"failJob": {"errorMessage": "payment service down", "retries": float64(7), "retryBackOff": float64(1500),
		"variables": map[string]any{"attempt": float64(2)}},
	"throwError":  {"errorCode": "OUT_OF_STOCK", "errorMessage": "no mugs", "variables": map[string]any{"sku": "mug"}},
	"completeJob": {"variables": map[string]any{"ok": true}, "businessId": "order-42"},
}

// sameWireValue compares a decoded wire value with want, normalizing protobuf
// representations: int64 fields render as JSON strings and gRPC variables are
// a JSON document in a string.
func sameWireValue(got, want any) bool {
	if s, ok := got.(string); ok {
		if _, wantString := want.(string); !wantString {
			var decoded any
			if json.Unmarshal([]byte(s), &decoded) != nil {
				return false
			}
			got = decoded
		}
	}
	return reflect.DeepEqual(got, want)
}

// restRecorder is a REST stub recording each job-command body by command.
func restRecorder(t *testing.T) (*CamundaClient, func() map[string]map[string]any) {
	t.Helper()
	var mu sync.Mutex
	got := map[string]map[string]any{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(b, &body)
		cmd := map[string]string{"failure": "failJob", "error": "throwError", "completion": "completeJob"}[r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]]
		mu.Lock()
		got[cmd] = body
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	c, err := New(WithRestAddress(srv.URL), WithNoAuth(), WithLogLevel(LogOff))
	if err != nil {
		t.Fatal(err)
	}
	return c, func() map[string]map[string]any {
		mu.Lock()
		defer mu.Unlock()
		return got
	}
}

func TestJobSurfacesCarryEverySpecPropertyREST(t *testing.T) {
	for _, debug := range []bool{false, true} {
		name := "light path"
		if debug {
			name = "generated client (Debug)"
		}
		t.Run(name+"/handler", func(t *testing.T) {
			c, got := restRecorder(t)
			c.raw.GetConfig().Debug = debug
			jc := c.resolveJobCommandRetry(nil)
			h := fullHandler()
			for _, typ := range []string{"fail", "error", "complete"} {
				job := &Job{key: "1", jobType: typ, retries: 3, clock: c.clock}
				vars, err := h(context.Background(), job)
				c.restAck(context.Background(), job, vars, err, jc)
			}
			for cmd, body := range got() {
				assertCarries(t, "REST handler", cmd, body)
			}
			if len(got()) != 3 {
				t.Fatalf("recorded %d commands, want 3: %v", len(got()), got())
			}
		})
		t.Run(name+"/helpers", func(t *testing.T) {
			c, got := restRecorder(t)
			c.raw.GetConfig().Debug = debug
			ctx := context.Background()
			if err := c.FailActivatedJob(ctx, &Job{key: "1", retries: 3}, fullJobFailure()); err != nil {
				t.Fatal(err)
			}
			if err := c.ThrowActivatedJobError(ctx, &Job{key: "1"}, fullBpmnError()); err != nil {
				t.Fatal(err)
			}
			if err := c.CompleteActivatedJobWith(ctx, &Job{key: "1"}, fullJobCompletion()); err != nil {
				t.Fatal(err)
			}
			for cmd, body := range got() {
				assertCarries(t, "REST helper", cmd, body)
			}
			if len(got()) != 3 {
				t.Fatalf("recorded %d commands, want 3: %v", len(got()), got())
			}
		})
	}
}

// The handler's values reach the wire unchanged on REST.
func TestJobFailureValuesOnREST(t *testing.T) {
	c, got := restRecorder(t)
	if err := c.FailActivatedJob(context.Background(), &Job{key: "1", retries: 3},
		errors.Join(errors.New("ctx"), fullJobFailure())); err != nil {
		t.Fatal(err)
	}
	body := got()["failJob"]
	if body["retries"] != float64(7) || body["retryBackOff"] != float64(1500) ||
		body["errorMessage"] != "payment service down" || body["variables"].(map[string]any)["attempt"] != float64(2) {
		t.Errorf("failJob body = %v", body)
	}
	// A plain error keeps the old behaviour: retries-1, no back-off.
	if err := c.FailActivatedJob(context.Background(), &Job{key: "1", retries: 3}, errors.New("boom")); err != nil {
		t.Fatal(err)
	}
	body = got()["failJob"]
	if body["retries"] != float64(2) || body["retryBackOff"] != float64(0) || body["errorMessage"] != "boom" {
		t.Errorf("plain failJob body = %v", body)
	}
	if _, ok := body["variables"]; ok {
		t.Errorf("plain failJob sent variables: %v", body)
	}
}

func TestJobSurfacesCarryEverySpecPropertyGRPC(t *testing.T) {
	lis := bufconn.Listen(1024 * 1024)
	fake := &fakeGateway{
		jobs:      []*pb.ActivatedJob{{Key: 1, Type: "fail", Retries: 3}, {Key: 2, Type: "error"}, {Key: 3, Type: "complete"}},
		completes: make(chan *pb.CompleteJobRequest, 1),
		fails:     make(chan *pb.FailJobRequest, 1),
		throws:    make(chan *pb.ThrowErrorRequest, 1),
	}
	srv := grpc.NewServer()
	pb.RegisterGatewayServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	client, err := New(WithNoAuth(), WithLogLevel(LogOff))
	if err != nil {
		t.Fatal(err)
	}
	w := client.NewStreamJobWorker("any", fullHandler(), WithStreamPollInterval(-1), WithStreamMaxConcurrentJobs(3))
	w.dial = bufDial(lis)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = w.Run(ctx) }()

	asMap := func(m proto.Message) map[string]any {
		b, err := protojson.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		var out map[string]any
		_ = json.Unmarshal(b, &out)
		return out
	}
	fail := waitFor(t, fake.fails)
	assertCarries(t, "gRPC stream", "failJob", asMap(fail))
	if fail.Retries != 7 || fail.RetryBackOff != 1500 || fail.Variables != `{"attempt":2}` {
		t.Errorf("FailJobRequest = %v", fail)
	}
	assertCarries(t, "gRPC stream", "throwError", asMap(waitFor(t, fake.throws)))
	complete := waitFor(t, fake.completes)
	assertCarries(t, "gRPC stream", "completeJob", asMap(complete))
	if complete.GetBusinessId() != "order-42" {
		t.Errorf("CompleteJobRequest.businessId = %q", complete.GetBusinessId())
	}
}

func TestJobSurfacesCarryEverySpecPropertyFalcon(t *testing.T) {
	g := newAckGateway(t, 0, func(map[string]any) int { return 204 })
	c, _ := newFalconAckClient(t, g)
	sw := falconAckFixture(t, g, 0)
	jc := c.resolveJobCommandRetry(nil)
	ctx := context.Background()
	noVars := fullJobFailure()
	noVars.Variables = nil
	if err := c.falconAck(ctx, sw, &Job{key: "1", retries: 3}, nil, noVars, jc); err != nil {
		t.Fatal(err)
	}
	if err := c.falconAck(ctx, sw, &Job{key: "2"}, nil, fullBpmnError(), jc); err != nil {
		t.Fatal(err)
	}
	// The command stream cannot carry a job result (see CompletionHandler), so
	// complete with every other field.
	comp := fullJobCompletion()
	if err := c.falconAck(ctx, sw, &Job{key: "3", businessID: comp.BusinessID}, comp.Variables, nil, jc); err != nil {
		t.Fatal(err)
	}
	cmds, _, _ := g.snapshot()
	byType := map[string]map[string]any{}
	for _, f := range cmds {
		byType[f["type"].(string)] = f
	}
	if len(byType) != 3 {
		t.Fatalf("commands = %v", cmds)
	}
	for cmd, f := range byType {
		var unsupported []string
		switch cmd {
		case "completeJob":
			unsupported = []string{"result"}
		case "failJob":
			// The frame has no variables field; a failure with variables
			// goes over REST (TestFalconFailJobWithVariablesUsesRest).
			unsupported = []string{"variables"}
		}
		assertCarries(t, "FALCON", cmd, f, unsupported...)
	}
	if f := byType["failJob"]; f["retries"] != float64(7) || f["retryBackOff"] != float64(1500) {
		t.Errorf("failJob frame = %v", f)
	}
}

// A negative JobFailure.Retries is clamped to 0 on every transport, since all
// of them read it through failRetries.
func TestJobFailureNegativeRetriesClampedToZero(t *testing.T) {
	neg := int32(-3)
	f := &JobFailure{Retries: &neg}
	if got := f.failRetries(&Job{key: "1", retries: 5}); got != 0 {
		t.Fatalf("failRetries(-3) = %d, want 0", got)
	}
}

// A JobFailure whose cause is (or wraps) a BpmnError fails the job; the
// outermost of the two decides on every surface.
func TestHandlerBpmnErrorOutermostDecides(t *testing.T) {
	bpmn := fullBpmnError()
	cases := map[string]struct {
		err   error
		throw bool
	}{
		"bpmn":                            {bpmn, true},
		"wrapped bpmn":                    {fmt.Errorf("x: %w", bpmn), true},
		"failure with bpmn cause":         {&JobFailure{Cause: bpmn}, false},
		"wrapped failure with bpmn cause": {fmt.Errorf("x: %w", &JobFailure{Cause: fmt.Errorf("y: %w", bpmn)}), false},
		"joined failure first":            {errors.Join(&JobFailure{}, bpmn), false},
		"joined bpmn first":               {errors.Join(bpmn, &JobFailure{}), true},
		"plain":                           {errors.New("boom"), false},
	}
	for name, tc := range cases {
		if got := handlerBpmnError(tc.err) != nil; got != tc.throw {
			t.Errorf("%s: throw = %v, want %v", name, got, tc.throw)
		}
	}
}

func TestJobFailureWithBpmnCauseFailsOnREST(t *testing.T) {
	c, got := restRecorder(t)
	jc := c.resolveJobCommandRetry(nil)
	f := fullJobFailure()
	f.Cause = fullBpmnError()
	c.restAck(context.Background(), &Job{key: "1", retries: 3, clock: c.clock}, nil, f, jc)
	if _, ok := got()["failJob"]; !ok || len(got()) != 1 {
		t.Fatalf("commands = %v, want only failJob", got())
	}
	assertCarries(t, "REST handler", "failJob", got()["failJob"])
}

func TestJobFailureWithBpmnCauseFailsOnFalcon(t *testing.T) {
	g := newAckGateway(t, 0, func(map[string]any) int { return 204 })
	c, _ := newFalconAckClient(t, g)
	sw := falconAckFixture(t, g, 0)
	f := fullJobFailure()
	f.Variables = nil // a failure with variables goes over REST
	f.Cause = fullBpmnError()
	if err := c.falconAck(context.Background(), sw, &Job{key: "1", retries: 3}, nil, f, c.resolveJobCommandRetry(nil)); err != nil {
		t.Fatal(err)
	}
	cmds, _, _ := g.snapshot()
	if len(cmds) != 1 || cmds[0]["type"] != "failJob" {
		t.Fatalf("commands = %v, want one failJob", cmds)
	}
}

// A present-but-empty business id reaches the FALCON gateway, so it can reject
// the completion instead of completing without the id.
func TestFalconSendsPresentEmptyBusinessID(t *testing.T) {
	g := newAckGateway(t, 0, func(map[string]any) int { return 204 })
	c, _ := newFalconAckClient(t, g)
	sw := falconAckFixture(t, g, 0)
	empty := BusinessId("")
	if err := c.falconAck(context.Background(), sw, &Job{key: "1", businessID: &empty}, nil, nil, c.resolveJobCommandRetry(nil)); err != nil {
		t.Fatal(err)
	}
	cmds, _, _ := g.snapshot()
	if len(cmds) != 1 {
		t.Fatalf("commands = %v", cmds)
	}
	if v, ok := cmds[0]["businessId"]; !ok || v != "" {
		t.Errorf("completeJob frame = %v, want businessId \"\"", cmds[0])
	}
}

// CompleteActivatedJobWith must not write to the shared *Job, so concurrent
// calls cannot mix each other's result or business id.
func TestCompleteActivatedJobWithDoesNotMutateJob(t *testing.T) {
	c, _ := restRecorder(t)
	job := &Job{key: "1"}
	if err := c.CompleteActivatedJobWith(context.Background(), job, fullJobCompletion()); err != nil {
		t.Fatal(err)
	}
	if job.result != nil || job.businessID != nil {
		t.Errorf("job mutated: result=%v businessID=%v", job.result, job.businessID)
	}
}

// The FALCON failJob frame has no variables field
// (https://github.com/nanobpm/nano-bpm/issues/2614), so a JobFailure with
// variables is sent over REST with every field instead of a frame that would
// drop them.
func TestFalconFailJobWithVariablesUsesRest(t *testing.T) {
	g := newAckGateway(t, 0, func(map[string]any) int { return 204 })
	c, _ := newFalconAckClient(t, g)
	sw := falconAckFixture(t, g, 0)
	jc := c.resolveJobCommandRetry(nil)
	if err := c.falconAck(context.Background(), sw, &Job{key: "1", retries: 3}, nil, fullJobFailure(), jc); err != nil {
		t.Fatal(err)
	}
	cmds, _, _ := g.snapshot()
	if len(cmds) != 0 {
		t.Errorf("FALCON commands = %v, want none", cmds)
	}
	g.mu.Lock()
	body := g.restFails["1"]
	g.mu.Unlock()
	if body == nil {
		t.Fatal("no REST failJob sent")
	}
	assertCarries(t, "FALCON REST fallback", "failJob", body)
	if body["retries"] != float64(7) || body["retryBackOff"] != float64(1500) {
		t.Errorf("REST failJob body = %v", body)
	}
}

// A 500 leaves the outcome unknown. The contract kernel's Step retries a fenced
// command after an unknown outcome (the server rejects a stale lease token, so
// the resend cannot act on a re-activated job), up to the attempt limit.
func TestFalconFailJobRestUnknownOutcomeFencedRetried(t *testing.T) {
	g := newAckGateway(t, 0, func(map[string]any) int { return 204 })
	g.restStatus = 500
	c, _ := newFalconAckClient(t, g)
	sw := falconAckFixture(t, g, 0)
	jc := c.resolveJobCommandRetry(nil)
	job := &Job{key: "1", retries: 3, leaseToken: "lease"}
	if err := c.falconAck(context.Background(), sw, job, nil, fullJobFailure(), jc); err == nil {
		t.Error("want error")
	}
	g.mu.Lock()
	n := g.restFailN
	g.mu.Unlock()
	if n < 2 {
		t.Errorf("REST failJob sent %d times, want a retry", n)
	}
}

// The REST fallback uses the REST job-command policy: a permanent HTTP
// rejection is sent once, never retried as an unknown command-stream outcome,
// even for a leased job. A 500 is not a rejection: see
// TestFalconFailJobRestUnknownOutcomeFencedRetried.
func TestFalconFailJobWithVariablesRestRejectionNotRetried(t *testing.T) {
	for _, status := range []int{400, 404, 409} {
		g := newAckGateway(t, 0, func(map[string]any) int { return 204 })
		g.restStatus = status
		c, _ := newFalconAckClient(t, g)
		sw := falconAckFixture(t, g, 0)
		jc := c.resolveJobCommandRetry(nil)
		job := &Job{key: "1", retries: 3, leaseToken: "lease"}
		if err := c.falconAck(context.Background(), sw, job, nil, fullJobFailure(), jc); err == nil {
			t.Errorf("status %d: want error", status)
		}
		g.mu.Lock()
		n := g.restFailN
		g.mu.Unlock()
		if n != 1 {
			t.Errorf("status %d: REST failJob sent %d times, want 1", status, n)
		}
	}
}
