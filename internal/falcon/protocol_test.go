package falcon

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

// fixedRandom draws the same value every time.
type fixedRandom float64

func (f fixedRandom) Float64() float64 { return float64(f) }

func TestPickEndpointMapsTheDrawOntoTheDirectory(t *testing.T) {
	eps := []string{"ws://a/falcon", "ws://b/falcon", "ws://c/falcon"}
	for _, tc := range []struct {
		u     float64
		avoid string
		want  string
	}{
		{0, "", "ws://a/falcon"},
		{0.34, "", "ws://b/falcon"},
		{0.999, "", "ws://c/falcon"},
		// The drawn node failed last time: take the next one round the ring.
		{0.5, "ws://b/falcon", "ws://c/falcon"},
		{0.9, "ws://c/falcon", "ws://a/falcon"},
	} {
		if got := pickEndpoint(eps, tc.avoid, tc.u); got != tc.want {
			t.Errorf("pickEndpoint(u=%v, avoid=%q) = %q, want %q", tc.u, tc.avoid, got, tc.want)
		}
	}
	// A single-element directory always returns its only entry, even if avoided.
	one := []string{"ws://solo/falcon"}
	if got := pickEndpoint(one, "ws://solo/falcon", 0.5); got != "ws://solo/falcon" {
		t.Fatalf("single-node directory should return its only entry, got %q", got)
	}
}

// The supervisor dials the endpoint the dialer's source selects. With one dead
// and one live node, the draw alone decides whether the first dial succeeds.
func TestTheFirstDialGoesWhereTheDialersSourcePoints(t *testing.T) {
	live, d := startFalconServer(t, func(ctx context.Context, c *websocket.Conn) {
		_ = writeJSON(ctx, c, map[string]any{"type": "welcome", "submissionCredits": 1, "heartbeatMs": 15000})
		<-ctx.Done()
	})
	eps := []string{"ws://127.0.0.1:1/falcon", live[0]}

	d.Random = fixedRandom(0.9)
	p, err := StartProducer(eps, d, contract.NewDefaultFalconLink())
	if err != nil {
		t.Fatalf("a draw selecting the live node should connect: %v", err)
	}
	p.Close()

	d.Random = fixedRandom(0.1)
	if p, err := StartProducer(eps, d, contract.NewDefaultFalconLink()); err == nil {
		p.Close()
		t.Fatal("a draw selecting the dead node should fail the first dial")
	}
}

func TestLinkIdleScalesWithHeartbeat(t *testing.T) {
	if got := linkIdle(15_000); got != 45_000*time.Millisecond {
		t.Errorf("linkIdle(15000) = %v, want 45s", got)
	}
	if got := linkIdle(0); got != time.Duration(defaultHeartbeatMs*idleHeartbeatMult)*time.Millisecond {
		t.Errorf("linkIdle(0) should fall back to the default cadence, got %v", got)
	}
}

// falconServerHandler runs server-side against one accepted command-stream socket.
type falconServerHandler func(ctx context.Context, c *websocket.Conn)

// startFalconServer starts an in-process WebSocket gateway speaking the FALCON
// protocol and returns a one-endpoint directory plus a Dialer wired to it.
func startFalconServer(t *testing.T, handler falconServerHandler) ([]string, *Dialer) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		handler(r.Context(), c)
	}))
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	return []string{"ws://" + u.Host + "/falcon"}, &Dialer{HTTPClient: srv.Client(), Random: fixedRandom(0)}
}

func writeJSON(ctx context.Context, c *websocket.Conn, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return c.Write(ctx, websocket.MessageText, data)
}

func readJSON(ctx context.Context, c *websocket.Conn) (map[string]any, error) {
	_, data, err := c.Read(ctx)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	return m, nil
}

func TestProducerCreateOverStream(t *testing.T) {
	eps, d := startFalconServer(t, func(ctx context.Context, c *websocket.Conn) {
		_ = writeJSON(ctx, c, map[string]any{"type": "welcome", "submissionCredits": 5, "heartbeatMs": 15000})
		for {
			f, err := readJSON(ctx, c)
			if err != nil {
				return
			}
			if f["type"] == "createInstance" {
				_ = writeJSON(ctx, c, map[string]any{
					"type":   "commandResult",
					"corr":   f["corr"],
					"status": 200,
					"body":   map[string]any{"processInstanceKey": "2251799813685340", "processCompleted": false},
				})
			}
		}
	})

	p, err := StartProducer(eps, d, contract.NewDefaultFalconLink())
	if err != nil {
		t.Fatalf("StartProducer: %v", err)
	}
	defer p.Close()

	out, err := p.Create(context.Background(), CreateArgs{ProcessDefinitionID: "order-process"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if out.ProcessInstanceKey != "2251799813685340" {
		t.Errorf("ProcessInstanceKey = %q", out.ProcessInstanceKey)
	}
}

// The effective tenant must ride the createInstance frame: a configured default
// tenant the gateway never hears about would create the instance under the
// gateway-side default while the SDK reports the configured one.
func TestProducerCreateSendsTenant(t *testing.T) {
	frames := make(chan map[string]any, 2)
	eps, d := startFalconServer(t, func(ctx context.Context, c *websocket.Conn) {
		_ = writeJSON(ctx, c, map[string]any{"type": "welcome", "submissionCredits": 5, "heartbeatMs": 15000})
		for {
			f, err := readJSON(ctx, c)
			if err != nil {
				return
			}
			if f["type"] == "createInstance" {
				frames <- f
				_ = writeJSON(ctx, c, map[string]any{
					"type":   "commandResult",
					"corr":   f["corr"],
					"status": 200,
					"body":   map[string]any{"processInstanceKey": "1", "processCompleted": false},
				})
			}
		}
	})

	p, err := StartProducer(eps, d, contract.NewDefaultFalconLink())
	if err != nil {
		t.Fatalf("StartProducer: %v", err)
	}
	defer p.Close()

	if _, err := p.Create(context.Background(), CreateArgs{ProcessDefinitionID: "p", TenantID: "acme"}); err != nil {
		t.Fatalf("Create with tenant: %v", err)
	}
	if got := (<-frames)["tenantId"]; got != "acme" {
		t.Errorf("frame tenantId = %v, want %q", got, "acme")
	}

	// No tenant resolved: the frame must omit tenantId so the gateway-side
	// default applies.
	if _, err := p.Create(context.Background(), CreateArgs{ProcessDefinitionID: "p"}); err != nil {
		t.Fatalf("Create without tenant: %v", err)
	}
	if f := <-frames; f["tenantId"] != nil {
		t.Errorf("frame carried tenantId without a resolved tenant: %v", f["tenantId"])
	}
}

func TestProducerCreateAwaitCompletion(t *testing.T) {
	eps, d := startFalconServer(t, func(ctx context.Context, c *websocket.Conn) {
		_ = writeJSON(ctx, c, map[string]any{"type": "welcome", "submissionCredits": 1})
		for {
			f, err := readJSON(ctx, c)
			if err != nil {
				return
			}
			if f["type"] == "createInstance" {
				_ = writeJSON(ctx, c, map[string]any{
					"type": "commandResult", "corr": f["corr"], "status": 200,
					"body": map[string]any{"processInstanceKey": "99"},
				})
				_ = writeJSON(ctx, c, map[string]any{
					"type": "instanceCompleted", "corr": f["corr"],
					"processCompleted": true, "variables": map[string]any{"result": "ok"},
				})
			}
		}
	})

	p, err := StartProducer(eps, d, contract.NewDefaultFalconLink())
	if err != nil {
		t.Fatalf("StartProducer: %v", err)
	}
	defer p.Close()

	out, err := p.Create(context.Background(), CreateArgs{ProcessDefinitionID: "p", AwaitCompletion: true})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !out.ProcessCompleted || out.Variables["result"] != "ok" {
		t.Errorf("await outcome mismatch: %+v", out)
	}
}

func TestProducerCreditGating(t *testing.T) {
	// Grant exactly one credit and never replenish: the first create succeeds, the
	// second must block on the credit window until its context deadline.
	eps, d := startFalconServer(t, func(ctx context.Context, c *websocket.Conn) {
		_ = writeJSON(ctx, c, map[string]any{"type": "welcome", "submissionCredits": 1})
		for {
			f, err := readJSON(ctx, c)
			if err != nil {
				return
			}
			if f["type"] == "createInstance" {
				_ = writeJSON(ctx, c, map[string]any{
					"type": "commandResult", "corr": f["corr"], "status": 200,
					"body": map[string]any{"processInstanceKey": "1"},
				})
			}
		}
	})

	p, err := StartProducer(eps, d, contract.NewDefaultFalconLink())
	if err != nil {
		t.Fatalf("StartProducer: %v", err)
	}
	defer p.Close()

	if _, err := p.Create(context.Background(), CreateArgs{ProcessDefinitionID: "p"}); err != nil {
		t.Fatalf("first create: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err = p.Create(ctx, CreateArgs{ProcessDefinitionID: "p"})
	if err == nil {
		t.Fatal("second create should have blocked on the exhausted credit window")
	}
}

func TestProducerCreateAPIError(t *testing.T) {
	eps, d := startFalconServer(t, func(ctx context.Context, c *websocket.Conn) {
		_ = writeJSON(ctx, c, map[string]any{"type": "welcome", "submissionCredits": 1})
		for {
			f, err := readJSON(ctx, c)
			if err != nil {
				return
			}
			if f["type"] == "createInstance" {
				_ = writeJSON(ctx, c, map[string]any{
					"type": "commandResult", "corr": f["corr"], "status": 409, "body": "conflict",
				})
			}
		}
	})

	p, err := StartProducer(eps, d, contract.NewDefaultFalconLink())
	if err != nil {
		t.Fatalf("StartProducer: %v", err)
	}
	defer p.Close()

	_, err = p.Create(context.Background(), CreateArgs{ProcessDefinitionID: "p"})
	var re *RemoteError
	if err == nil || !asRemoteError(err, &re) {
		t.Fatalf("expected *RemoteError, got %v", err)
	}
	if re.Status != 409 || re.Body != "conflict" {
		t.Errorf("RemoteError = %+v", re)
	}
}

func TestStreamWorkerReceivesAndCompletes(t *testing.T) {
	gotSubscribe := make(chan map[string]any, 1)
	gotComplete := make(chan map[string]any, 1)
	eps, d := startFalconServer(t, func(ctx context.Context, c *websocket.Conn) {
		sub, err := readJSON(ctx, c)
		if err != nil {
			return
		}
		gotSubscribe <- sub
		_ = writeJSON(ctx, c, map[string]any{"type": "welcome", "heartbeatMs": 15000})
		_ = writeJSON(ctx, c, map[string]any{
			"type": "job",
			"job":  map[string]any{"jobKey": "777", "type": "email", "retries": 3},
		})
		for {
			f, err := readJSON(ctx, c)
			if err != nil {
				return
			}
			if f["type"] == "completeJob" {
				gotComplete <- f
				_ = writeJSON(ctx, c, map[string]any{"type": "commandResult", "corr": f["corr"], "status": 204})
			}
		}
	})

	w, err := Subscribe(eps, d, SubscribeArgs{Link: contract.NewDefaultFalconLink(), JobType: "email", JobCredits: 8, Worker: "w1"})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer w.Close()

	select {
	case sub := <-gotSubscribe:
		if sub["jobType"] != "email" || sub["worker"] != "w1" {
			t.Errorf("unexpected subscribe frame: %v", sub)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("did not receive subscribe frame")
	}

	job, ok := w.NextJob(context.Background(), 2*time.Second)
	if !ok {
		t.Fatal("expected a pushed job")
	}
	var decoded map[string]any
	if err := json.Unmarshal(job, &decoded); err != nil || decoded["jobKey"] != "777" {
		t.Fatalf("unexpected job payload: %v (err=%v)", decoded, err)
	}

	if _, err := w.Complete(context.Background(), "777", map[string]any{"ok": true}, nil); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	select {
	case f := <-gotComplete:
		if corr, _ := f["corr"].(float64); corr == 0 {
			t.Errorf("completeJob carries no non-zero corr: %v", f)
		}
		if f["jobKey"] != "777" {
			t.Errorf("completeJob for wrong key: %v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("gateway did not receive completeJob frame")
	}
}

func TestStreamWorkerFailsAndThrowsErrors(t *testing.T) {
	frames := make(chan map[string]any, 2)
	subscribed := make(chan map[string]any, 1)
	eps, d := startFalconServer(t, func(ctx context.Context, c *websocket.Conn) {
		subscribe, err := readJSON(ctx, c)
		if err != nil {
			return
		}
		subscribed <- subscribe
		_ = writeJSON(ctx, c, map[string]any{"type": "welcome", "heartbeatMs": 15000})
		for {
			frame, err := readJSON(ctx, c)
			if err != nil {
				return
			}
			if frame["type"] == "failJob" || frame["type"] == "throwError" {
				frames <- frame
				_ = writeJSON(ctx, c, map[string]any{"type": "commandResult", "corr": frame["corr"], "status": 204})
			}
		}
	})

	worker, err := Subscribe(eps, d, SubscribeArgs{Link: contract.NewDefaultFalconLink(), JobType: "email", JobCredits: 2})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer worker.Close()

	select {
	case subscribe := <-subscribed:
		if subscribe["type"] != "subscribe" {
			t.Fatalf("first frame = %v, want subscribe", subscribe)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("gateway did not receive the subscribe frame")
	}

	if _, err := worker.Fail(context.Background(), "job-1", 2, "temporary failure", FailOptions{}); err != nil {
		t.Fatalf("Fail: %v", err)
	}
	if _, err := worker.ThrowError(context.Background(), "job-2", "OUT_OF_STOCK", "inventory unavailable",
		map[string]any{"sku": "mug"}); err != nil {
		t.Fatalf("ThrowError: %v", err)
	}

	got := map[string]map[string]any{}
	for range 2 {
		select {
		case frame := <-frames:
			got[frame["type"].(string)] = frame
		case <-time.After(2 * time.Second):
			t.Fatal("gateway did not receive both acknowledgement frames")
		}
	}
	if frame := got["failJob"]; frame["jobKey"] != "job-1" ||
		frame["retries"] != float64(2) ||
		frame["errorMessage"] != "temporary failure" {
		t.Errorf("unexpected failJob frame: %v", frame)
	}
	if frame := got["throwError"]; frame["jobKey"] != "job-2" ||
		frame["errorCode"] != "OUT_OF_STOCK" ||
		frame["errorMessage"] != "inventory unavailable" ||
		frame["variables"].(map[string]any)["sku"] != "mug" {
		t.Errorf("unexpected throwError frame: %v", frame)
	}
}

// asRemoteError is a tiny errors.As wrapper kept local to avoid importing errors
// just for the test's type assertion.
func asRemoteError(err error, target **RemoteError) bool {
	re, ok := err.(*RemoteError)
	if ok {
		*target = re
	}
	return ok
}

func TestProducerRestoresCreditOnSendFailure(t *testing.T) {
	// A link with no live writer fails every send. Create must return the credit it
	// reserved so a transient reconnect can't artificially exhaust the window.
	p := &Producer{
		link:      &SupervisedLink{}, // writer nil => send errors
		creditCh:  make(chan struct{}),
		credits:   1,
		pending:   map[uint64]chan ackResult{},
		awaitPend: map[uint64]chan awaitResult{},
	}
	if _, err := p.Create(context.Background(), CreateArgs{ProcessDefinitionID: "p"}); err == nil {
		t.Fatal("expected a send failure while the link has no writer")
	}
	p.mu.Lock()
	got := p.credits
	p.mu.Unlock()
	if got != 1 {
		t.Fatalf("credit was not restored after a failed send: got %d, want 1", got)
	}
}

func TestEndpointsFromTopologyBracketsIPv6(t *testing.T) {
	body := topology{}
	body.Brokers = []struct {
		Host string `json:"host"`
		Port int    `json:"port"`
	}{{Host: "2001:db8::1", Port: 8080}}

	eps := endpointsFromTopology("http://gateway:8080/v2", "/falcon", body)
	if !containsSuffix(eps, "[2001:db8::1]:8080/falcon") {
		t.Fatalf("IPv6 broker host must be bracketed; got %v", eps)
	}
}

func TestSubscribeClampsJobCredits(t *testing.T) {
	got := make(chan float64, 1)
	eps, d := startFalconServer(t, func(ctx context.Context, c *websocket.Conn) {
		sub, err := readJSON(ctx, c)
		if err != nil {
			return
		}
		if n, ok := sub["jobCredits"].(float64); ok {
			got <- n
		}
		_ = writeJSON(ctx, c, map[string]any{"type": "welcome", "heartbeatMs": 15000})
		<-ctx.Done()
	})

	w, err := Subscribe(eps, d, SubscribeArgs{Link: contract.NewDefaultFalconLink(), JobType: "x", JobCredits: 10_000})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer w.Close()

	select {
	case n := <-got:
		if int64(n) != maxJobCredits {
			t.Errorf("requested jobCredits = %d, want clamped to %d", int64(n), maxJobCredits)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("did not receive subscribe frame")
	}
}

func TestSubscribeSendsTenantIDs(t *testing.T) {
	for _, tc := range []struct {
		name    string
		tenants []string
		want    []any
	}{
		{"default tenant", []string{"<default>"}, []any{"<default>"}},
		{"multiple tenants", []string{"a", "b"}, []any{"a", "b"}},
		{"no tenants omits field", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := make(chan map[string]any, 1)
			eps, d := startFalconServer(t, func(ctx context.Context, c *websocket.Conn) {
				sub, err := readJSON(ctx, c)
				if err != nil {
					return
				}
				got <- sub
				_ = writeJSON(ctx, c, map[string]any{"type": "welcome", "heartbeatMs": 15000})
				<-ctx.Done()
			})
			w, err := Subscribe(eps, d, SubscribeArgs{Link: contract.NewDefaultFalconLink(), JobType: "x", JobCredits: 1, TenantIDs: tc.tenants})
			if err != nil {
				t.Fatalf("Subscribe: %v", err)
			}
			defer w.Close()
			select {
			case sub := <-got:
				v, present := sub["tenantIds"]
				if tc.want == nil {
					if present {
						t.Errorf("tenantIds present without tenants: %v", v)
					}
					return
				}
				if !reflect.DeepEqual(v, tc.want) {
					t.Errorf("tenantIds = %v, want %v", v, tc.want)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("did not receive subscribe frame")
			}
		})
	}
}
