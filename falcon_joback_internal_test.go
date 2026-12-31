package camunda

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/diag"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/falcon"
)

// ackJobFrame is a pushed job, as the gateway sends it.
const ackJobFrame = `{
  "type": "job",
  "job": {
    "type": "email",
    "processDefinitionId": "order-process",
    "processDefinitionVersion": 1,
    "elementId": "SendEmail",
    "customHeaders": {},
    "worker": "w1",
    "retries": 3,
    "deadline": 1784256664927,
    "variables": {},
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
}`

// ackGateway is a fake nanobpmn gateway that honours the delivery-credit
// window and answers each job command through ack, which returns the
// commandResult status (0 drops the link instead of answering).
type ackGateway struct {
	t   *testing.T
	srv *httptest.Server

	mu         sync.Mutex
	queue      []string // job keys still to push
	credits    int64
	replenish  int64
	commands   []map[string]any
	restFails  map[string]map[string]any // REST failJob bodies by job key
	restFailN  int                       // REST failJob requests received
	restStatus int                       // REST failJob reply status (0: 204)
	restDone   int                       // REST completions received
	polls      int                       // REST activations received
	refuse     bool                      // refuse the WebSocket upgrade
	conns      int
	ack        func(frame map[string]any) int
	releaseAck chan struct{} // when non-nil, acks wait until it is closed

	live     map[*websocket.Conn]struct{} // open sockets, closed at cleanup
	closed   bool
	handlers sync.WaitGroup // serve calls and their ack goroutines
}

func newAckGateway(t *testing.T, jobs int, ack func(map[string]any) int) *ackGateway {
	g := &ackGateway{t: t, ack: ack}
	for i := range jobs {
		g.queue = append(g.queue, fmt.Sprintf("22517998136854%02d", i))
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v2/topology", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"nano": map[string]any{"falconPath": "/falcon"}})
	})
	mux.HandleFunc("/falcon", g.serve)
	mux.HandleFunc("POST /v2/jobs/{key}/failure", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		g.mu.Lock()
		if g.restFails == nil {
			g.restFails = map[string]map[string]any{}
		}
		g.restFails[r.PathValue("key")] = body
		g.restFailN++
		status := g.restStatus
		g.mu.Unlock()
		if status == 0 {
			status = http.StatusNoContent
		}
		w.WriteHeader(status)
	})
	mux.HandleFunc("POST /v2/jobs/{key}/completion", func(w http.ResponseWriter, _ *http.Request) {
		g.mu.Lock()
		g.restDone++
		g.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v2/jobs/activation", func(w http.ResponseWriter, _ *http.Request) {
		g.mu.Lock()
		g.polls++
		g.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jobs":[]}`))
	})
	g.srv = httptest.NewServer(mux)
	// Hijacked WebSocket connections are not closed by srv.Close, so close
	// every live socket and wait for the handlers and ack goroutines to exit;
	// nothing outlives the test.
	t.Cleanup(func() {
		g.mu.Lock()
		g.closed = true
		for c := range g.live {
			_ = c.CloseNow()
		}
		g.mu.Unlock()
		g.handlers.Wait()
		g.srv.Close()
	})
	return g
}

func (g *ackGateway) restCompletions() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.restDone
}

// refuseLink drops the live sockets and refuses new ones while on is set.
func (g *ackGateway) refuseLink(on bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.refuse = on
	if on {
		for c := range g.live {
			_ = c.CloseNow()
		}
	}
}

func (g *ackGateway) serve(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	refuse := g.refuse
	g.mu.Unlock()
	if refuse {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		_ = c.CloseNow()
		return
	}
	if g.live == nil {
		g.live = map[*websocket.Conn]struct{}{}
	}
	g.live[c] = struct{}{}
	g.handlers.Add(1)
	g.mu.Unlock()
	defer g.handlers.Done()
	ctx, cancel := context.WithCancel(r.Context())
	defer func() {
		cancel()
		_ = c.CloseNow()
		g.mu.Lock()
		delete(g.live, c)
		g.mu.Unlock()
	}()
	var wmu sync.Mutex
	write := func(v any) {
		data, _ := json.Marshal(v)
		wmu.Lock()
		defer wmu.Unlock()
		_ = c.Write(ctx, websocket.MessageText, data)
	}
	read := func() (map[string]any, error) {
		_, data, err := c.Read(ctx)
		if err != nil {
			return nil, err
		}
		var m map[string]any
		return m, json.Unmarshal(data, &m)
	}
	sub, err := read()
	if err != nil || sub["type"] != "subscribe" {
		return
	}
	g.mu.Lock()
	g.conns++
	g.credits = int64(sub["jobCredits"].(float64))
	g.mu.Unlock()
	write(map[string]any{"type": "welcome", "heartbeatMs": 15000})
	push := func() {
		for {
			g.mu.Lock()
			if g.credits == 0 || len(g.queue) == 0 {
				g.mu.Unlock()
				return
			}
			key := g.queue[0]
			g.queue = g.queue[1:]
			g.credits--
			g.mu.Unlock()
			var frame map[string]any
			_ = json.Unmarshal([]byte(ackJobFrame), &frame)
			frame["job"].(map[string]any)["jobKey"] = key
			frame["job"].(map[string]any)["deadline"] = time.Now().Add(time.Minute).UnixMilli()
			write(frame)
		}
	}
	push()
	for {
		f, err := read()
		if err != nil {
			return
		}
		switch f["type"] {
		case "jobCredits":
			g.mu.Lock()
			n := int64(f["n"].(float64))
			g.credits += n
			g.replenish += n
			g.mu.Unlock()
			push()
		case "completeJob", "failJob", "throwError":
			g.mu.Lock()
			g.commands = append(g.commands, f)
			release := g.releaseAck
			g.handlers.Add(1)
			g.mu.Unlock()
			go func() {
				defer g.handlers.Done()
				if release != nil {
					select {
					case <-release:
					case <-ctx.Done():
						return
					}
				}
				st := g.ack(f)
				if st == 0 {
					_ = c.CloseNow()
					return
				}
				if st < 0 { // silently drop the commandResult
					return
				}
				write(map[string]any{"type": "commandResult", "corr": f["corr"], "status": st})
			}()
		}
	}
}

func (g *ackGateway) snapshot() (commands []map[string]any, replenished int64, remaining int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]map[string]any(nil), g.commands...), g.replenish, len(g.queue)
}

func newFalconAckClient(t *testing.T, g *ackGateway) (*CamundaClient, *syncBuffer) {
	t.Helper()
	c, err := New(WithRestAddress(g.srv.URL+"/v2"), WithFalcon(true), WithLogLevel(LogOff),
		WithRetry(RetryConfig{MaxAttempts: 4, BaseDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond}))
	if err != nil {
		t.Fatal(err)
	}
	buf := &syncBuffer{}
	c.logger = diag.New(diag.LevelDebug, buf, c.clock)
	return c, buf
}

func runAckWorker(t *testing.T, c *CamundaClient, handler JobHandler, opts ...WorkerOption) {
	t.Helper()
	w := c.NewJobWorker("email", handler, opts...)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = w.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// While acks are outstanding, the worker holds no more than its max parallel
// jobs: the delivery credit (and slot) returns only on the commandResult.
func TestFalconWorkerBoundsUnacknowledgedCommands(t *testing.T) {
	g := newAckGateway(t, 10, func(map[string]any) int { return 204 })
	release := make(chan struct{})
	g.releaseAck = release
	c, _ := newFalconAckClient(t, g)
	runAckWorker(t, c, func(context.Context, *Job) (map[string]any, error) { return nil, nil },
		WithMaxConcurrentJobs(2))

	waitUntil(t, "two completeJob frames", func() bool { cmds, _, _ := g.snapshot(); return len(cmds) == 2 })
	time.Sleep(200 * time.Millisecond)
	cmds, replenished, _ := g.snapshot()
	if len(cmds) != 2 || replenished != 0 {
		t.Fatalf("with acks held: %d commands, %d credits returned; want 2 and 0", len(cmds), replenished)
	}
	for _, f := range cmds {
		if corr, _ := f["corr"].(float64); corr == 0 {
			t.Errorf("job command without a non-zero corr: %v", f)
		}
	}
	if cmds[0]["corr"] == cmds[1]["corr"] {
		t.Errorf("two commands share corr %v", cmds[0]["corr"])
	}

	g.mu.Lock()
	g.releaseAck = nil
	g.mu.Unlock()
	close(release)
	waitUntil(t, "all ten jobs completed", func() bool { cmds, _, left := g.snapshot(); return len(cmds) == 10 && left == 0 })
}

// A 503 on the stream did not apply the command, so REST settles the job: the
// credit returns once, and nothing is logged as a failure.
func TestFalconWorkerSettlesNotAppliedAckOverREST(t *testing.T) {
	g := newAckGateway(t, 1, func(map[string]any) int { return http.StatusServiceUnavailable })
	c, buf := newFalconAckClient(t, g)
	runAckWorker(t, c, func(context.Context, *Job) (map[string]any, error) { return nil, nil })

	waitUntil(t, "the credit returned", func() bool { _, r, _ := g.snapshot(); return r == 1 })
	if cmds, _, _ := g.snapshot(); len(cmds) != 1 || g.restCompletions() != 1 {
		t.Fatalf("%d stream and %d REST completions, want 1 and 1", len(cmds), g.restCompletions())
	}
	if strings.Contains(buf.String(), "completeJob failed") {
		t.Errorf("a settled command was logged as a failure:\n%s", buf.String())
	}
}

// skipClock advances at once by every wait, so the link's backoff and re-probe
// windows elapse without real time passing.
type skipClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *skipClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *skipClock) Sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Millisecond): // real time, so that loops do not spin
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return nil
}

func (c *skipClock) After(d time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	_ = c.Sleep(context.Background(), d)
	ch <- c.Now()
	return ch
}

// A lost link that cannot be restored moves the worker to REST polling; when the
// kernel probes the stream again and it is back, the worker returns to it. A job
// running throughout keeps its slot, and its credit is returned exactly once.
func TestFalconWorkerGivesUpAndReturnsToTheStream(t *testing.T) {
	g := newAckGateway(t, 1, func(map[string]any) int { return 204 })
	c, err := New(WithRestAddress(g.srv.URL+"/v2"), WithFalcon(true), WithLogLevel(LogOff),
		WithClock(&skipClock{now: time.Now()}))
	if err != nil {
		t.Fatal(err)
	}
	started, finish := make(chan struct{}), make(chan struct{})
	var once sync.Once
	runAckWorker(t, c, func(_ context.Context, j *Job) (map[string]any, error) {
		first := false
		once.Do(func() { first = true })
		if first {
			close(started)
			<-finish
		}
		return nil, nil
	}, WithMaxConcurrentJobs(4))
	<-started

	g.refuseLink(true)
	polls := func() int { g.mu.Lock(); defer g.mu.Unlock(); return g.polls }
	waitUntil(t, "REST polling", func() bool { return polls() > 0 })

	g.refuseLink(false)
	waitUntil(t, "the stream subscribed again", func() bool { g.mu.Lock(); defer g.mu.Unlock(); return g.conns == 2 })
	g.mu.Lock()
	credits := g.credits
	g.mu.Unlock()
	if credits != 3 {
		t.Errorf("resubscribed with %d credits, want 3: the running job holds one", credits)
	}
	close(finish)
	waitUntil(t, "the held credit returned", func() bool { _, r, _ := g.snapshot(); return r == 1 })
	if cmds, _, _ := g.snapshot(); len(cmds)+g.restCompletions() != 1 {
		t.Errorf("%d stream and %d REST completions, want one in total", len(cmds), g.restCompletions())
	}
}

// A definite rejection (400) is not retried, and is reported for that job.
func TestFalconWorkerReportsDefiniteRejection(t *testing.T) {
	g := newAckGateway(t, 1, func(map[string]any) int { return http.StatusBadRequest })
	c, buf := newFalconAckClient(t, g)
	runAckWorker(t, c, func(context.Context, *Job) (map[string]any, error) { return nil, nil })

	waitUntil(t, "the credit returned", func() bool { _, r, _ := g.snapshot(); return r == 1 })
	cmds, _, _ := g.snapshot()
	if len(cmds) != 1 {
		t.Fatalf("got %d commands, want 1 (a 400 is not retried)", len(cmds))
	}
	waitUntil(t, "the failure log", func() bool { return strings.Contains(buf.String(), "completeJob failed") })
	if !strings.Contains(buf.String(), cmds[0]["jobKey"].(string)) {
		t.Errorf("failure not attributed to job %v:\n%s", cmds[0]["jobKey"], buf.String())
	}
}

// falconAckFixture subscribes a bare StreamWorker to g for falconAck tests.
func falconAckFixture(t *testing.T, g *ackGateway, ackTimeout time.Duration) *falcon.StreamWorker {
	t.Helper()
	c, _ := newFalconAckClient(t, g)
	caps := c.falconCaps(context.Background())
	if caps == nil {
		t.Fatal("no falcon caps")
	}
	sw, err := falcon.Subscribe(caps.Endpoints, c.falconDialer,
		falcon.SubscribeArgs{JobType: "email", JobCredits: 1, AckTimeout: ackTimeout, Link: contract.NewDefaultFalconLink()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sw.Close)
	// Subscribe can return before the link sends its subscribe frame; wait
	// for the gateway to record it so a command never races ahead of it.
	waitUntil(t, "the gateway to record the subscription", func() bool {
		g.mu.Lock()
		defer g.mu.Unlock()
		return g.conns > 0
	})
	return sw
}

// The complete result resolves only after the ack arrives; a link drop with the
// ack pending reports an unknown outcome, never success.
func TestFalconAckResolvesOnCommandResult(t *testing.T) {
	t.Run("resolves after ack", func(t *testing.T) {
		g := newAckGateway(t, 0, func(map[string]any) int { return 204 })
		release := make(chan struct{})
		g.releaseAck = release
		c, _ := newFalconAckClient(t, g)
		sw := falconAckFixture(t, g, 0)
		done := make(chan error, 1)
		go func() {
			done <- c.falconAck(context.Background(), sw, &Job{key: "5", retries: 3}, nil, nil, c.resolveJobCommandRetry(nil))
		}()
		select {
		case err := <-done:
			t.Fatalf("falconAck returned %v before the ack", err)
		case <-time.After(200 * time.Millisecond):
		}
		close(release)
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("falconAck = %v, want nil", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("falconAck did not resolve after the ack")
		}
	})
	t.Run("link drop is unknown", func(t *testing.T) {
		g := newAckGateway(t, 0, func(map[string]any) int { return 0 })
		c, buf := newFalconAckClient(t, g)
		sw := falconAckFixture(t, g, 0)
		// failJob of an unfenced job does not retry an unknown outcome by default.
		err := c.falconAck(context.Background(), sw, &Job{key: "5", retries: 3}, nil, errors.New("boom"),
			c.resolveJobCommandRetry(nil))
		if !errors.Is(err, falcon.ErrOutcomeUnknown) {
			t.Fatalf("falconAck = %v, want ErrOutcomeUnknown", err)
		}
		if !strings.Contains(buf.String(), "outcome unknown") {
			t.Errorf("no unknown-outcome log:\n%s", buf.String())
		}
	})
	t.Run("ack timeout is unknown", func(t *testing.T) {
		g := newAckGateway(t, 0, func(map[string]any) int { return 204 })
		g.releaseAck = make(chan struct{}) // never answered
		c, _ := newFalconAckClient(t, g)
		sw := falconAckFixture(t, g, 50*time.Millisecond)
		err := c.falconAck(context.Background(), sw, &Job{key: "5", retries: 3}, nil, errors.New("boom"),
			c.resolveJobCommandRetry(nil))
		if !errors.Is(err, falcon.ErrOutcomeUnknown) {
			t.Fatalf("falconAck = %v, want ErrOutcomeUnknown", err)
		}
	})
}

// A definite 4xx rejects the command: it is not sent again on any transport.
// 429 and 503 did not apply it, so REST takes it over. Everything else is
// unknown and is never resent, or the command could be applied twice.
func TestFalconAckAnswerDecidesTheRest(t *testing.T) {
	for _, tc := range []struct {
		status   int // -1: no commandResult; 0: link drop
		wantREST int
		wantErr  bool
	}{
		{204, 0, false}, {429, 1, false}, {503, 1, false},
		{400, 0, true}, {404, 0, true}, {409, 0, true},
		{500, 0, true}, {502, 0, true}, {504, 0, true}, {-1, 0, true}, {0, 0, true},
	} {
		for _, job := range []*Job{{key: "5", retries: 3}, {key: "5", retries: 3, leaseToken: "lease"}} {
			g := newAckGateway(t, 0, func(map[string]any) int { return tc.status })
			c, buf := newFalconAckClient(t, g)
			sw := falconAckFixture(t, g, 200*time.Millisecond)
			err := c.falconAck(context.Background(), sw, job, nil, nil, c.resolveJobCommandRetry(nil))
			if (err != nil) != tc.wantErr {
				t.Errorf("%d: falconAck = %v, want error %v", tc.status, err, tc.wantErr)
			}
			cmds, _, _ := g.snapshot()
			if len(cmds) != 1 || g.restCompletions() != tc.wantREST {
				t.Errorf("%d: %d stream commands and %d REST commands, want 1 and %d\n%s",
					tc.status, len(cmds), g.restCompletions(), tc.wantREST, buf.String())
			}
		}
	}
}

// A FALCON job's command that REST took over keeps the FALCON rule: an unknown
// REST outcome is final, even for a leased job, whose command the job-command
// retry rule would resend.
func TestFalconRESTTakeoverIsNotResentAfterUnknown(t *testing.T) {
	g := newAckGateway(t, 0, func(map[string]any) int { return http.StatusServiceUnavailable })
	g.restStatus = http.StatusGatewayTimeout
	c, buf := newFalconAckClient(t, g)
	sw := falconAckFixture(t, g, 200*time.Millisecond)
	err := c.falconAck(context.Background(), sw, &Job{key: "5", retries: 3, leaseToken: "lease"}, nil,
		errors.New("boom"), c.resolveJobCommandRetry(nil))
	if err == nil {
		t.Fatal("falconAck = nil, want the unknown outcome's error")
	}
	g.mu.Lock()
	n := g.restFailN
	g.mu.Unlock()
	if n != 1 {
		t.Errorf("%d REST failJob requests, want 1", n)
	}
	if !strings.Contains(buf.String(), "outcome unknown") {
		t.Errorf("no unknown-outcome log:\n%s", buf.String())
	}
}
