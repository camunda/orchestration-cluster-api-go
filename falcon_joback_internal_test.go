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

func (g *ackGateway) serve(w http.ResponseWriter, r *http.Request) {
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

// A rejected ack is attributed to its job and follows the retry rule: a 503
// (not applied) is retried, and the job settles on the next 2xx.
func TestFalconWorkerRetriesRejectedAck(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]int{}
	g := newAckGateway(t, 1, func(f map[string]any) int {
		mu.Lock()
		defer mu.Unlock()
		k := f["jobKey"].(string)
		seen[k]++
		if seen[k] == 1 {
			return http.StatusServiceUnavailable
		}
		return 204
	})
	c, buf := newFalconAckClient(t, g)
	runAckWorker(t, c, func(context.Context, *Job) (map[string]any, error) { return nil, nil })

	waitUntil(t, "a credit returned after the retried ack", func() bool { _, r, _ := g.snapshot(); return r == 1 })
	cmds, _, _ := g.snapshot()
	if len(cmds) != 2 || cmds[0]["jobKey"] != cmds[1]["jobKey"] {
		t.Fatalf("commands = %v, want the same job's completeJob twice", cmds)
	}
	if cmds[0]["corr"] == cmds[1]["corr"] {
		t.Errorf("retry reused corr %v", cmds[0]["corr"])
	}
	if strings.Contains(buf.String(), "completeJob failed") {
		t.Errorf("a settled retry was logged as a failure:\n%s", buf.String())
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
		falcon.SubscribeArgs{JobType: "email", JobCredits: 1, AckTimeout: ackTimeout})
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

func TestFalconAttemptClass(t *testing.T) {
	cases := []struct {
		err  error
		want attemptClass
	}{
		{&falcon.CommandError{Status: 503}, attemptClass{outcome: jobCommandFailed, notApplied: true}},
		{&falcon.CommandError{Status: 429}, attemptClass{outcome: jobCommandFailed, notApplied: true}},
		{&falcon.CommandError{Status: 404}, attemptClass{outcome: jobCommandNotFound, settledStatus: 404}},
		{&falcon.CommandError{Status: 409}, attemptClass{outcome: jobCommandFailed, settledStatus: 409}},
		{&falcon.CommandError{Status: 400}, attemptClass{outcome: jobCommandFailed}},
		{&falcon.CommandError{Status: 504}, attemptClass{outcome: jobCommandUnknown}},
		{fmt.Errorf("%w: x", falcon.ErrNotSent), attemptClass{outcome: jobCommandFailed, notApplied: true}},
		{fmt.Errorf("%w: x", falcon.ErrOutcomeUnknown), attemptClass{outcome: jobCommandUnknown}},
	}
	for _, tc := range cases {
		if got := falconAttemptClass(tc.err); got != tc.want {
			t.Errorf("%v: got %+v, want %+v", tc.err, got, tc.want)
		}
	}
}

// A missing commandResult on the first attempt must leave budget for a retry:
// the per-attempt ack wait is a share of the overall ack deadline.
func TestFalconAckRetriesAfterAckTimeout(t *testing.T) {
	var mu sync.Mutex
	seen := 0
	g := newAckGateway(t, 0, func(map[string]any) int {
		mu.Lock()
		defer mu.Unlock()
		seen++
		if seen == 1 {
			return -1 // drop the first commandResult, keep the link
		}
		return 204
	})
	c, _ := newFalconAckClient(t, g)
	sw := falconAckFixture(t, g, 0) // default 30s per-attempt ack timeout
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.falconAck(ctx, sw, &Job{key: "5", retries: 3}, nil, nil, c.resolveJobCommandRetry(nil)); err != nil {
		t.Fatalf("falconAck = %v, want nil after a retried ack", err)
	}
	if cmds, _, _ := g.snapshot(); len(cmds) < 2 {
		t.Fatalf("got %d completeJob frames, want a retry", len(cmds))
	}
}

// Only a 502/504 unknown outcome is retried; other unknown 5xx are final, as on REST.
func TestFalconAttemptClassFinalUnknown(t *testing.T) {
	for _, st := range []int{500, 501, 505} {
		if ac := falconAttemptClass(&falcon.CommandError{Status: st}); !ac.final || ac.outcome != jobCommandUnknown {
			t.Errorf("%d: got %+v, want final unknown", st, ac)
		}
	}
	for _, st := range []int{502, 504} {
		if ac := falconAttemptClass(&falcon.CommandError{Status: st}); ac.final {
			t.Errorf("%d: got final, want retryable", st)
		}
	}
}

func TestFalconAckDoesNotRetry500(t *testing.T) {
	g := newAckGateway(t, 0, func(map[string]any) int { return 500 })
	c, _ := newFalconAckClient(t, g)
	sw := falconAckFixture(t, g, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = c.falconAck(ctx, sw, &Job{key: "5", retries: 3}, nil, nil, c.resolveJobCommandRetry(nil))
	if cmds, _, _ := g.snapshot(); len(cmds) != 1 {
		t.Fatalf("got %d completeJob frames, want 1 (500 is final)", len(cmds))
	}
}

type pinnedClock struct{ t time.Time }

func (p pinnedClock) Now() time.Time                                   { return p.t }
func (p pinnedClock) Sleep(ctx context.Context, d time.Duration) error { return nil }
func (p pinnedClock) After(d time.Duration) <-chan time.Time           { return nil }

func TestFalconAttemptBudget(t *testing.T) {
	c := &CamundaClient{clock: pinnedClock{time.Now().Add(time.Hour)}}
	c.cmdRetry.MaxAttempts = 4
	var got time.Duration
	probe := func(ctx context.Context) error {
		dl, _ := ctx.Deadline()
		got = time.Until(dl)
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	// Engine clock ahead of wall time must not eat the I/O budget.
	_ = c.falconAttemptBudget(probe, true)(ctx)
	if got < 500*time.Millisecond || got > 1100*time.Millisecond {
		t.Errorf("split attempt budget = %v, want ~1s", got)
	}
	// No split when unknown outcomes are not retried.
	_ = c.falconAttemptBudget(probe, false)(ctx)
	if got < 3*time.Second {
		t.Errorf("unsplit attempt budget = %v, want the whole deadline", got)
	}
}
