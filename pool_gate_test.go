package camunda

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/retry"
)

// blockingServer answers every request once release is closed, counting the
// peak in flight and the distinct connections used.
type blockingServer struct {
	*httptest.Server
	release  chan struct{}
	unblockO sync.Once
	inFlight atomic.Int32
	peak     atomic.Int32
	arrived  chan struct{}
	mu       sync.Mutex
	conns    map[string]bool
}

func newBlockingServer(t *testing.T, block bool) *blockingServer {
	s := &blockingServer{release: make(chan struct{}), arrived: make(chan struct{}, 1024), conns: map[string]bool{}}
	if !block {
		s.unblock()
	}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.conns[r.RemoteAddr] = true
		s.mu.Unlock()
		n := s.inFlight.Add(1)
		for {
			p := s.peak.Load()
			if n <= p || s.peak.CompareAndSwap(p, n) {
				break
			}
		}
		s.arrived <- struct{}{}
		<-s.release
		s.inFlight.Add(-1)
		_, _ = io.WriteString(w, "ok")
	}))
	// Unblock the handlers before closing: a test that fails while calls are
	// held must not deadlock in Server.Close.
	t.Cleanup(func() { s.unblock(); s.Close() })
	return s
}

// unblock lets every held and future handler answer. It is idempotent.
func (s *blockingServer) unblock() { s.unblockO.Do(func() { close(s.release) }) }

func (s *blockingServer) connCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

func gateClient(t *testing.T, overflow PoolOverflow, maxWait time.Duration, capacity int) (*CamundaClient, *http.Client) {
	t.Helper()
	c := newPoolTestClient(t, map[string]string{}, WithMaxIdleConnsPerHost(capacity), WithPoolOverflow(overflow, maxWait))
	if c.gate == nil {
		t.Fatal("REST calls must be admitted through the kernel transport pool")
	}
	return c, &http.Client{Transport: c.gate}
}

func get(hc *http.Client, ctx context.Context, url string) error {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.Body.Close()
}

// TestPoolGateFailFastOverCap pins transport.pool-overflow (FAIL_FAST): the
// wire never sees more than the cap, and a call over it fails at once, unsent.
func TestPoolGateFailFastOverCap(t *testing.T) {
	srv := newBlockingServer(t, true)
	c, hc := gateClient(t, PoolOverflowFailFast, 0, 4)
	if got := c.pool.transport().MaxConnsPerHost; got != 4 {
		t.Fatalf("MaxConnsPerHost = %d, want the kernel's connection count 4", got)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); errs <- get(hc, context.Background(), srv.URL) }()
	}
	for i := 0; i < 4; i++ {
		<-srv.arrived
	}
	if err := get(hc, context.Background(), srv.URL); !errors.Is(err, ErrTransportPoolFull) {
		t.Fatalf("call over cap: err = %v, want ErrTransportPoolFull", err)
	}
	srv.unblock()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("admitted call failed: %v", err)
		}
	}
	if p := srv.peak.Load(); p > 4 {
		t.Errorf("peak on the wire = %d, want <= cap 4", p)
	}
	if st := c.gate.snapshot(); st.InFlight != 0 {
		t.Errorf("in flight after all calls = %d, want 0", st.InFlight)
	}
}

// TestPoolGateBlockWaitsForSlot pins BLOCK: a call over the cap waits in the
// kernel and is admitted once a slot frees, and is rejected after maxWait.
func TestPoolGateBlockWaitsForSlot(t *testing.T) {
	srv := newBlockingServer(t, true)
	_, hc := gateClient(t, PoolOverflowBlock, 5*time.Second, 2)
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := get(hc, context.Background(), srv.URL); err != nil {
				t.Errorf("blocked call failed: %v", err)
			}
		}()
	}
	for i := 0; i < 2; i++ {
		<-srv.arrived
	}
	select {
	case <-srv.arrived:
		t.Fatal("a third call reached the wire over cap 2")
	case <-time.After(100 * time.Millisecond):
	}
	srv.unblock()
	wg.Wait()
	if p := srv.peak.Load(); p > 2 {
		t.Errorf("peak = %d, want <= 2", p)
	}

	srv2 := newBlockingServer(t, true)
	_, hc2 := gateClient(t, PoolOverflowBlock, 50*time.Millisecond, 1)
	go func() { _ = get(hc2, context.Background(), srv2.URL) }()
	<-srv2.arrived
	start := time.Now()
	err := get(hc2, context.Background(), srv2.URL)
	if !errors.Is(err, ErrTransportPoolFull) {
		t.Fatalf("err = %v, want ErrTransportPoolFull after maxWait", err)
	}
	if time.Since(start) < 50*time.Millisecond {
		t.Errorf("rejected before maxWait")
	}
	srv2.unblock()
}

// TestPoolGateReusesConnections pins transport.reuse: sequential calls reuse
// one keep-alive connection, and the kernel saw one connection opened.
func TestPoolGateReusesConnections(t *testing.T) {
	srv := newBlockingServer(t, false)
	c, hc := gateClient(t, PoolOverflowFailFast, 0, 8)
	for i := 0; i < 20; i++ {
		if err := get(hc, context.Background(), srv.URL); err != nil {
			t.Fatal(err)
		}
		<-srv.arrived
	}
	if n := srv.connCount(); n != 1 {
		t.Errorf("connections = %d, want 1 (keep-alive reuse)", n)
	}
	st := c.gate.snapshot()
	if st.Open != 1 || st.InFlight != 0 {
		t.Errorf("kernel open=%d inFlight=%d, want 1/0", st.Open, st.InFlight)
	}
	c.pool.CloseIdleConnections()
	if st := c.gate.snapshot(); st.Open != 0 || st.Lost != 1 {
		t.Errorf("after close: open=%d lost=%d, want 0/1", st.Open, st.Lost)
	}
	if err := get(hc, context.Background(), srv.URL); err != nil {
		t.Fatal(err)
	}
	if st := c.gate.snapshot(); st.Reconnects != 1 {
		t.Errorf("reconnects = %d, want 1", st.Reconnects)
	}
}

// TestPoolGateReportsCallTiming pins Call_Timing: queued and server time are
// reported apart.
func TestPoolGateReportsCallTiming(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(30 * time.Millisecond)
	}))
	defer srv.Close()
	_, hc := gateClient(t, PoolOverflowFailFast, 0, 4)
	var got []CallTiming
	ctx := ContextWithCallTimingObserver(context.Background(), func(ct CallTiming) { got = append(got, ct) })
	if err := get(hc, ctx, srv.URL); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("timings = %d, want 1", len(got))
	}
	if got[0].Server < 30*time.Millisecond || got[0].Queued < 0 || got[0].Queued > got[0].Server {
		t.Errorf("timing = %+v, want server >= 30ms and a small queued time", got[0])
	}
}

// TestPoolGateGrowsWithWorkers: worker capacity raises the kernel cap and the
// library's connection limit with it, even when the idle pool is pinned.
func TestPoolGateGrowsWithWorkers(t *testing.T) {
	c := newPoolTestClient(t, map[string]string{}, WithMaxIdleConnsPerHost(16))
	c.NewJobWorker("t", noopHandler, WithMaxConcurrentJobs(99))
	if st := c.gate.snapshot(); st.Cap != 100 || st.Connections != 100 {
		t.Errorf("kernel cap/connections = %d/%d, want 100/100", st.Cap, st.Connections)
	}
	if got := c.pool.transport().MaxConnsPerHost; got != 100 {
		t.Errorf("MaxConnsPerHost = %d, want 100", got)
	}
}

func TestPoolGateUserTransportAdmitted(t *testing.T) {
	c := newPoolTestClient(t, map[string]string{}, WithTransport(poolTestRT{}))
	if c.gate == nil {
		t.Fatal("a user transport is still admitted through the kernel")
	}
	c.NewJobWorker("t", noopHandler, WithMaxConcurrentJobs(1000))
	if st := c.gate.snapshot(); st.Cap != 1001 {
		t.Errorf("cap = %d, want 1001", st.Cap)
	}
}

func TestPoolOverflowEnv(t *testing.T) {
	cfg, err := loadConfig(envFrom(map[string]string{"CAMUNDA_SDK_HTTP_POOL_OVERFLOW": "block", "CAMUNDA_SDK_HTTP_POOL_MAX_WAIT_MS": "250"}), nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PoolOverflow != PoolOverflowBlock || cfg.PoolMaxWait != 250*time.Millisecond {
		t.Errorf("got %v/%v", cfg.PoolOverflow, cfg.PoolMaxWait)
	}
	if _, err := loadConfig(envFrom(map[string]string{"CAMUNDA_SDK_HTTP_POOL_OVERFLOW": "drop"}), nil); !errors.Is(err, ErrConfig) {
		t.Errorf("bad overflow: err = %v", err)
	}
}

var _ net.Conn = (*poolConn)(nil)

type closeTrackingBody struct {
	io.Reader
	closed atomic.Bool
}

func (b *closeTrackingBody) Close() error { b.closed.Store(true); return nil }

// A rejected admission (pool full or the caller's context done) closes the
// request body, as a RoundTripper must on failure.
func TestPoolGateRejectClosesBody(t *testing.T) {
	srv := newBlockingServer(t, true)
	c, hc := gateClient(t, PoolOverflowFailFast, 0, 1)
	go func() { _ = get(hc, context.Background(), srv.URL) }()
	<-srv.arrived
	defer srv.unblock()
	for name, ctx := range map[string]context.Context{"full": context.Background()} {
		body := &closeTrackingBody{Reader: http.NoBody}
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL, body)
		if _, err := c.gate.RoundTrip(req); !errors.Is(err, ErrTransportPoolFull) {
			t.Fatalf("%s: err = %v", name, err)
		}
		if !body.closed.Load() {
			t.Errorf("%s: request body not closed on rejection", name)
		}
	}
	cb, _ := gateClient(t, PoolOverflowBlock, 5*time.Second, 1)
	go func() { _ = get(&http.Client{Transport: cb.gate}, context.Background(), srv.URL) }()
	<-srv.arrived
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	body := &closeTrackingBody{Reader: http.NoBody}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL, body)
	if _, err := cb.gate.RoundTrip(req); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: err = %v", err)
	}
	if !body.closed.Load() {
		t.Error("cancelled: request body not closed on rejection")
	}
}

// A pool rejection is terminal: the assembled client does not retry it.
func TestPoolGateRejectNotRetriedByClient(t *testing.T) {
	srv := newBlockingServer(t, true)
	c, hc := gateClient(t, PoolOverflowFailFast, 0, 1)
	go func() { _ = get(hc, context.Background(), srv.URL) }()
	<-srv.arrived
	defer srv.unblock()
	full := c.raw.GetConfig().HTTPClient
	start := time.Now()
	err := get(full, context.Background(), srv.URL)
	if !errors.Is(err, ErrTransportPoolFull) {
		t.Fatalf("err = %v, want ErrTransportPoolFull", err)
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Errorf("rejection took %v: it was retried with backoff", d)
	}
}

// A dial that fails leaves no connection counted as open.
func TestPoolGateFailedDialRollsBackOpen(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	c, hc := gateClient(t, PoolOverflowFailFast, 0, 4)
	for i := 0; i < 3; i++ {
		if err := get(hc, context.Background(), "http://"+addr); err == nil {
			t.Fatal("want dial error")
		}
	}
	if st := c.gate.snapshot(); st.Open != 0 || st.InFlight != 0 {
		t.Fatalf("after failed dials: Open=%d InFlight=%d, want 0/0", st.Open, st.InFlight)
	}
}

// TestPoolGateReconnectCountedOnlyAfterDialSucceeds: after a connection is
// lost, a replacement dial that fails is not a reconnect; only the call that
// obtains a freshly dialed socket counts one.
func TestPoolGateReconnectCountedOnlyAfterDialSucceeds(t *testing.T) {
	srv := newBlockingServer(t, false)
	c, hc := gateClient(t, PoolOverflowFailFast, 0, 4)
	if err := get(hc, context.Background(), srv.URL); err != nil {
		t.Fatal(err)
	}
	<-srv.arrived
	c.pool.CloseIdleConnections()
	if st := c.gate.snapshot(); st.Lost != 1 || st.Reconnects != 0 {
		t.Fatalf("after close: %+v, want Lost 1, Reconnects 0", st)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := "http://" + l.Addr().String()
	_ = l.Close()
	for i := 0; i < 3; i++ {
		if err := get(hc, context.Background(), dead); err == nil {
			t.Fatal("want dial error")
		}
	}
	if st := c.gate.snapshot(); st.Reconnects != 0 || st.Lost != 1 || st.Open != 0 {
		t.Fatalf("after failed redials: %+v, want Reconnects 0, Lost 1, Open 0", st)
	}
	if err := get(hc, context.Background(), srv.URL); err != nil {
		t.Fatal(err)
	}
	<-srv.arrived
	if st := c.gate.snapshot(); st.Reconnects != 1 || st.Lost != 0 {
		t.Fatalf("after successful redial: %+v, want Reconnects 1, Lost 0", st)
	}
}

// The SDK-owned transport is pinned to HTTP/1.1 (one call per connection),
// and the gate times on the wall clock whatever clock is injected.
func TestPoolGateHTTP1AndWallClock(t *testing.T) {
	c := newPoolTestClient(t, map[string]string{}, WithClock(stuckClock{}))
	tr := c.pool.transport()
	if tr.ForceAttemptHTTP2 || tr.TLSNextProto == nil || len(tr.TLSNextProto) != 0 {
		t.Fatalf("HTTP/2 not disabled: force=%v nextProto=%v", tr.ForceAttemptHTTP2, tr.TLSNextProto)
	}
	if _, ok := c.gate.clock.(LiveClock); !ok {
		t.Fatalf("gate clock = %T, want LiveClock", c.gate.clock)
	}
}

type stuckClock struct{ LiveClock }

func (stuckClock) Now() time.Time { return time.Unix(0, 0) }

// trackedGate is a gate that observes its base transport's dials.
func trackedGate(capacity int) *poolGate {
	g := newPoolGate(http.DefaultTransport, LiveClock{}, capacity, PoolOverflowFailFast, 0)
	g.tracking = true
	return g
}

// TestPoolGateUnusedDialClosedCountedOnce: a dialed socket closed before any
// call obtained it (a failed TLS handshake) is accounted once, by the
// reservation's rollback, not again by its close, while another call is live.
func TestPoolGateUnusedDialClosedCountedOnce(t *testing.T) {
	g := trackedGate(2)
	a, _ := g.acquire(context.Background())
	pa := &poolConn{Conn: nopConn{}, gate: g}
	a = g.gotConn(nil, pa, a)
	b, _ := g.acquire(context.Background())
	if a || !b {
		t.Fatalf("reservations = %v %v, want A resolved and B a new connection", a, b)
	}
	pb := &poolConn{Conn: nopConn{}, gate: g}
	_ = pb.Close() // TLS failed: closed before GotConn
	g.release(nil, b)
	st := g.snapshot()
	if st.Open != 1 || st.Lost != 0 || st.Orphaned != 0 || st.InFlight != 1 {
		t.Fatalf("after failed handshake: %+v, want Open 1, Lost 0, Orphaned 0, InFlight 1", st)
	}
	g.release(pa, a)
	if st := g.snapshot(); st.Open != 1 || st.InFlight != 0 || len(g.conns) != 0 {
		t.Fatalf("after healthy release: %+v conns %d", st, len(g.conns))
	}
}

// TestPoolGateRepeatedGotConnRetiresStale: net/http retrying on a stale
// keep-alive connection calls GotConn twice in one RoundTrip; the stale
// association is retired and the replacement accounted as a reconnect.
func TestPoolGateRepeatedGotConnRetiresStale(t *testing.T) {
	g := trackedGate(1)
	reserved, _ := g.acquire(context.Background())
	stale := &poolConn{Conn: nopConn{}, gate: g}
	reserved = g.gotConn(nil, stale, reserved)
	_ = stale.Close()
	fresh := &poolConn{Conn: nopConn{}, gate: g}
	reserved = g.gotConn(stale, fresh, reserved)
	if _, ok := g.conns[stale]; ok {
		t.Fatal("stale connection still associated")
	}
	st := g.snapshot()
	if st.Open != 1 || st.Lost != 0 || st.Orphaned != 0 || st.Reconnects != 1 {
		t.Fatalf("after replacement: %+v, want Open 1, Lost 0, Orphaned 0, Reconnects 1", st)
	}
	g.release(fresh, reserved)
	if st := g.snapshot(); st.InFlight != 0 || st.Open != 1 || len(g.conns) != 0 {
		t.Fatalf("after release: %+v conns %d", st, len(g.conns))
	}
}

// TestPoolGateEarlyResponseDuringUploadIsServerTime: a response that arrives
// while the body is still uploading counts as server time, not queued.
func TestPoolGateEarlyResponseDuringUploadIsServerTime(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(60 * time.Millisecond)
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusRequestEntityTooLarge)
	}))
	defer srv.Close()
	_, hc := gateClient(t, PoolOverflowFailFast, 0, 2)
	pr, pw := io.Pipe()
	go func() { _, _ = pw.Write([]byte("x")) }() // first bytes, then the upload stalls
	defer func() { _ = pw.Close() }()
	var got CallTiming
	ctx := ContextWithCallTimingObserver(context.Background(), func(ct CallTiming) { got = ct })
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL, pr)
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if got.Server < 40*time.Millisecond {
		t.Fatalf("timing = %+v, want the early response's wait as server time", got)
	}
}

// TestPoolGateGrowPublishesTransportFirst: the larger transport is in place
// before the kernel admits calls under the raised cap.
func TestPoolGateGrowPublishesTransportFirst(t *testing.T) {
	c := newPoolTestClient(t, map[string]string{}, WithMaxIdleConnsPerHost(2))
	c.registerWorkerCapacity(8)
	if got, want := c.pool.transport().MaxConnsPerHost, c.gate.snapshot().Connections; got != want || want < 9 {
		t.Fatalf("MaxConnsPerHost = %d, want the kernel's grown connection count %d", got, want)
	}
}

type nopConn struct{ net.Conn }

func (nopConn) Close() error { return nil }

// A base transport that already offers "h2" over ALPN must still speak
// HTTP/1.1 to an HTTP/2-capable TLS server once the gate pins HTTP/1.1.
func TestPoolGateTLSStripsH2FromALPN(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.Proto)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	base := srv.Client().Transport.(*http.Transport).Clone()
	shared := base.TLSClientConfig
	if !slices.Contains(shared.NextProtos, "h2") {
		t.Fatalf("precondition: base NextProtos=%v lacks h2", shared.NextProtos)
	}
	gate := newPoolGate(nil, LiveClock{}, 4, PoolOverflowFailFast, 0)
	st := newSizedTransport(base, gate, false, false)
	gate.base = st
	if !slices.Contains(shared.NextProtos, "h2") {
		t.Fatal("caller's TLS config was mutated")
	}
	if got := st.transport().TLSClientConfig.NextProtos; !slices.Equal(got, []string{"http/1.1"}) {
		t.Fatalf("NextProtos = %v, want [http/1.1]", got)
	}
	resp, err := (&http.Client{Transport: gate}).Get(srv.URL)
	if err != nil {
		t.Fatalf("GET over TLS: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if resp.ProtoMajor != 1 || string(body) != "HTTP/1.1" {
		t.Fatalf("proto = %s, server saw %q; want HTTP/1.1", resp.Proto, body)
	}
}

// steppingClock advances by step on every Now call, modelling a scheduling or
// mutex delay between taking the start time and probing the kernel.
type steppingClock struct {
	LiveClock
	now  time.Time
	step time.Duration
}

func (c *steppingClock) Now() time.Time { c.now = c.now.Add(c.step); return c.now }

// The first acquisition probes the kernel with zero waited time: under BLOCK
// with maxWait=0 an idle pool admits even when the clock moved before the probe.
func TestPoolGateFirstProbePassesZeroWait(t *testing.T) {
	clk := &steppingClock{now: time.Unix(0, 0), step: 5 * time.Millisecond}
	g := newPoolGate(http.DefaultTransport, clk, 1, PoolOverflowBlock, 0)
	if _, err := g.acquire(context.Background()); err != nil {
		t.Fatalf("idle pool rejected first acquisition: %v", err)
	}
}

// TestPoolGateReusedSocketReconcilesReservation: a call that reserved a new
// connection but was handed an already-used socket gives the reservation
// back, so closing that one socket leaves nothing open; and a call that
// reserved nothing but first uses a socket another call dialed counts it.
func TestPoolGateReusedSocketReconcilesReservation(t *testing.T) {
	g := trackedGate(2)
	a, _ := g.acquire(context.Background())
	pa := &poolConn{Conn: nopConn{}, gate: g}
	a0 := a
	a = g.gotConn(nil, pa, a)
	b, _ := g.acquire(context.Background())
	if !a0 || !b {
		t.Fatalf("reservations = %v %v, want both new", a0, b)
	}
	g.release(pa, a)
	b = g.gotConn(nil, pa, b) // B reuses A's socket
	if b {
		t.Fatal("reuse kept the reservation")
	}
	if st := g.snapshot(); st.Open != 1 {
		t.Fatalf("after reuse: Open=%d, want 1", st.Open)
	}
	g.release(pa, b)
	_ = pa.Close()
	if st := g.snapshot(); st.Open != 0 || st.InFlight != 0 {
		t.Fatalf("after close: %+v, want Open 0", st)
	}

	// A socket dialed for one call but first used by another is counted.
	g2 := trackedGate(2)
	g2.state.Open = 0
	pc := &poolConn{Conn: nopConn{}, gate: g2}
	g2.gotConn(nil, pc, false)
	if st := g2.snapshot(); st.Open != 1 {
		t.Fatalf("Open=%d, want 1", st.Open)
	}
}

// TestPoolGateCanceledDialHoldsAdmission: a call canceled while its dial is
// running returns at once, but its admission is held until the detached dial
// finished, so FAIL_FAST still rejects the next call instead of letting it
// queue inside net/http behind MaxConnsPerHost.
func TestPoolGateCanceledDialHoldsAdmission(t *testing.T) {
	g := newPoolGate(nil, LiveClock{}, 1, PoolOverflowFailFast, 0)
	tr := &http.Transport{}
	unblock := make(chan struct{})
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		<-unblock
		return nil, errors.New("dial refused")
	}
	g.trackConnections(tr)
	tr.MaxConnsPerHost = 1
	g.base = tr
	hc := &http.Client{Transport: g}
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- get(hc, ctx, "http://example.invalid") }()
	deadline := time.Now().Add(2 * time.Second)
	for g.snapshot().InFlight == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond) // let the dial start
	cancel()
	if err := <-errc; err == nil {
		t.Fatal("want canceled")
	}
	if _, err := g.acquire(context.Background()); !errors.Is(err, ErrTransportPoolFull) {
		t.Fatalf("second call admitted while the dial holds the slot: %v", err)
	}
	close(unblock)
	for g.snapshot().InFlight != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if st := g.snapshot(); st.InFlight != 0 || st.Open != 0 {
		t.Fatalf("after dial finished: %+v, want released", st)
	}
}

// TestPoolGateCanceledTLSHandshakeIsAborted: TCP connects but the TLS
// handshake stalls; the call's end closes the socket in setup, so the stalled
// handshake neither holds admission nor a net/http slot past the call.
func TestPoolGateCanceledTLSHandshakeIsAborted(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err == nil {
			accepted <- c // never answers the ClientHello
		}
	}()
	g := newPoolGate(nil, LiveClock{}, 1, PoolOverflowFailFast, 0)
	tr := &http.Transport{}
	g.trackConnections(tr)
	tr.MaxConnsPerHost = 1
	g.base = tr
	hc := &http.Client{Transport: g}
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- get(hc, ctx, "https://"+ln.Addr().String()) }()
	var sc net.Conn
	select {
	case sc = <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("no connection")
	}
	time.Sleep(20 * time.Millisecond) // let the handshake start
	cancel()
	if err := <-errc; err == nil {
		t.Fatal("want canceled")
	}
	defer func() { _ = sc.Close() }()
	// The server sees the client drop the stalled handshake.
	_ = sc.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.Copy(io.Discard, sc); err != nil {
		t.Fatalf("stalled socket not closed by the call's end: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for g.snapshot().InFlight != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if st := g.snapshot(); st.InFlight != 0 || st.Open != 0 {
		t.Fatalf("after the call ended: %+v, want released", st)
	}
}

// TestPoolGateSetupHeldUntilGotConn: a dialed socket holds admission through
// every setup step net/http runs on it, with or without a trace hook (proxy
// and origin TLS, CONNECT, SOCKS5), until the call gets it.
func TestPoolGateSetupHeldUntilGotConn(t *testing.T) {
	g := newPoolGate(nil, LiveClock{}, 1, PoolOverflowFailFast, 0)
	d := &callDials{}
	d.start()
	c1, c2 := net.Pipe()
	defer func() { _ = c2.Close() }()
	pc := &poolConn{Conn: c1, gate: g}
	d.awaitSetup(pc, 0)
	released := false
	d.release(func() { released = true })
	if released {
		t.Fatal("released while the socket is in setup")
	}
	d.gotConn(pc)
	if !released {
		t.Fatal("not released once the call got its socket")
	}
	if pc.closed.Load() {
		t.Fatal("own socket closed")
	}
}

// TestPoolGateStalledSOCKSNegotiationHoldsUntilCallEnds: an http target
// behind a SOCKS5 proxy has no TLS handshake; a call canceled during a
// stalled negotiation holds admission while it runs and closes the socket
// when the call ends, so FAIL_FAST never queues the next call inside
// net/http.
func TestPoolGateStalledSOCKSNegotiationHoldsUntilCallEnds(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err == nil {
			accepted <- c // never answers the SOCKS greeting
		}
	}()
	g := newPoolGate(nil, LiveClock{}, 1, PoolOverflowFailFast, 0)
	proxyURL, _ := url.Parse("socks5://" + ln.Addr().String())
	tr := &http.Transport{Proxy: http.ProxyURL(proxyURL)}
	g.trackConnections(tr)
	tr.MaxConnsPerHost = 1
	g.base = tr
	hc := &http.Client{Transport: g}
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- get(hc, ctx, "http://example.com") }()
	var sc net.Conn
	select {
	case sc = <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("no connection")
	}
	defer func() { _ = sc.Close() }()
	time.Sleep(20 * time.Millisecond) // let the negotiation start
	if _, err := g.acquire(context.Background()); !errors.Is(err, ErrTransportPoolFull) {
		t.Fatalf("second call admitted during the SOCKS negotiation: %v", err)
	}
	cancel()
	if err := <-errc; err == nil {
		t.Fatal("want canceled")
	}
	_ = sc.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.Copy(io.Discard, sc); err != nil {
		t.Fatalf("stalled SOCKS socket not closed by the call's end: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for g.snapshot().InFlight != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if st := g.snapshot(); st.InFlight != 0 || st.Open != 0 {
		t.Fatalf("after the call ended: %+v, want released", st)
	}
}

// TestPoolGateAbandonedSetupThenStaleRedial: a speculative socket abandoned
// mid-setup (e.g. between an https proxy's and the origin's handshake) must
// not consume the replacement dial's accounting after a stale reused socket:
// the replacement is released as soon as the call gets it.
func TestPoolGateAbandonedSetupThenStaleRedial(t *testing.T) {
	g := newPoolGate(nil, LiveClock{}, 2, PoolOverflowFailFast, 0)
	d := &callDials{}
	d.getConn()
	_, e1, _ := d.dialStarted(func() {})
	a1, a2 := net.Pipe()
	defer func() { _ = a2.Close() }()
	spec := &poolConn{Conn: a1, gate: g}
	d.awaitSetup(spec, e1)
	r1, r2 := net.Pipe()
	defer func() { _ = r1.Close() }()
	defer func() { _ = r2.Close() }()
	d.gotConn(&poolConn{Conn: r1, gate: g}) // reused a socket that is stale
	if !spec.closed.Load() {
		t.Fatal("speculative socket in setup not closed")
	}
	d.getConn()
	_, e2, ok := d.dialStarted(func() {})
	if !ok {
		t.Fatal("replacement dial refused")
	}
	b1, b2 := net.Pipe()
	defer func() { _ = b2.Close() }()
	repl := &poolConn{Conn: b1, gate: g}
	d.awaitSetup(repl, e2)
	d.gotConn(repl)
	released := false
	d.release(func() { released = true })
	if !released {
		t.Fatal("replacement dial still holds admission after the call got it")
	}
}

// TestPoolGateEndAbandonsDials: the call's end cancels its running dials,
// closes its sockets in setup and refuses later dials.
func TestPoolGateEndAbandonsDials(t *testing.T) {
	g := newPoolGate(nil, LiveClock{}, 2, PoolOverflowFailFast, 0)
	d := &callDials{}
	canceled := false
	id, _, _ := d.dialStarted(func() { canceled = true })
	d.start()
	c1, c2 := net.Pipe()
	defer func() { _ = c2.Close() }()
	pc := &poolConn{Conn: c1, gate: g}
	d.awaitSetup(pc, 0)
	d.end()
	if !canceled || !pc.closed.Load() {
		t.Fatalf("canceled=%v closed=%v, want both", canceled, pc.closed.Load())
	}
	d.dialEnded(id)
	d.finish()
	released := false
	d.release(func() { released = true })
	if !released {
		t.Fatal("admission held after the call ended")
	}
	if _, _, ok := d.dialStarted(func() {}); ok {
		t.Fatal("dial started after the call ended")
	}
	late1, late2 := net.Pipe()
	defer func() { _ = late2.Close() }()
	late := &poolConn{Conn: late1, gate: g}
	d.start()
	d.awaitSetup(late, 0)
	if !late.closed.Load() {
		t.Fatal("socket dialed after the call ended kept")
	}
}

// TestPoolGateReuseAbandonsSpeculativeDials: a call handed a socket it did
// not dial abandons its running and handshaking dials, so they hold no
// MaxConnsPerHost slot the kernel does not count; a dial starting after that
// is refused.
func TestPoolGateReuseAbandonsSpeculativeDials(t *testing.T) {
	g := newPoolGate(nil, LiveClock{}, 2, PoolOverflowFailFast, 0)
	d := &callDials{}
	canceled := false
	id, _, ok := d.dialStarted(func() { canceled = true })
	if !ok {
		t.Fatal("dial refused")
	}
	d.start() // a second dial, past TCP, in its handshake
	c1, c2 := net.Pipe()
	defer func() { _ = c2.Close() }()
	pending := &poolConn{Conn: c1, gate: g}
	d.awaitSetup(pending, 0)
	r1, r2 := net.Pipe()
	defer func() { _ = r1.Close() }()
	defer func() { _ = r2.Close() }()
	d.gotConn(&poolConn{Conn: r1, gate: g}) // reused another call's socket
	if !canceled {
		t.Fatal("running speculative dial not canceled")
	}
	if !pending.closed.Load() {
		t.Fatal("handshaking speculative socket not closed")
	}
	d.dialEnded(id)
	d.finish() // the canceled dial returns its error
	released := false
	d.release(func() { released = true })
	if !released {
		t.Fatal("admission still held by abandoned dials")
	}
	if _, _, ok := d.dialStarted(func() {}); ok {
		t.Fatal("dial started after the call reused a socket")
	}
}

// TestPoolGateRedialAfterReuseIsAllowed: net/http acquires a connection
// again (GetConn) when a reused keep-alive socket was stale; the replacement
// dial of that new acquisition must run, while a dial of the abandoned
// acquisition that finishes late is still dropped.
func TestPoolGateRedialAfterReuseIsAllowed(t *testing.T) {
	g := newPoolGate(nil, LiveClock{}, 2, PoolOverflowFailFast, 0)
	d := &callDials{}
	d.getConn()
	oldID, oldEpoch, ok := d.dialStarted(func() {})
	if !ok {
		t.Fatal("dial refused")
	}
	r1, r2 := net.Pipe()
	defer func() { _ = r1.Close() }()
	defer func() { _ = r2.Close() }()
	d.gotConn(&poolConn{Conn: r1, gate: g}) // reused a stale socket
	d.getConn()                             // net/http retries the acquisition
	id, _, ok := d.dialStarted(func() {})
	if !ok {
		t.Fatal("replacement dial after a stale reused socket refused")
	}
	d.dialEnded(id)
	// The abandoned acquisition's dial completes late: it is dropped.
	d.dialEnded(oldID)
	c1, c2 := net.Pipe()
	defer func() { _ = c2.Close() }()
	late := &poolConn{Conn: c1, gate: g}
	d.awaitSetup(late, oldEpoch)
	if !late.closed.Load() {
		t.Fatal("late speculative socket of the abandoned acquisition kept")
	}
}

// TestPoolGateAwaitHandshakeRacesReuse: the close-side finisher is set before
// the socket is published, so a concurrent reuse closing it always releases
// the dial (run with -race).
func TestPoolGateAwaitHandshakeRacesReuse(t *testing.T) {
	g := newPoolGate(nil, LiveClock{}, 2, PoolOverflowFailFast, 0)
	for i := 0; i < 200; i++ {
		d := &callDials{}
		d.start()
		c1, c2 := net.Pipe()
		pc := &poolConn{Conn: c1, gate: g}
		r1, r2 := net.Pipe()
		done := make(chan struct{})
		go func() { d.gotConn(&poolConn{Conn: r1, gate: g}); close(done) }()
		d.awaitSetup(pc, 0)
		<-done
		if !pc.closed.Load() {
			_ = pc.Close()
		}
		released := false
		d.release(func() { released = true })
		if !released {
			t.Fatal("dial finisher skipped when reuse raced publication")
		}
		_ = c2.Close()
		_ = r1.Close()
		_ = r2.Close()
	}
}

// TestPoolGateHandoffClaimsAnotherCallsSetupSocket: net/http can hand call A's
// dialed socket to call B. B claims it from A's setup, so A's later
// abandonment (its own reuse, or its end) never closes B's connection, and A's
// admission hold for it ends.
func TestPoolGateHandoffClaimsAnotherCallsSetupSocket(t *testing.T) {
	for _, abandon := range []string{"reuse", "end"} {
		t.Run(abandon, func(t *testing.T) {
			g := newPoolGate(nil, LiveClock{}, 2, PoolOverflowFailFast, 0)
			a, b := &callDials{}, &callDials{}
			a.start()
			c1, c2 := net.Pipe()
			defer func() { _ = c2.Close() }()
			pc := &poolConn{Conn: c1, gate: g}
			a.awaitSetup(pc, 0)
			b.gotConn(pc) // B obtains A's dialed socket
			if abandon == "reuse" {
				r1, r2 := net.Pipe()
				defer func() { _ = r1.Close() }()
				defer func() { _ = r2.Close() }()
				a.gotConn(&poolConn{Conn: r1, gate: g})
			} else {
				a.end()
			}
			if pc.closed.Load() {
				t.Fatal("A's abandonment closed the socket B obtained")
			}
			released := false
			a.release(func() { released = true })
			if !released {
				t.Fatal("A still holds admission for a socket B obtained")
			}
			_ = pc.Close()
		})
	}
}

// TestPoolGateHandoffDuringAbandonKeepsSocket: B can obtain A's socket after
// A's abandonment copied it to its closing list but before it closes. The
// per-socket handoff decision keeps it open, and A's hold still ends. The
// concurrent variant races the two directly (run with -race): whichever wins,
// a handed socket is never closed and A's admission is always released.
func TestPoolGateHandoffDuringAbandonKeepsSocket(t *testing.T) {
	t.Run("window", func(t *testing.T) {
		g := newPoolGate(nil, LiveClock{}, 2, PoolOverflowFailFast, 0)
		a := &callDials{}
		a.start()
		c1, c2 := net.Pipe()
		defer func() { _ = c2.Close() }()
		pc := &poolConn{Conn: c1, gate: g}
		a.awaitSetup(pc, 0)
		// B's GotConn decided ownership, but has not claimed from A's setup
		// yet: A's abandonment takes its snapshot in this window.
		pc.handoff.Store(handoffHanded)
		a.end()
		if pc.closed.Load() {
			t.Fatal("A's abandonment closed a socket B already obtained")
		}
		released := false
		a.release(func() { released = true })
		if !released {
			t.Fatal("A still holds admission for a socket B obtained")
		}
		_ = pc.Close()
	})
	t.Run("concurrent", func(t *testing.T) {
		g := newPoolGate(nil, LiveClock{}, 2, PoolOverflowFailFast, 0)
		for i := 0; i < 200; i++ {
			a, b := &callDials{}, &callDials{}
			a.start()
			c1, c2 := net.Pipe()
			pc := &poolConn{Conn: c1, gate: g}
			a.awaitSetup(pc, 0)
			done := make(chan struct{})
			go func() { b.gotConn(pc); close(done) }()
			a.end()
			<-done
			if pc.handoff.Load() == handoffHanded && pc.closed.Load() {
				t.Fatal("a socket handed to B was closed by A's abandonment")
			}
			released := false
			a.release(func() { released = true })
			if !released {
				t.Fatal("A's admission hold leaked")
			}
			_ = pc.Close()
			_ = c2.Close()
		}
	})
}

// TestPoolGateBoundedByCallerMaxConnsPerHost: a caller transport with
// MaxConnsPerHost caps admission, initially and through worker growth, so a
// call past it fails fast instead of queuing inside net/http.
func TestPoolGateBoundedByCallerMaxConnsPerHost(t *testing.T) {
	g := newPoolGate(nil, LiveClock{}, 256, PoolOverflowFailFast, 0)
	g.bound(1)
	if c := g.snapshot().Cap; c != 1 {
		t.Fatalf("initial cap = %d, want 1", c)
	}
	if n := g.connectionsFor(64); n != 1 {
		t.Fatalf("connectionsFor(64) = %d, want 1", n)
	}
	if n := g.resize(64); n != 1 || g.snapshot().Cap != 1 {
		t.Fatalf("resize(64) grew past the transport limit: %d", n)
	}
	u := newPoolGate(nil, LiveClock{}, 4, PoolOverflowFailFast, 0)
	u.bound(0)
	if n := u.resize(8); n != 8 {
		t.Fatalf("unbounded resize = %d, want 8", n)
	}
}

// TestPoolGateIdleCloseBeforeFirstGotConn: the call was admitted onto an idle
// connection, which closed before net/http handed the call a socket. The
// kernel orphans the pending call on that close; the fresh replacement socket
// must clear that orphan and count as a reconnect, or the busy stream is
// reported idle and the lost connection retained.
func TestPoolGateIdleCloseBeforeFirstGotConn(t *testing.T) {
	g := trackedGate(1)
	r0, _ := g.acquire(context.Background())
	idle := &poolConn{Conn: nopConn{}, gate: g}
	r0 = g.gotConn(nil, idle, r0)
	g.release(idle, r0) // idle is now an idle keep-alive connection

	reserved, _ := g.acquire(context.Background())
	if reserved {
		t.Fatal("admission onto an idle stream reserved a new connection")
	}
	_ = idle.Close() // idle close after admission, before the first GotConn
	fresh := &poolConn{Conn: nopConn{}, gate: g}
	reserved = g.gotConn(nil, fresh, reserved)
	st := g.snapshot()
	if st.Open != 1 || st.Lost != 0 || st.Orphaned != 0 || st.Reconnects != 1 || st.IdleStreams() != 0 {
		t.Fatalf("after replacement: %+v idle %d, want Open 1, Lost 0, Orphaned 0, Reconnects 1, idle 0", st, st.IdleStreams())
	}
	g.release(fresh, reserved)
	if st := g.snapshot(); st.InFlight != 0 || st.Orphaned != 0 || st.Open != 1 || len(g.conns) != 0 {
		t.Fatalf("after release: %+v conns %d", st, len(g.conns))
	}
}

// TestPoolGateIdleCloseBeforeDialFails: as above, but the replacement dial
// fails, so the call ends without a connection; its kernel orphan must not
// outlive it.
func TestPoolGateIdleCloseBeforeDialFails(t *testing.T) {
	g := trackedGate(1)
	r0, _ := g.acquire(context.Background())
	idle := &poolConn{Conn: nopConn{}, gate: g}
	r0 = g.gotConn(nil, idle, r0)
	g.release(idle, r0)
	reserved, _ := g.acquire(context.Background())
	_ = idle.Close()
	g.release(nil, reserved)
	if st := g.snapshot(); st.InFlight != 0 || st.Orphaned != 0 || st.Open != 0 || st.Lost != 1 {
		t.Fatalf("after failed redial: %+v", st)
	}
}

// TestPoolGateReplacementDuringDelayedCloseNotification: at cap 1, a
// replacement is acquired while the close notification of the only (idle)
// connection is delayed. Close publishes closed and the kernel's close
// accounting in one critical section, so the replacement sees the close
// fully counted: the fresh socket is the one open connection and nothing
// is orphaned.
func TestPoolGateReplacementDuringDelayedCloseNotification(t *testing.T) {
	g := trackedGate(1)
	r0, _ := g.acquire(context.Background())
	idle := &poolConn{Conn: nopConn{}, gate: g}
	r0 = g.gotConn(nil, idle, r0)
	g.release(idle, r0)

	var reserved bool
	var fresh *poolConn
	hook := func() {
		var err error
		reserved, err = g.acquire(context.Background())
		if err != nil {
			t.Errorf("replacement acquire: %v", err)
			return
		}
		fresh = &poolConn{Conn: nopConn{}, gate: g}
		reserved = g.gotConn(nil, fresh, reserved)
	}
	idle.established = hook
	_ = idle.Close()
	if fresh == nil {
		t.Fatal("replacement not acquired")
	}
	if st := g.snapshot(); st.Open != 1 || st.InFlight != 1 || st.Orphaned != 0 || st.IdleStreams() != 0 {
		t.Fatalf("during replacement: %+v idle %d, want Open 1, InFlight 1, Orphaned 0, idle 0", st, st.IdleStreams())
	}
	g.release(fresh, reserved)
	if st := g.snapshot(); st.InFlight != 0 || st.Orphaned != 0 || st.Open != 1 {
		t.Fatalf("after release: %+v", st)
	}
}

// trackedDialer returns a transport whose dials report to g, with a base dial
// that waits for release before connecting (ignoring cancellation, as a dial
// net/http detached from its request can complete late).
func trackedDialer(g *poolGate, release <-chan struct{}) *http.Transport {
	tr := &http.Transport{}
	var first atomic.Bool
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if first.CompareAndSwap(false, true) {
			<-release
		}
		return (&net.Dialer{}).DialContext(context.Background(), network, addr)
	}
	g.trackConnections(tr)
	return tr
}

func waitDialing(d *callDials) {
	for {
		d.mu.Lock()
		n := len(d.dialing)
		d.mu.Unlock()
		if n == 1 {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// TestPoolGateAbandonedDialFailsInsteadOfReturningClosedSocket: a dial that
// completes after its call ended fails with errSpeculativeDialAbandoned and
// releases admission exactly once, both when the abandonment precedes
// awaitSetup and when it lands after awaitSetup registered the socket.
func TestPoolGateAbandonedDialFailsInsteadOfReturningClosedSocket(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	addr := srv.Listener.Addr().String()
	for _, late := range []bool{false, true} {
		g := newPoolGate(nil, LiveClock{}, 2, PoolOverflowFailFast, 0)
		release := make(chan struct{})
		tr := trackedDialer(g, release)
		d := &callDials{}
		ctx := context.WithValue(context.Background(), callDialsKey{}, d)
		type res struct {
			c   net.Conn
			err error
		}
		out := make(chan res, 1)
		if late {
			testHookAfterAwaitSetup = d.end
		}
		go func() {
			c, err := tr.DialContext(ctx, "tcp", addr)
			out <- res{c, err}
		}()
		if !late {
			waitDialing(d)
			d.end()
		}
		close(release)
		r := <-out
		testHookAfterAwaitSetup = nil
		if !errors.Is(r.err, errSpeculativeDialAbandoned) || r.c != nil {
			t.Fatalf("late=%v: got (%v, %v), want errSpeculativeDialAbandoned", late, r.c, r.err)
		}
		d.mu.Lock()
		running := d.running
		d.mu.Unlock()
		if running != 0 {
			t.Fatalf("late=%v: running = %d, want 0 (released exactly once)", late, running)
		}
		released := 0
		d.release(func() { released++ })
		if released != 1 {
			t.Fatalf("late=%v: admission not released", late)
		}
	}
}

// TestPoolGateLateAbandonedDialDoesNotFailWaitingRequest: a call's dial
// completes after the call ended while another request waits for the host's
// only connection slot; that request must get a working connection.
func TestPoolGateLateAbandonedDialDoesNotFailWaitingRequest(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	defer srv.Close()
	g := newPoolGate(nil, LiveClock{}, 2, PoolOverflowFailFast, 0)
	release := make(chan struct{})
	tr := trackedDialer(g, release)
	tr.MaxConnsPerHost = 1
	defer tr.CloseIdleConnections()
	hc := &http.Client{Transport: tr}

	d := &callDials{}
	actx, cancel := context.WithCancel(context.WithValue(context.Background(), callDialsKey{}, d))
	aDone := make(chan struct{})
	go func() {
		defer close(aDone)
		req, _ := http.NewRequestWithContext(actx, http.MethodGet, srv.URL, nil)
		if resp, err := hc.Do(req); err == nil {
			_ = resp.Body.Close()
		}
	}()
	waitDialing(d)
	bDone := make(chan error, 1)
	go func() {
		ctx, c := context.WithTimeout(context.Background(), 5*time.Second)
		defer c()
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
		resp, err := hc.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		bDone <- err
	}()
	time.Sleep(50 * time.Millisecond) // B queues for the host's slot
	cancel()
	<-aDone
	d.end()
	close(release)
	if err := <-bDone; err != nil {
		t.Fatalf("waiting request failed: %v", err)
	}
}

// start counts a running dial without registering a cancel (tests only).
func (d *callDials) start() {
	d.mu.Lock()
	d.running++
	d.mu.Unlock()
}

// TestPoolGateDialStartedCountsRunningAtOnce: a release landing between
// dialStarted and the dial itself must wait for that dial, or admission is
// released while the dial still holds a MaxConnsPerHost slot.
func TestPoolGateDialStartedCountsRunningAtOnce(t *testing.T) {
	d := &callDials{}
	id, _, ok := d.dialStarted(func() {})
	if !ok {
		t.Fatal("dial refused")
	}
	released := false
	d.end() // the call is canceled before the dial runs
	d.release(func() { released = true })
	if released {
		t.Fatal("admission released while the registered dial was still running")
	}
	d.dialEnded(id)
	d.finish()
	if !released {
		t.Fatal("admission not released once the dial finished")
	}
}

// TestPoolGateReservedSocketClosedBeforeGotConn: the socket a call reserved
// closes before net/http hands it over (close -> GotConn -> release); the
// reservation is reconciled exactly once.
func TestPoolGateReservedSocketClosedBeforeGotConn(t *testing.T) {
	g := trackedGate(1)
	reserved, _ := g.acquire(context.Background())
	if !reserved {
		t.Fatal("first call did not reserve a connection")
	}
	pc := &poolConn{Conn: nopConn{}, gate: g}
	_ = pc.Close()
	reserved = g.gotConn(nil, pc, reserved)
	if reserved {
		t.Fatal("reservation kept for a socket closed before GotConn")
	}
	g.release(pc, reserved)
	if st := g.snapshot(); st.Open != 0 || st.InFlight != 0 || st.Orphaned != 0 || len(g.conns) != 0 {
		t.Fatalf("after release: %+v conns %d, want Open 0, InFlight 0", st, len(g.conns))
	}
	// The next call dials a new connection and is accounted for it.
	r2, _ := g.acquire(context.Background())
	if !r2 {
		t.Fatal("next call did not reserve a new connection")
	}
	p2 := &poolConn{Conn: nopConn{}, gate: g}
	r2 = g.gotConn(nil, p2, r2)
	g.release(p2, r2)
	if st := g.snapshot(); st.Open != 1 || st.InFlight != 0 {
		t.Fatalf("after reconnect: %+v, want Open 1", st)
	}
}

// assertOpenMatchesLive checks the derived invariant: Open counts exactly the
// tracked live sockets plus the outstanding reservations.
func assertOpenMatchesLive(t *testing.T, g *poolGate, want int) {
	t.Helper()
	st := g.snapshot()
	g.mu.Lock()
	live, res := len(g.live), g.reserves
	g.mu.Unlock()
	if st.Open != want || st.Open != min(live+res, st.Connections) {
		t.Fatalf("Open=%d (live %d, reserves %d), want %d", st.Open, live, res, want)
	}
}

// TestPoolGateClosedReplacementNotCounted: a stale socket is replaced by one
// that closes before its GotConn; the closed replacement must not be counted
// open, so after release nothing is open.
func TestPoolGateClosedReplacementNotCounted(t *testing.T) {
	g := trackedGate(1)
	reserved, _ := g.acquire(context.Background())
	stale := &poolConn{Conn: nopConn{}, gate: g}
	reserved = g.gotConn(nil, stale, reserved)
	_ = stale.Close()
	repl := &poolConn{Conn: nopConn{}, gate: g}
	_ = repl.Close() // closes before its GotConn
	reserved = g.gotConn(stale, repl, reserved)
	assertOpenMatchesLive(t, g, 0)
	g.release(repl, reserved)
	if st := g.snapshot(); st.InFlight != 0 || st.Orphaned != 0 || st.Reconnects != 0 || len(g.conns) != 0 {
		t.Fatalf("after release: %+v conns %d, want nothing open or reconnected", st, len(g.conns))
	}
	assertOpenMatchesLive(t, g, 0)
}

// TestPoolGateOutOfOrderGotConnKeepsOpenExact: with cap 2 and one idle
// socket, A is admitted onto the idle stream and B reserves a new connection;
// net/http hands B the idle socket and A a fresh one, and B's GotConn
// reconciles last. Both live sockets must stay counted.
func TestPoolGateOutOfOrderGotConnKeepsOpenExact(t *testing.T) {
	g := trackedGate(2)
	r0, _ := g.acquire(context.Background())
	idle := &poolConn{Conn: nopConn{}, gate: g}
	r0 = g.gotConn(nil, idle, r0)
	g.release(idle, r0)
	assertOpenMatchesLive(t, g, 1)

	a, _ := g.acquire(context.Background())
	b, _ := g.acquire(context.Background())
	if a || !b {
		t.Fatalf("reservations = %v %v, want A on the idle stream, B a new connection", a, b)
	}
	fresh := &poolConn{Conn: nopConn{}, gate: g}
	a = g.gotConn(nil, fresh, a) // A first, on a fresh socket
	b = g.gotConn(nil, idle, b)  // B reconciles last, on the idle one
	assertOpenMatchesLive(t, g, 2)
	g.release(fresh, a)
	g.release(idle, b)
	assertOpenMatchesLive(t, g, 2)
	_ = fresh.Close()
	assertOpenMatchesLive(t, g, 1)
	_ = idle.Close()
	assertOpenMatchesLive(t, g, 0)
}

// TestPoolGateRetiresIdleSocketBeforeServerKeepAlive reproduces a server that
// advertises Keep-Alive: timeout=1 and closes an idle socket 2 s after a
// response (Node's keep-alive timeout plus its 1 s buffer), with the next
// single-attempt POST about 2 s later. Reusing that socket races the
// server's close and surfaces EOF; the gate must retire it first.
func TestPoolGateRetiresIdleSocketBeforeServerKeepAlive(t *testing.T) {
	if testing.Short() {
		t.Skip("timing test")
	}
	const pairs = 16
	var fails atomic.Int32
	var wg sync.WaitGroup
	for k := 0; k < pairs; k++ {
		wg.Add(1)
		go func(k int) {
			defer wg.Done()
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Keep-Alive", "timeout=1")
				_, _ = w.Write([]byte(`{"jobs":[]}`))
			}))
			srv.Config.ConnState = func(c net.Conn, st http.ConnState) {
				if st == http.StateIdle {
					time.AfterFunc(2*time.Second, func() { _ = c.Close() })
				}
			}
			srv.Start()
			defer srv.Close()
			_, hc := gateClient(t, PoolOverflowFailFast, 0, 4)
			for i := 0; i < 2; i++ {
				req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v2/jobs/activation", strings.NewReader(`{}`))
				resp, err := hc.Do(req)
				if err != nil {
					fails.Add(1)
					t.Errorf("pair %d call %d: %v", k, i, err)
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				time.Sleep(2*time.Second + time.Duration(k%8-4)*time.Millisecond)
			}
		}(k)
	}
	wg.Wait()
}

func TestKeepAliveTimeoutParse(t *testing.T) {
	for in, want := range map[string]time.Duration{"timeout=5": 5 * time.Second, "max=100, timeout=1": time.Second, " Timeout = 2 ": 2 * time.Second} {
		h := http.Header{"Keep-Alive": {in}}
		if got, ok := keepAliveTimeout(h); !ok || got != want {
			t.Errorf("%q: %v %v, want %v", in, got, ok, want)
		}
	}
	for _, in := range []string{"", "max=5", "timeout=x", "timeout=-1"} {
		if _, ok := keepAliveTimeout(http.Header{"Keep-Alive": {in}}); ok {
			t.Errorf("%q parsed", in)
		}
	}
}

// A call that obtains an idle socket after the gate decided to retire it, but
// before the close, must not be aborted: its write fails with nothing sent,
// so net/http replays it (POST body via GetBody) on a new socket, and the
// server sees it once.
func TestPoolGateRetiringIdleSocketReplaysRacingCall(t *testing.T) {
	var reqs, conns atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if string(b) != `{"n":1}` {
			t.Errorf("body = %q", b)
		}
		reqs.Add(1)
		w.Header().Set("Keep-Alive", "timeout=1")
		_, _ = w.Write([]byte(`{"jobs":[]}`))
	}))
	srv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()
	c, hc := gateClient(t, PoolOverflowFailFast, 0, 4)
	post := func() error {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v2/jobs/activation", strings.NewReader(`{"n":1}`))
		resp, err := hc.Do(req)
		if err != nil {
			return err
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.Body.Close()
	}
	raced := make(chan error, 1)
	var once sync.Once
	c.gate.testHookIdleRetiring = func() {
		once.Do(func() { raced <- post() })
	}
	if err := post(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-raced:
		if err != nil {
			t.Fatalf("racing call aborted: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("idle socket never retired")
	}
	if got := reqs.Load(); got != 2 {
		t.Fatalf("server saw %d requests, want 2 (racing call once)", got)
	}
	if got := conns.Load(); got != 2 {
		t.Fatalf("server saw %d connections, want 2 (racing call on a new socket)", got)
	}
}

// A socket its dialing call abandoned (handoffClosing) is being closed by the
// pool: a Write racing that close must fail with nothing written.
func TestPoolConnWriteFailsWhenHandoffClosing(t *testing.T) {
	a, b := net.Pipe()
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()
	pc := &poolConn{Conn: a}
	if !pc.handoff.CompareAndSwap(handoffSetup, handoffClosing) {
		t.Fatal("handoff CAS failed")
	}
	n, err := pc.Write([]byte("GET / HTTP/1.1\r\n"))
	if n != 0 || !errors.Is(err, errConnRetired) {
		t.Fatalf("Write = %d, %v; want 0, errConnRetired", n, err)
	}
}

// lostSocketGate is a tracked cap-2 gate whose one connection was lost.
func lostSocketGate(t *testing.T) *poolGate {
	t.Helper()
	g := trackedGate(2)
	r, _ := g.acquire(context.Background())
	old := &poolConn{Conn: nopConn{}, gate: g}
	r = g.gotConn(nil, old, r)
	g.release(old, r)
	_ = old.Close()
	if st := g.snapshot(); st.Lost != 1 {
		t.Fatalf("after close: %+v, want Lost 1", st)
	}
	return g
}

func wantReconnected(t *testing.T, name string, g *poolGate) {
	t.Helper()
	if st := g.snapshot(); st.Lost != 0 || st.Reconnects != 1 || g.reserves != 0 {
		t.Fatalf("%s: %+v reserves %d, want Lost 0, Reconnects 1, reserves 0", name, st, g.reserves)
	}
}

// TestPoolGateAdmissionNeverCountsReconnect: admission leaves Lost and
// Reconnects alone; only obtaining a fresh live socket counts a reconnect.
func TestPoolGateAdmissionNeverCountsReconnect(t *testing.T) {
	g := lostSocketGate(t)
	r, _ := g.acquire(context.Background())
	if st := g.snapshot(); st.Lost != 1 || st.Reconnects != 0 {
		t.Fatalf("after admission: %+v, want Lost 1, Reconnects 0", st)
	}
	pc := &poolConn{Conn: nopConn{}, gate: g}
	r = g.gotConn(nil, pc, r)
	g.release(pc, r)
	wantReconnected(t, "normal reconnect", g)
}

// TestPoolGateReconnectFailedDialOrder: at cap 2 with one lost socket, two
// calls reserve new connections; one dial fails before or after the other
// succeeds. Either order replaces the lost socket exactly once.
func TestPoolGateReconnectFailedDialOrder(t *testing.T) {
	for _, failFirst := range []bool{true, false} {
		g := lostSocketGate(t)
		x, _ := g.acquire(context.Background())
		y, _ := g.acquire(context.Background())
		if failFirst {
			g.release(nil, y)
		}
		pc := &poolConn{Conn: nopConn{}, gate: g}
		x = g.gotConn(nil, pc, x)
		if !failFirst {
			g.release(nil, y)
		}
		g.release(pc, x)
		wantReconnected(t, fmt.Sprintf("failFirst=%v", failFirst), g)
	}
}

// TestPoolGateReconnectOutOfOrderHandoff: at cap 2 with one idle and one lost
// socket, A is admitted without a reservation and B with one; A takes a fresh
// socket first and B then takes the idle one. The lost socket is still
// replaced exactly once.
func TestPoolGateReconnectOutOfOrderHandoff(t *testing.T) {
	g := trackedGate(2)
	r1, _ := g.acquire(context.Background())
	idle := &poolConn{Conn: nopConn{}, gate: g}
	r1 = g.gotConn(nil, idle, r1)
	r2, _ := g.acquire(context.Background())
	lost := &poolConn{Conn: nopConn{}, gate: g}
	r2 = g.gotConn(nil, lost, r2)
	g.release(idle, r1)
	g.release(lost, r2)
	_ = lost.Close()
	if st := g.snapshot(); st.Lost != 1 {
		t.Fatalf("setup: %+v, want Lost 1", st)
	}
	a, _ := g.acquire(context.Background())
	b, _ := g.acquire(context.Background())
	fresh := &poolConn{Conn: nopConn{}, gate: g}
	a = g.gotConn(nil, fresh, a)
	b = g.gotConn(nil, idle, b)
	g.release(fresh, a)
	g.release(idle, b)
	wantReconnected(t, "out-of-order hand-off", g)
	if st := g.snapshot(); st.Open != 2 {
		t.Fatalf("Open = %d, want 2", st.Open)
	}
}

// TestPoolGateAdmissionCheckRefusesUnsent: a request whose admission check
// fails once its slot is granted (a job command that waited past its cutoff)
// is not forwarded, and its slot is released.
func TestPoolGateAdmissionCheckRefusesUnsent(t *testing.T) {
	var sent int
	g := newPoolGate(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		sent++
		return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody, Request: r}, nil
	}), LiveClock{}, 1, PoolOverflowBlock, time.Second)
	cutoff := errors.New("cutoff")
	ctx := retry.WithAdmissionCheck(context.Background(), func() error { return cutoff })
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://example.invalid/v2/jobs/1/failure", strings.NewReader("{}"))
	_, err := g.RoundTrip(req)
	if !errors.Is(err, cutoff) || !retry.IsTerminalError(err) || sent != 0 {
		t.Fatalf("err = %v sent = %d, want a terminal refusal and nothing sent", err, sent)
	}
	if st := g.snapshot(); st.InFlight != 0 {
		t.Fatalf("slot not released: %+v", st)
	}
}
