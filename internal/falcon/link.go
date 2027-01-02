package falcon

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

// heartbeatFrame is the client's reply to a server heartbeat, keeping the
// gateway's phantom-connection reaper from dropping an otherwise-idle socket.
var heartbeatFrame = []byte(`{"type":"heartbeat"}`)

const (
	// defaultHeartbeatMs is the assumed heartbeat cadence before the gateway's
	// Welcome advertises the real one. Mirrors the gateway default.
	defaultHeartbeatMs = 15_000
	// idleHeartbeatMult is the missed-heartbeat tolerance before a silent link is
	// declared dead. Matches the gateway's own reaper (3 × heartbeat), so client
	// and server agree on when a quiet link is actually gone.
	idleHeartbeatMult = 3
	// maxFrameBytes caps a single command-stream frame. Job payloads may carry
	// large variable sets, so this is generous relative to the ws default.
	maxFrameBytes = 1 << 24 // 16 MiB
)

// falconDialTimeout bounds a single connection handshake so a hung TCP/TLS dial
// (e.g. a blackholed endpoint) can't stall the supervisor and block failover.
const falconDialTimeout = 10 * time.Second

// errLinkReconnecting / errLinkClosed are returned by SupervisedLink.send while
// the link has no live socket.
var (
	errLinkReconnecting = errors.New("camunda: falcon stream reconnecting")
	errLinkClosed       = errors.New("camunda: falcon stream closed")
)

// Dialer opens command-stream WebSocket connections. It carries the SDK's HTTP
// client (whose transport supplies TLS material for wss://) and an optional
// header provider yielding fresh auth headers per dial (e.g. an OAuth bearer).
// Injecting these keeps the falcon package a stdlib+websocket leaf, free of any
// dependency on the SDK's internal auth or transport packages.
type Dialer struct {
	HTTPClient *http.Client
	// Header, when non-nil, is called before each dial to obtain request headers
	// (typically Authorization). A returned error aborts the dial.
	Header func(ctx context.Context) (http.Header, error)
	// Random picks which endpoint to dial on (re)connect, and draws the wait
	// between reconnects. Required.
	Random Random
	// Clock times the wait between reconnects; nil means real time.
	Clock Clock
	// dialFn is a test seam; nil means dial a real WebSocket.
	dialFn func(ctx context.Context, url string, opts *websocket.DialOptions) (*websocket.Conn, error)
}

// Random is the part of the SDK random source falcon needs. Declared here so the
// package stays a leaf; the injected source satisfies it structurally.
type Random interface {
	Float64() float64
}

// Clock is the part of the SDK clock falcon needs, declared here for the same
// reason as Random.
type Clock interface {
	Now() time.Time
	Sleep(ctx context.Context, d time.Duration) error
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() } //nolint:forbidigo // the default when no clock is injected

func (realClock) Sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d) //nolint:forbidigo // the default when no clock is injected
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (d *Dialer) clock() Clock {
	if d.Clock == nil {
		return realClock{}
	}
	return d.Clock
}

// linkEpoch is the origin of the kernel's millisecond readings. It does not
// bound them: LinkNowMs wraps each reading into the kernel's range.
var linkEpoch = realClock{}.Now()

// LinkNowMs is c's reading as the link machine (contract.FalconLink) takes it:
// milliseconds wrapped into 0..contract.GateMsLast, which fits an int on every
// platform. A clock before linkEpoch wraps into the same range.
func LinkNowMs(c Clock) int {
	const period = int64(contract.GateMsLast) + 1
	ms := c.Now().Sub(linkEpoch).Milliseconds() % period
	if ms < 0 {
		ms += period
	}
	return int(ms)
}

// baseFrame carries the fields the supervisor inspects on every frame before
// handing the raw bytes to a hook. Frame-type-specific fields are decoded by the
// consuming hook.
type baseFrame struct {
	Type        string `json:"type"`
	HeartbeatMs int64  `json:"heartbeatMs"`
}

// isAdvisoryFrame reports whether a server frame is part of the protocol but
// asks nothing of this client. The gateway sends these to every connection:
// "pressure" is the fleet's create-admission level and "workerAdvice" a
// suggested worker count. Neither settles a command nor grants a credit, so
// they are ignored on every link rather than taken for a protocol error.
func isAdvisoryFrame(frameType string) bool {
	switch frameType {
	case "heartbeat", "pressure", "workerAdvice":
		return true
	}
	return false
}

// linkHooks are invoked by the supervisor across the connection lifecycle.
type linkHooks struct {
	// onFrame receives every server frame that isAdvisoryFrame does not name,
	// as raw JSON. It returns false for a frame that is not part of the protocol.
	onFrame func(raw []byte) bool
	// onConnect is called right after each (re)connection with the fresh
	// socket — used to (re)send a worker subscription on failover.
	onConnect func(c *conn)
	// onDisconnect is called on every disconnect — used to fail in-flight waiters.
	onDisconnect func()
}

// conn is one live WebSocket with serialized writes (a writer goroutine drains
// send) and decoded text frames delivered on frames.
type conn struct {
	send   chan []byte
	frames chan []byte
	ws     *websocket.Conn
	ctx    context.Context
	cancel context.CancelFunc
}

func (c *conn) trySend(data []byte) {
	select {
	case c.send <- data:
	case <-c.ctx.Done():
	}
}

// close drops the socket without a close handshake. The supervisor calls it
// before it fails in-flight waiters and reconnects, so it must not wait for a
// peer that may have stopped responding.
func (c *conn) close() {
	c.cancel()
	_ = c.ws.CloseNow()
}

// dial opens a command-stream socket and starts its writer and reader goroutines.
// The reader auto-answers heartbeats and forwards every text frame; the writer
// serializes outbound frames (the ws library permits only one concurrent writer).
func (d *Dialer) dial(ctx context.Context, url string) (*conn, error) {
	opts := &websocket.DialOptions{HTTPClient: d.HTTPClient}
	if d.Header != nil {
		h, err := d.Header(ctx)
		if err != nil {
			return nil, err
		}
		opts.HTTPHeader = h
	}
	dialFn := d.dialFn
	if dialFn == nil {
		dialFn = func(ctx context.Context, url string, o *websocket.DialOptions) (*websocket.Conn, error) {
			ws, _, err := websocket.Dial(ctx, url, o)
			return ws, err
		}
	}
	ws, err := dialFn(ctx, url, opts)
	if err != nil {
		return nil, err
	}
	ws.SetReadLimit(maxFrameBytes)

	connCtx, cancel := context.WithCancel(context.Background())
	c := &conn{
		send:   make(chan []byte, 64),
		frames: make(chan []byte, 64),
		ws:     ws,
		ctx:    connCtx,
		cancel: cancel,
	}

	go func() {
		for {
			select {
			case <-connCtx.Done():
				return
			case msg := <-c.send:
				wctx, wcancel := context.WithTimeout(connCtx, 10*time.Second)
				err := ws.Write(wctx, websocket.MessageText, msg)
				wcancel()
				if err != nil {
					cancel()
					return
				}
			}
		}
	}()

	go func() {
		defer close(c.frames)
		for {
			typ, data, err := ws.Read(connCtx)
			if err != nil {
				cancel()
				return
			}
			if typ != websocket.MessageText {
				continue
			}
			var bf baseFrame
			if json.Unmarshal(data, &bf) == nil && bf.Type == "heartbeat" {
				c.trySend(heartbeatFrame)
			}
			select {
			case c.frames <- data:
			case <-connCtx.Done():
				return
			}
		}
	}()

	return c, nil
}

// SupervisedLink is a command-stream link that transparently fails over across a
// directory of nodes. A background supervisor keeps exactly one socket alive:
// it picks an endpoint at random, runs it until a disconnect or read-idle
// timeout, then re-picks (avoiding the node that just failed) and reconnects —
// re-running onConnect. Because any nanobpmn gateway is a full proxy, reconnecting
// to any survivor restores whole-cluster access.
type SupervisedLink struct {
	mu        sync.Mutex
	writer    *conn // current live socket; nil while disconnected
	endpoints []string
	current   string
	connects  atomic.Uint64
	cancel    context.CancelFunc
	// state is the kernel's link machine. The supervisor owns it until it
	// closes down, after which it is read-only.
	state contract.FalconLink
	// down is closed when the supervisor ends: the kernel gave the link up
	// (rest-only), or it was closed.
	down chan struct{}
}

// startLink launches the supervisor and blocks until the first connection
// succeeds (so the caller can immediately send) or the first dial fails (so a bad
// address fails fast into REST fallback). state is the kernel's link machine, in
// its probing phase; the machine decides when the supervisor redials and when it
// gives the link up.
func startLink(endpoints []string, d *Dialer, hooks linkHooks, state contract.FalconLink) (*SupervisedLink, error) {
	supCtx, cancel := context.WithCancel(context.Background())
	l := &SupervisedLink{endpoints: endpoints, cancel: cancel, state: state, down: make(chan struct{})}
	ready := make(chan error, 1)
	go l.supervise(supCtx, d, hooks, ready)
	if err := <-ready; err != nil {
		cancel()
		return nil, err
	}
	return l, nil
}

// isDown reports whether the link ended: no reconnect will follow.
func (l *SupervisedLink) isDown() bool {
	select {
	case <-l.down:
		return true
	default:
		return false
	}
}

// send writes a frame on the current socket, or errors while disconnected.
func (l *SupervisedLink) send(data []byte) error {
	l.mu.Lock()
	c := l.writer
	l.mu.Unlock()
	if c == nil {
		return errLinkReconnecting
	}
	select {
	case c.send <- data:
		return nil
	case <-c.ctx.Done():
		return errLinkClosed
	}
}

// writerConn returns the current live socket, or nil while disconnected.
func (l *SupervisedLink) writerConn() *conn {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.writer
}

// sendOn enqueues a frame on socket c only (never a successor socket), bounded
// by ctx. It errors if c is nil or dead, or ctx ends before the enqueue.
func sendOn(ctx context.Context, c *conn, data []byte) error {
	if c == nil {
		return errLinkReconnecting
	}
	if c.ctx.Err() != nil {
		return errLinkClosed
	}
	if err := ctx.Err(); err != nil {
		// Checked first: select picks randomly among ready cases, so a
		// canceled caller could otherwise still enqueue.
		return err
	}
	select {
	case c.send <- data:
		return nil
	case <-c.ctx.Done():
		return errLinkClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// close stops the supervisor and tears down the current socket.
func (l *SupervisedLink) close() {
	l.cancel()
	l.mu.Lock()
	c := l.writer
	l.writer = nil
	l.mu.Unlock()
	if c != nil {
		c.close()
	}
}

// supervise dials and runs sockets as the kernel's link machine directs: it
// feeds the machine every dial result, link loss and elapsed wait, and performs
// the action it returns.
func (l *SupervisedLink) supervise(supCtx context.Context, d *Dialer, hooks linkHooks, ready chan<- error) {
	defer close(l.down)
	clock := d.clock()
	step := func(ev contract.LinkEvent) contract.LinkOutput {
		out, next := l.state.Step(ev, LinkNowMs(clock))
		l.state = next
		return out
	}
	idle := linkIdle(defaultHeartbeatMs)
	lastFailed := ""

	for supCtx.Err() == nil {
		switch l.state.Phase {
		case contract.LinkProbing, contract.LinkReconnecting:
			probing := l.state.Phase == contract.LinkProbing
			url := pickEndpoint(l.endpoints, lastFailed, d.Random.Float64())
			// Bound the handshake so a hung dial can't stall failover. dial only uses the
			// context for the upgrade; the live connection runs on its own context, so
			// cancelling here after dial returns is safe.
			dctx, dcancel := context.WithTimeout(supCtx, falconDialTimeout)
			c, err := d.dial(dctx, url)
			dcancel()
			if err != nil {
				lastFailed = url
				if probing {
					step(contract.LinkProbeRejected)
					ready <- err
					return
				}
				step(contract.LinkReconnectFailed)
				continue
			}
			if probing {
				step(contract.LinkProbeOk)
			} else {
				step(contract.LinkReconnectOk)
			}
			l.mu.Lock()
			l.writer = c
			l.current = url
			l.mu.Unlock()
			l.connects.Add(1)
			if probing {
				ready <- nil
			}
			if hooks.onConnect != nil {
				hooks.onConnect(c)
			}

			idle = l.pump(supCtx, c, hooks, idle)

			c.close()
			l.mu.Lock()
			l.writer = nil
			l.mu.Unlock()
			// A link that stayed up long enough starts a new failure streak.
			step(contract.LinkTick)
			if out := step(contract.LinkLinkLost); out.FailInFlight && hooks.onDisconnect != nil {
				hooks.onDisconnect()
			}
			lastFailed = url
		case contract.LinkLost:
			lo := time.Duration(l.state.WaitMinMs) * time.Millisecond
			hi := time.Duration(l.state.WaitMaxMs) * time.Millisecond
			if clock.Sleep(supCtx, lo+time.Duration(float64(hi-lo)*d.Random.Float64())) != nil {
				if supCtx.Err() == nil {
					// The clock failed, so no redial can be paced. End rest-only,
					// as a rejected probe does: a link left between redials could
					// not start the owner's next one.
					l.state.Phase = contract.LinkProbing
					step(contract.LinkProbeRejected)
				}
				return
			}
			step(contract.LinkTick)
		default:
			return // rest-only: the owner uses REST and probes again later
		}
	}
}

// pump reads frames until the socket closes, the supervisor is canceled, or the
// read-idle timeout fires (silent node → failover). It returns the (possibly
// refined) idle timeout: the gateway advertises its real heartbeat cadence in the
// Welcome frame, which tightens the derived timeout to 3× it.
func (l *SupervisedLink) pump(supCtx context.Context, c *conn, hooks linkHooks, idle time.Duration) time.Duration {
	timer := time.NewTimer(idle) //nolint:forbidigo // an I/O bound, not cadence: engine time would misfire it

	defer timer.Stop()
	for {
		select {
		case <-supCtx.Done():
			return idle
		case raw, ok := <-c.frames:
			if !ok {
				return idle // socket closed
			}

			var bf baseFrame
			_ = json.Unmarshal(raw, &bf)
			// Refine the idle timeout from the gateway's advertised heartbeat cadence
			// BEFORE (re)arming the timer, so a Welcome that widens the cadence doesn't
			// leave the timer running at the old (shorter) duration and fire a spurious
			// failover before the first heartbeat arrives.
			if bf.Type == "welcome" && bf.HeartbeatMs > 0 {
				idle = linkIdle(bf.HeartbeatMs)
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(idle)

			if isAdvisoryFrame(bf.Type) {
				// Liveness only: the reset above already refreshed the idle timer.
				continue
			}
			if hooks.onFrame != nil && !hooks.onFrame(raw) {
				// A frame this protocol does not know: the kernel's
				// protocol error decides whether the link survives it.
				if contract.MapFrame(contract.FrameProtocolError, 0).LoseLink {
					return idle
				}
			}
		case <-timer.C:
			return idle // idle timeout → failover
		}
	}
}

// pickEndpoint returns the endpoint a uniform draw u in [0, 1) selects, avoiding
// avoid (the node that just failed) when the directory has more than one entry.
func pickEndpoint(endpoints []string, avoid string, u float64) string {
	if len(endpoints) == 1 {
		return endpoints[0]
	}
	start := int(u * float64(len(endpoints)))
	for i := 0; i < len(endpoints); i++ {
		cand := endpoints[(start+i)%len(endpoints)]
		if cand != avoid {
			return cand
		}
	}
	return endpoints[start]
}

// linkIdle derives the read-idle failover timeout from the gateway's advertised
// heartbeat cadence as 3× it, so a healthy-but-quiet link (backpressured, or with
// no jobs to deliver) is never mistaken for a dead node.
func linkIdle(heartbeatMs int64) time.Duration {
	hb := heartbeatMs
	if hb <= 0 {
		hb = defaultHeartbeatMs
	}
	return time.Duration(hb*idleHeartbeatMult) * time.Millisecond
}
