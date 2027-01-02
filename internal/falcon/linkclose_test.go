package falcon

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

// closeBound is well below the 5 seconds the websocket library waits for a
// peer's close frame.
const closeBound = 2 * time.Second

// startParkedLink connects a link to a peer that stops reading, so it never
// answers a close frame, and returns once the link's reader goroutine is blocked
// outside ws.Read and its writer goroutine is outside ws.Write. Canceling the connection's context then does not close the
// socket; only conn.close does.
//
// The first frame holds the supervisor in onFrame until release is closed, and
// then loses the link. Meanwhile the peer fills the frames channel and sends one
// heartbeat more. The reader answers that heartbeat after reading it and before
// it blocks on the full channel, so the answer proves it is past its last read.
func startParkedLink(t *testing.T) (l *SupervisedLink, release, disconnected, reconnected chan struct{}) {
	t.Helper()
	release = make(chan struct{})
	disconnected = make(chan struct{}, 1)
	reconnected = make(chan struct{}, 1)
	parked := make(chan struct{})
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	capacity := make(chan int, 1)
	var conns atomic.Int32

	eps, d := startFalconServer(t, func(ctx context.Context, c *websocket.Conn) {
		if conns.Add(1) == 1 {
			_ = writeJSON(ctx, c, map[string]any{"type": "surprise"})
			for n := <-capacity; n > 0; n-- {
				_ = writeJSON(ctx, c, map[string]any{"type": "pressure", "level": "green"})
			}
			_ = writeJSON(ctx, c, map[string]any{"type": "heartbeat"})
			if _, err := readJSON(ctx, c); err == nil {
				close(parked)
			}
		}
		<-done
	})
	d.Clock = &nudgeClock{}

	var connects atomic.Int32
	l, err := startLink(eps, d, linkHooks{
		onConnect: func(c *conn) {
			if connects.Add(1) == 1 {
				capacity <- cap(c.frames)
				return
			}
			select {
			case reconnected <- struct{}{}:
			default:
			}
		},
		onFrame: func([]byte) bool {
			<-release
			return false
		},
		onDisconnect: func() {
			select {
			case disconnected <- struct{}{}:
			default:
			}
		},
	}, contract.NewDefaultFalconLink())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.close)
	select {
	case <-parked:
	case <-time.After(10 * time.Second):
		close(release)
		t.Fatal("the reader did not answer the heartbeat")
	}
	// The answer can arrive before the writer goroutine's ws.Write returns, and a
	// cancel during that call closes the socket too. Writes are serialized, so
	// once this one is done the writer is out of ws.Write as well.
	if err := l.writerConn().ws.Write(context.Background(), websocket.MessageText, heartbeatFrame); err != nil {
		close(release)
		t.Fatal(err)
	}
	return l, release, disconnected, reconnected
}

// Dropping a link must not wait for the peer: until the drop is done, in-flight
// waiters are not failed and no reconnect starts.
func TestDroppingALinkDoesNotWaitForThePeer(t *testing.T) {
	_, release, disconnected, reconnected := startParkedLink(t)
	close(release)
	bound := time.After(closeBound)
	select {
	case <-disconnected:
	case <-bound:
		t.Fatal("in-flight waiters were not failed: the drop waited for the peer's close frame")
	}
	select {
	case <-reconnected:
	case <-bound:
		t.Fatal("the link did not reconnect")
	}
}

// SupervisedLink.close, and so Close on a worker or producer, must not wait for
// the peer either.
func TestClosingALinkDoesNotWaitForThePeer(t *testing.T) {
	l, release, _, _ := startParkedLink(t)
	defer close(release)
	closed := make(chan struct{})
	go func() {
		l.close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(closeBound):
		t.Fatal("close waited for the peer's close frame")
	}
}
