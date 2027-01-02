package falcon

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

// nudgeClock advances by every wait at once, so a backoff takes no real time.
type nudgeClock struct{ ms atomic.Int64 }

func (c *nudgeClock) Now() time.Time { return time.UnixMilli(1_000_000 + c.ms.Load()) }
func (c *nudgeClock) Sleep(ctx context.Context, d time.Duration) error {
	c.ms.Add(d.Milliseconds())
	return ctx.Err()
}

// A frame outside the protocol loses the link (the kernel's protocol error), and
// the supervisor connects again.
func TestUnknownFrameLosesTheLink(t *testing.T) {
	var conns atomic.Int32
	eps, d := startFalconServer(t, func(ctx context.Context, c *websocket.Conn) {
		_, _ = readJSON(ctx, c) // subscribe
		_ = writeJSON(ctx, c, map[string]any{"type": "welcome", "heartbeatMs": 15000})
		if conns.Add(1) == 1 {
			_ = writeJSON(ctx, c, map[string]any{"type": "surprise"})
		}
		// Keep reading control frames so closing the link does not wait for
		// the close-handshake timeout, which races the reconnect deadline.
		<-c.CloseRead(ctx).Done()
	})
	d.Clock = &nudgeClock{}
	w, err := Subscribe(eps, d, SubscribeArgs{Link: contract.NewDefaultFalconLink(), JobType: "x", JobCredits: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for deadline := time.Now().Add(5 * time.Second); conns.Load() < 2; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the link survived an unknown frame")
		}
	}
}

// advisoryFrames are the valid server frames that ask nothing of a client.
var advisoryFrames = []map[string]any{
	{"type": "heartbeat"},
	{"type": "pressure", "level": "red", "retryAfterMs": 250},
	{"type": "pressure", "level": "green"},
	{"type": "workerAdvice", "recommendedConcurrency": 8},
}

// An advisory frame must not drop the link: a command in flight on it would
// become unknown.
func TestAdvisoryFramesKeepTheLink(t *testing.T) {
	for _, advisory := range advisoryFrames {
		name, _ := json.Marshal(advisory)
		serve := func(conns *atomic.Int32) falconServerHandler {
			return func(ctx context.Context, c *websocket.Conn) {
				conns.Add(1)
				_ = writeJSON(ctx, c, map[string]any{"type": "welcome", "submissionCredits": 1, "heartbeatMs": 15000})
				cmd, err := readJSON(ctx, c)
				// The worker's first command may overtake its subscribe frame.
				if err == nil && cmd["type"] == "subscribe" {
					cmd, err = readJSON(ctx, c)
				}
				if err != nil {
					return
				}
				// The command is pending when the advisory frame arrives.
				_ = writeJSON(ctx, c, advisory)
				_ = writeJSON(ctx, c, map[string]any{"type": "commandResult", "corr": cmd["corr"], "status": 200, "body": map[string]any{}})
				<-ctx.Done()
			}
		}
		t.Run("worker "+string(name), func(t *testing.T) {
			var conns atomic.Int32
			eps, d := startFalconServer(t, serve(&conns))
			d.Clock = &nudgeClock{}
			w, err := Subscribe(eps, d, SubscribeArgs{Link: contract.NewDefaultFalconLink(), JobType: "x", JobCredits: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := w.Complete(ctx, "1", nil, nil); err != nil {
				t.Fatalf("Complete = %v, want it confirmed", err)
			}
			if n := conns.Load(); n != 1 {
				t.Fatalf("%d connections, want 1", n)
			}
		})
		t.Run("producer "+string(name), func(t *testing.T) {
			var conns atomic.Int32
			eps, d := startFalconServer(t, serve(&conns))
			d.Clock = &nudgeClock{}
			p, err := StartProducer(eps, d, contract.NewDefaultFalconLink())
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := p.Create(ctx, CreateArgs{}); err != nil {
				t.Fatalf("Create = %v, want it confirmed", err)
			}
			if n := conns.Load(); n != 1 {
				t.Fatalf("%d connections, want 1", n)
			}
		})
	}
}

// Once the kernel gives the link up, a create that was not sent says so, which
// lets the caller send it over REST without risking a second instance.
func TestCreateOnAGivenUpLinkIsNotSent(t *testing.T) {
	drop := make(chan struct{})
	eps, d := startFalconServer(t, func(ctx context.Context, c *websocket.Conn) {
		_ = writeJSON(ctx, c, map[string]any{"type": "welcome", "heartbeatMs": 15000}) // no credits
		select {
		case <-drop:
		case <-ctx.Done():
		}
	})
	d.Clock = &nudgeClock{}
	p, err := StartProducer(eps, d, contract.NewDefaultFalconLink())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	p.link.mu.Lock()
	p.link.endpoints[0] = "ws://127.0.0.1:1/falcon" // every redial fails
	p.link.mu.Unlock()
	close(drop)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := p.Create(ctx, CreateArgs{}); !errors.Is(err, ErrNotSent) {
		t.Fatalf("Create = %v, want ErrNotSent", err)
	}
	link, gaveUp := p.GaveUp()
	if !gaveUp || link.Phase != contract.LinkRestOnly {
		t.Fatalf("GaveUp = %+v, %v, want a rest-only link", link, gaveUp)
	}
}
