package falcon

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

// A reconnect must subscribe with only the window not held by jobs pushed on
// the previous socket; their credits come back through Replenish.
func TestSubscribeReconnectGrantsOnlyRemainingCredits(t *testing.T) {
	got := make(chan float64, 4)
	var conns atomic.Int32
	eps, d := startFalconServer(t, func(ctx context.Context, c *websocket.Conn) {
		sub, err := readJSON(ctx, c)
		if err != nil {
			return
		}
		got <- sub["jobCredits"].(float64)
		if conns.Add(1) == 1 {
			for i := 0; i < 3; i++ {
				_ = writeJSON(ctx, c, map[string]any{"type": "job", "job": map[string]any{"jobKey": "1"}})
			}
			time.Sleep(100 * time.Millisecond)
			return // drop the socket: the client reconnects
		}
		<-ctx.Done()
	})
	w, err := Subscribe(eps, d, SubscribeArgs{Link: contract.NewDefaultFalconLink(), JobType: "x", JobCredits: 5})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer w.Close()
	want := []float64{5, 2}
	for i, n := range want {
		select {
		case g := <-got:
			if g != n {
				t.Fatalf("subscribe %d jobCredits = %v, want %v", i+1, g, n)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("no subscribe %d", i+1)
		}
	}
}

// A backpressured socket must not hold a command past its caller's context,
// and a command canceled before the enqueue was never sent.
func TestSendOnHonorsContext(t *testing.T) {
	cctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := &conn{send: make(chan []byte), ctx: cctx, cancel: cancel}
	ctx, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel2()
	if err := sendOn(ctx, c, []byte("x")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("sendOn = %v, want DeadlineExceeded", err)
	}
	if err := sendOn(context.Background(), nil, []byte("x")); !errors.Is(err, errLinkReconnecting) {
		t.Fatalf("sendOn(nil) = %v", err)
	}
	cancel()
	if err := sendOn(context.Background(), c, []byte("x")); !errors.Is(err, errLinkClosed) {
		t.Fatalf("sendOn(dead) = %v", err)
	}
}

func TestSendOnRejectsAlreadyCanceledContext(t *testing.T) {
	cctx, ccancel := context.WithCancel(context.Background())
	defer ccancel()
	c := &conn{send: make(chan []byte, 8), ctx: cctx, cancel: ccancel}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for i := 0; i < 50; i++ {
		if err := sendOn(ctx, c, []byte("x")); !errors.Is(err, context.Canceled) {
			t.Fatalf("sendOn = %v, want Canceled", err)
		}
	}
	if len(c.send) != 0 {
		t.Fatalf("canceled caller enqueued %d frames", len(c.send))
	}
}

func TestReplenishWithoutSubscribedSocketDefersToSnapshot(t *testing.T) {
	w := &StreamWorker{credits: 5, jobType: "t"}
	w.outstanding.Store(2)
	// Returned before the new socket subscribed: no jobCredits frame may go
	// out (the subscribe snapshot will include it).
	w.Replenish(1)
	if got := w.outstanding.Load(); got != 1 {
		t.Fatalf("outstanding = %d, want 1", got)
	}
	cctx, ccancel := context.WithCancel(context.Background())
	defer ccancel()
	c := &conn{send: make(chan []byte, 8), ctx: cctx, cancel: ccancel}
	w.subConn = c
	w.Replenish(1)
	if len(c.send) != 1 {
		t.Fatalf("subscribed socket got %d credit frames, want 1", len(c.send))
	}
}
