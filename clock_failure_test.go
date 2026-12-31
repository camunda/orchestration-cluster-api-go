package camunda

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
	"github.com/camunda/orchestration-cluster-api-go/v11/pb"
)

// runBounded runs a worker whose clock fails and returns Run's error. A worker
// that carries on regardless is stopped by the deadline and returns that instead.
func runBounded(t *testing.T, run func(context.Context) error) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return run(ctx)
}

// A clock that fails while ctx is live cannot pace the REST poll loop: Run stops
// polling and returns the clock's error, whichever wait it hit.
func TestJobWorkerStopsWhenItsClockFails(t *testing.T) {
	for name, tc := range map[string]struct {
		status   int
		authOpen bool // the auth window is already open when the worker starts
		polls    int32
	}{
		"poll wait":                 {status: http.StatusOK, polls: 1},
		"error backoff":             {status: http.StatusBadRequest, polls: 1},
		"auth wait after rejection": {status: http.StatusUnauthorized, polls: 1},
		"auth wait before polling":  {status: http.StatusOK, authOpen: true, polls: 0},
	} {
		t.Run(name, func(t *testing.T) {
			var polls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, "/jobs/activation") {
					rw.WriteHeader(http.StatusNotFound) // the FALCON probe
					return
				}
				polls.Add(1)
				rw.Header().Set("Content-Type", "application/json")
				rw.WriteHeader(tc.status)
				_, _ = rw.Write([]byte(`{"jobs":[]}`))
			}))
			defer srv.Close()
			c, err := New(WithRestAddress(srv.URL), WithNoAuth(), WithLogLevel(LogOff), WithClock(errClock{LiveClock{}}))
			if err != nil {
				t.Fatal(err)
			}
			if tc.authOpen {
				c.auth.rejected()
			}
			w := c.NewJobWorker("t", func(context.Context, *Job) (map[string]any, error) { return nil, nil })
			if err := runBounded(t, w.Run); !errors.Is(err, errClockBroken) {
				t.Fatalf("Run = %v, want the clock's error", err)
			}
			if got := polls.Load(); got != tc.polls {
				t.Fatalf("polled %d times, want %d", got, tc.polls)
			}
		})
	}
}

// Run waits for a running handler before it returns the clock's error, and does
// not cancel that handler.
func TestJobWorkerDrainsHandlersWhenItsClockFails(t *testing.T) {
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/jobs/activation") {
			rw.WriteHeader(http.StatusNoContent)
			return
		}
		rw.Header().Set("Content-Type", "application/json")
		if polls.Add(1) == 1 {
			var frame struct{ Job json.RawMessage }
			_ = json.Unmarshal([]byte(ackJobFrame), &frame)
			_, _ = fmt.Fprintf(rw, `{"jobs":[%s]}`, frame.Job)
			return
		}
		_, _ = rw.Write([]byte(`{"jobs":[]}`))
	}))
	defer srv.Close()
	c, err := New(WithRestAddress(srv.URL), WithNoAuth(), WithLogLevel(LogOff), WithClock(errClock{LiveClock{}}))
	if err != nil {
		t.Fatal(err)
	}
	var finished atomic.Bool
	w := c.NewJobWorker("email", func(ctx context.Context, _ *Job) (map[string]any, error) {
		select {
		case <-ctx.Done():
		case <-time.After(200 * time.Millisecond):
			finished.Store(true)
		}
		return nil, nil
	}, WithMaxConcurrentJobs(2))
	if err := runBounded(t, w.Run); !errors.Is(err, errClockBroken) {
		t.Fatalf("Run = %v, want the clock's error", err)
	}
	if !finished.Load() {
		t.Fatal("Run returned before the handler finished")
	}
}

// The wait for a free slot also paces the next stream probe, so it reports a
// failed clock instead of returning as if a slot were free.
func TestWaitForSlotReportsClockFailure(t *testing.T) {
	c := &CamundaClient{clock: errClock{LiveClock{}}}
	r := &workerRun{w: &JobWorker{client: c}, gate: newSlotGate(1, false),
		link: contract.FalconLink{Phase: contract.LinkRestOnly, Supported: true, ReprobeMs: 60_000}}
	r.gate.acquire(1)
	if err := runBounded(t, r.waitForSlot); !errors.Is(err, errClockBroken) {
		t.Fatalf("waitForSlot = %v, want the clock's error", err)
	}
}

// The gRPC worker cannot pace a reconnect either: Run returns the clock's error.
func TestStreamJobWorkerStopsWhenItsClockFails(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	fake := &fakeGateway{failFirstStream: 1 << 30}
	srv := grpc.NewServer()
	pb.RegisterGatewayServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	c, err := New(WithNoAuth(), WithLogLevel(LogOff), WithClock(errClock{LiveClock{}}))
	if err != nil {
		t.Fatal(err)
	}
	w := c.NewStreamJobWorker("t", func(context.Context, *Job) (map[string]any, error) { return nil, nil },
		WithStreamPollInterval(-1))
	w.dial = func(context.Context) (*grpc.ClientConn, error) {
		return grpc.NewClient("passthrough:///bufnet",
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
			grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	if err := runBounded(t, w.Run); !errors.Is(err, errClockBroken) {
		t.Fatalf("Run = %v, want the clock's error", err)
	}
	if got := fake.streamAttempts.Load(); got != 1 {
		t.Fatalf("opened the stream %d times, want 1", got)
	}
}

// A failed refresh drops the old capabilities, so a caller waiting on that probe
// uses REST rather than the obsolete endpoints.
func TestFailedFalconRefreshDropsCachedCaps(t *testing.T) {
	var probes atomic.Int32
	probing, fail := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		if probes.Add(1) == 1 {
			_, _ = rw.Write([]byte(`{"nano":{"falconPath":"/falcon"}}`))
			return
		}
		close(probing)
		<-fail
		rw.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	c, err := New(WithRestAddress(srv.URL+"/v2"), WithNoAuth(), WithLogLevel(LogOff), WithFalcon(true))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if c.falconCaps(ctx) == nil {
		t.Fatal("no capabilities from a nano gateway")
	}
	refreshed, waited := make(chan bool, 1), make(chan bool, 1)
	go func() { refreshed <- c.refreshFalconCaps(ctx) != nil }()
	<-probing
	go func() { waited <- c.falconCaps(ctx) != nil }()
	time.Sleep(50 * time.Millisecond) // let the second caller join the probe
	close(fail)
	if <-refreshed {
		t.Error("the failed refresh returned capabilities")
	}
	if <-waited {
		t.Error("a caller waiting on the failed refresh got the stale capabilities")
	}
	if got := probes.Load(); got != 2 {
		t.Errorf("probed %d times, want 2", got)
	}
}
