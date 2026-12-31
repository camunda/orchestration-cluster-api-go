package camunda

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// heldServer answers after hold is closed and counts what it received.
func heldServer(t *testing.T, status int) (srv *httptest.Server, hold chan struct{}, n *atomic.Int32) {
	t.Helper()
	hold, n = make(chan struct{}), new(atomic.Int32)
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		n.Add(1)
		select {
		case <-hold:
		case <-r.Context().Done():
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"messageKey":"2251799813685249","signalKey":"2251799813685249","tenantId":"<default>"}`)
	}))
	t.Cleanup(srv.Close)
	return srv, hold, n
}

func withInitiationLimit(l InitiationLimit) Option {
	return func(c *Config) { c.InitiationLimit = l }
}

func waitCount(t *testing.T, n *atomic.Int32, want int32) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); n.Load() < want; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("server got %d requests, want %d", n.Load(), want)
		}
	}
}

// A call over the cap fails at once with a typed backpressure error and is
// never sent, whichever initiating operation holds the slot. Other calls are
// not limited.
func TestInitiationLimiterFailFast(t *testing.T) {
	for name, call := range initiatingCalls {
		t.Run(name, func(t *testing.T) {
			srv, hold, n := heldServer(t, 200)
			c := newCreateClient(t, srv.URL, withInitiationLimit(InitiationLimit{MaxInFlight: 1}))
			first := make(chan error, 1)
			go func() { first <- initiatingCalls["publishMessage"](context.Background(), c) }()
			waitCount(t, n, 1)
			err := call(context.Background(), c)
			var be *BackpressureError
			if !errors.As(err, &be) || be.Status != 0 || errors.Is(err, ErrOutcomeUnknown) {
				t.Errorf("err = %v, want *BackpressureError with status 0", err)
			}
			if got := n.Load(); got != 1 {
				t.Errorf("server got %d requests, want 1", got)
			}
			close(hold)
			if err := <-first; err != nil {
				t.Fatal(err)
			}
			// The slot is free again.
			if err := call(context.Background(), c); errors.Is(err, ErrBackpressure) {
				t.Errorf("after release: %v", err)
			}
		})
	}
}

func TestInitiationLimiterBlock(t *testing.T) {
	publish := initiatingCalls["publishMessage"]
	srv, hold, n := heldServer(t, 200)
	c := newCreateClient(t, srv.URL, withInitiationLimit(InitiationLimit{MaxInFlight: 1, Block: true, MaxWait: 50 * time.Millisecond}))
	done := make(chan error, 2)
	go func() { done <- publish(context.Background(), c) }()
	waitCount(t, n, 1)
	if err := publish(context.Background(), c); !errors.Is(err, ErrBackpressure) {
		t.Errorf("deadline: err = %v, want ErrBackpressure", err)
	}
	if got := n.Load(); got != 1 {
		t.Errorf("server got %d requests, want 1", got)
	}
	close(hold)
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	srv, hold, n = heldServer(t, 200)
	c = newCreateClient(t, srv.URL, withInitiationLimit(InitiationLimit{MaxInFlight: 1, Block: true, MaxWait: time.Minute}))
	for range 2 {
		go func() { done <- publish(context.Background(), c) }()
	}
	waitCount(t, n, 1)
	close(hold)
	for range 2 {
		if err := <-done; err != nil {
			t.Errorf("admitted after a release: %v", err)
		}
	}
}

// Initiating calls neither wait for the HTTP gate nor move it (call-class
// routing): their 429s reach only the caller.
func TestInitiatingCallsDoNotMoveTheGate(t *testing.T) {
	for name, call := range initiatingCalls {
		srv, _ := initiatingServer(t, 429)
		c := newCreateClient(t, srv.URL)
		for range 5 {
			_ = call(context.Background(), c)
		}
		if st := c.bp.State(); st.PermitsMax != nil || st.Consecutive != 0 {
			t.Errorf("%s: gate moved: %+v", name, st)
		}
		_, _ = c.GetTopology(context.Background())
		if st := c.bp.State(); st.PermitsMax == nil {
			t.Errorf("%s: an activation-class 429 did not move the gate", name)
		}
	}
}

// Every initiating call is non-idempotent: an unknown outcome is not resent
// and is typed.
func TestInitiatingCallUnknownOutcomeNotResent(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME", "")
	for name, call := range initiatingCalls {
		for _, st := range []int{500, 502, 504} {
			srv, n := initiatingServer(t, st, 200)
			err := call(context.Background(), newCreateClient(t, srv.URL))
			if !errors.Is(err, ErrOutcomeUnknown) || n.Load() != 1 {
				t.Errorf("%s %d: err = %v after %d attempts, want ErrOutcomeUnknown after 1", name, st, err, n.Load())
			}
		}
	}
}
