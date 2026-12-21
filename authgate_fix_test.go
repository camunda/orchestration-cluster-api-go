package camunda

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

type errClock struct{ Clock }

var errClockBroken = errors.New("clock broken")

func (errClock) Sleep(context.Context, time.Duration) error { return errClockBroken }

type idleCloseRT struct{ closed bool }

func (r *idleCloseRT) RoundTrip(*http.Request) (*http.Response, error) { return nil, nil }
func (r *idleCloseRT) CloseIdleConnections()                           { r.closed = true }

func TestAuthObserverForwardsCloseIdleConnections(t *testing.T) {
	base := &idleCloseRT{}
	(&http.Client{Transport: authObserver{base: base}}).CloseIdleConnections()
	if !base.closed {
		t.Fatal("CloseIdleConnections not forwarded")
	}
}

func TestSleepAuthPropagatesClockErrorWithoutRecovery(t *testing.T) {
	c := errClock{LiveClock{}}
	if err := sleepAuth(context.Background(), c, make(chan struct{}), time.Second, 0); !errors.Is(err, errClockBroken) {
		t.Fatalf("minWait=0: got %v", err)
	}
	if err := sleepAuth(context.Background(), c, nil, time.Second, time.Second); !errors.Is(err, errClockBroken) {
		t.Fatalf("minWait>0: got %v", err)
	}
}
