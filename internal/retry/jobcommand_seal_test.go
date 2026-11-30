package retry

import (
	"errors"
	"net/http"
	"testing"
)

// A handler that returns after TraceLookup snapshotted its trace but before
// the raw command reserved it seals the job for its worker: the raw command
// must then be refused, not sent alongside the worker's acknowledgement, and
// the other observers' reservations must be released.
func TestUnattributedCommandRefusedWhenAnObserverIsSealed(t *testing.T) {
	open, sealed := &CommandTrace{}, &CommandTrace{}
	sent := 0
	tr := strictTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		sent++
		return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody, Request: r}, nil
	}))
	tr.TraceLookup = func(string) ([]*CommandTrace, func() []*CommandTrace) {
		// The handler owning sealed returns right after the snapshot.
		if !sealed.Seal("1") {
			t.Fatal("Seal before any command must authorize the worker")
		}
		return []*CommandTrace{open, sealed}, nil
	}
	_, err := tr.RoundTrip(jobCommandReq(t, "http://example.invalid"))
	if !errors.Is(err, ErrTerminalCommandRefused) {
		t.Fatalf("err = %v, want ErrTerminalCommandRefused", err)
	}
	if sent != 0 {
		t.Fatalf("sent %d commands, want 0", sent)
	}
	if !open.Seal("1") {
		t.Fatal("refused command left a reservation on the unsealed observer")
	}
}
