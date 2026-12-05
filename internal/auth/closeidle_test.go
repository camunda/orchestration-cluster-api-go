package auth

import (
	"net/http"
	"testing"
)

type idleRT struct{ closed bool }

func (r *idleRT) RoundTrip(*http.Request) (*http.Response, error) { return nil, nil }
func (r *idleRT) CloseIdleConnections()                           { r.closed = true }

func TestTransportForwardsCloseIdleConnections(t *testing.T) {
	base := &idleRT{}
	(&http.Client{Transport: &Transport{Base: base, Strategy: Bearer}}).CloseIdleConnections()
	if !base.closed {
		t.Fatal("CloseIdleConnections not forwarded to base")
	}
}
