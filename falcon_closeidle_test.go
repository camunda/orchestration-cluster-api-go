package camunda

import (
	"net/http"
	"testing"
)

type falconIdleRT struct{ closed bool }

func (r *falconIdleRT) RoundTrip(*http.Request) (*http.Response, error) { return nil, nil }
func (r *falconIdleRT) CloseIdleConnections()                           { r.closed = true }

func TestFalconAuthTransportForwardsCloseIdleConnections(t *testing.T) {
	base := &falconIdleRT{}
	(&http.Client{Transport: &falconAuthTransport{base: base}}).CloseIdleConnections()
	if !base.closed {
		t.Fatal("CloseIdleConnections not forwarded to base")
	}
}
