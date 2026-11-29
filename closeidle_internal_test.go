package camunda

import (
	"net/http"
	"testing"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/auth"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/transport"
)

type idleCounter struct{ closed int }

func (*idleCounter) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, http.ErrNotSupported
}
func (c *idleCounter) CloseIdleConnections() { c.closed++ }

// Every wrapping RoundTripper forwards CloseIdleConnections to its base.
func TestRoundTripperWrappersForwardCloseIdleConnections(t *testing.T) {
	for name, wrap := range map[string]func(http.RoundTripper) http.RoundTripper{
		"auth":         func(b http.RoundTripper) http.RoundTripper { return &auth.Transport{Base: b} },
		"backpressure": func(b http.RoundTripper) http.RoundTripper { return &transport.BackpressureTransport{Base: b} },
		"falcon":       func(b http.RoundTripper) http.RoundTripper { return &falconAuthTransport{base: b} },
	} {
		rec := &idleCounter{}
		(&http.Client{Transport: wrap(rec)}).CloseIdleConnections()
		if rec.closed != 1 {
			t.Errorf("%s: closed = %d, want 1", name, rec.closed)
		}
	}
}
