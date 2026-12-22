package camunda

import (
	"errors"
	"net/http"
	"testing"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/falcon"
)

// TestFalconProbeAdmittedThroughRESTGate pins that the topology probe, a plain
// REST request, is admitted through the shared pool gate (SDK-built and
// WithTransport chains), so it never exceeds the cap; the WebSocket dialer
// keeps its own client.
func TestFalconProbeAdmittedThroughRESTGate(t *testing.T) {
	for name, opts := range map[string][]Option{
		"sdk transport":  {WithMaxIdleConnsPerHost(1), WithPoolOverflow(PoolOverflowFailFast, 0)},
		"user transport": {WithTransport(poolTestRT{}), WithMaxIdleConnsPerHost(1), WithPoolOverflow(PoolOverflowFailFast, 0)},
	} {
		t.Run(name, func(t *testing.T) {
			c := newPoolTestClient(t, map[string]string{}, opts...)
			d, err := c.buildFalconDialer()
			if err != nil {
				t.Fatalf("buildFalconDialer: %v", err)
			}
			probe := c.falconProbeClient(d)
			ft, ok := probe.Transport.(*falconAuthTransport)
			if !ok || ft.base != c.gate {
				t.Fatalf("probe transport base = %#v, want the REST pool gate", probe.Transport)
			}
			if probe == d.HTTPClient {
				t.Fatal("probe must not share the WebSocket dialer's ungated client")
			}
			// Fill the gate: the probe is then rejected like any REST call.
			for c.gate.snapshot().InFlight < c.gate.snapshot().Cap {
				if _, err := c.gate.acquire(t.Context()); err != nil {
					t.Fatalf("acquire: %v", err)
				}
			}
			_, err = falcon.Detect(t.Context(), "http://localhost:1/v2", probe)
			if !errors.Is(err, ErrTransportPoolFull) {
				t.Fatalf("probe over cap: err = %v, want ErrTransportPoolFull", err)
			}
		})
	}
}

// TestFalconProbeKeepsCallerHTTPClient pins that WithHTTPClient is honoured
// as-is for the probe, as for REST.
func TestFalconProbeKeepsCallerHTTPClient(t *testing.T) {
	c := newPoolTestClient(t, map[string]string{}, WithHTTPClient(&http.Client{}))
	d, err := c.buildFalconDialer()
	if err != nil {
		t.Fatal(err)
	}
	if c.falconProbeClient(d) != d.HTTPClient {
		t.Fatal("WithHTTPClient probe must use the caller's client")
	}
}
