package camunda

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v10/client"
	"github.com/camunda/orchestration-cluster-api-go/v10/internal/retry"
)

// Errors the generated client raises before the HTTP send (the Debug request
// dump, prepareRequest) prove the job command was not sent: they must be classed
// failed (not applied), not unknown, so failJob is sent normally.
func TestGeneratedClientPreSendErrorsAreNotApplied(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	for name, configure := range map[string]func(*camundaapi.Configuration){
		// An invalid header value makes httputil.DumpRequestOut fail in callAPI.
		"debug request dump": func(cfg *camundaapi.Configuration) {
			cfg.Servers = camundaapi.ServerConfigurations{{URL: srv.URL}}
			cfg.Debug = true
			cfg.AddDefaultHeader("X-Bad", "bad\nvalue")
		},
		// An unparsable server URL fails in prepareRequest.
		"prepareRequest": func(cfg *camundaapi.Configuration) {
			cfg.Servers = camundaapi.ServerConfigurations{{URL: "http://[::1"}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := camundaapi.NewConfiguration()
			configure(cfg)
			c := camundaapi.NewAPIClient(cfg)
			_, err := c.JobAPI.CompleteJob(context.Background(), camundaapi.JobKey("1")).Execute()
			if err == nil {
				t.Fatal("expected a pre-send error")
			}
			if !retry.IsPreSendError(err) {
				t.Errorf("IsPreSendError = false for %v", err)
			}
			if got := classifyRESTJobCommandErr(err); got != jobCommandFailed {
				t.Errorf("classified %d, want jobCommandFailed (%v)", got, err)
			}
		})
	}
	if hits.Load() != 0 {
		t.Fatalf("request reached the server %d times", hits.Load())
	}
}
