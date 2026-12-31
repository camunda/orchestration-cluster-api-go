package camunda

import (
	"net/http"
	"testing"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

func TestInitiatingPathExcludesStatisticsQueries(t *testing.T) {
	cases := map[string]bool{
		"/v2/process-instances":                                    true,
		"/v2/deployments":                                          true,
		"/v2/messages/publication":                                 true,
		"/v2/signals/broadcast":                                    true,
		"/v2/process-definitions/statistics/process-instances":     false,
		"/v2/incidents/statistics/process-instances-by-definition": false,
	}
	for p, want := range cases {
		if got := isInitiatingPath(p); got != want {
			t.Errorf("isInitiatingPath(%q) = %v, want %v", p, got, want)
		}
		req, _ := http.NewRequest(http.MethodPost, "http://x"+p, nil)
		wantClass := contract.SignalActivation
		if want {
			wantClass = contract.SignalInitiation
		}
		if got := signalClass(req); got != wantClass {
			t.Errorf("signalClass(%q) = %v, want %v", p, got, wantClass)
		}
	}
}
