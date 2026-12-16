package camunda

import (
	"net/http"
	"testing"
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
		wantCreate := p == "/v2/process-instances"
		if got := isProcessInstanceCreation(req); got != wantCreate {
			t.Errorf("isProcessInstanceCreation(%q) = %v, want %v", p, got, wantCreate)
		}
	}
}
