package camunda

import (
	"testing"
	"time"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
)

// TestDropExpiredDiscardsLapsedLeases pins that overflow jobs whose activation
// deadline passed while queued are never dispatched (their lease is gone).
func TestDropExpiredDiscardsLapsedLeases(t *testing.T) {
	now := time.UnixMilli(10_000)
	mk := func(key string, dl int64) camundaapi.ActivatedJobResult {
		var j camundaapi.ActivatedJobResult
		j.SetJobKey(camundaapi.JobKey(key))
		j.SetDeadline(dl)
		return j
	}
	got := dropExpired([]camundaapi.ActivatedJobResult{
		mk("past", 9_999), mk("exact", 10_000), mk("future", 10_001), mk("none", 0),
	}, now)
	var keys []string
	for _, j := range got {
		keys = append(keys, string(j.GetJobKey()))
	}
	if len(keys) != 2 || keys[0] != "future" || keys[1] != "none" {
		t.Fatalf("kept %v, want [future none]", keys)
	}
}

// TestRetryMaxAttemptsAboveKernelBoundRejected pins that a retry budget the
// kernel cannot honor is a configuration error, not a silent cap.
func TestRetryMaxAttemptsAboveKernelBoundRejected(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS", "101")
	if _, err := New(WithRestAddress("http://localhost:1")); err == nil {
		t.Fatal("want config error for max attempts 101")
	}
	t.Setenv("CAMUNDA_SDK_HTTP_RETRY_MAX_ATTEMPTS", "100")
	if _, err := New(WithRestAddress("http://localhost:1")); err != nil {
		t.Fatalf("100 attempts: %v", err)
	}
}
