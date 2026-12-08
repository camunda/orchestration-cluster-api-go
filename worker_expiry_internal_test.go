package camunda

import (
	"testing"
	"time"
)

// TestDropExpiredDiscardsLapsedLeases pins that overflow jobs whose activation
// deadline passed while queued are never dispatched (their lease is gone).
func TestDropExpiredDiscardsLapsedLeases(t *testing.T) {
	now := time.UnixMilli(10_000)
	untracked := map[string]bool{}
	mk := func(key string, dl int64) queuedJob {
		return queuedJob{job: &Job{key: key, deadline: epochMillis(dl)}, untrack: func() { untracked[key] = true }}
	}
	got := dropExpired([]queuedJob{
		mk("past", 9_999), mk("exact", 10_000), mk("future", 10_001), mk("none", 0),
	}, now)
	var keys []string
	for _, q := range got {
		keys = append(keys, q.job.key)
	}
	if len(keys) != 2 || keys[0] != "future" || keys[1] != "none" {
		t.Fatalf("kept %v, want [future none]", keys)
	}
	// Dropped jobs must be unregistered from the supersession fence.
	if !untracked["past"] || !untracked["exact"] || untracked["future"] || untracked["none"] {
		t.Fatalf("untracked %v, want only past and exact", untracked)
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
