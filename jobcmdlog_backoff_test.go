package camunda

import (
	"testing"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"
)

// The streaming job-command backoff must match the REST retry kernel for
// every attempt, including large exponents.
func TestJobCommandMaxBackoffMatchesKernel(t *testing.T) {
	c := &CamundaClient{}
	c.cmdRetry.BaseDelay = time.Nanosecond
	c.cmdRetry.MaxDelay = 5 * time.Second
	for attempt := 0; attempt < 70; attempt++ {
		want := time.Duration(contract.RetryDelay(attempt+1, 1, int64(5*time.Second)))
		if got := c.jobCommandMaxBackoff(attempt); got != want {
			t.Fatalf("attempt %d: got %v want %v", attempt, got, want)
		}
	}
}
