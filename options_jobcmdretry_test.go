package camunda

import (
	"testing"
	"time"
)

// A reused WithJobCommandRetry option must resolve against each config, not
// carry the first config's margin into the next.
func TestWithJobCommandRetryDoesNotMutateCapturedConfig(t *testing.T) {
	opt := WithJobCommandRetry(JobCommandRetryConfig{})
	a := &Config{}
	a.JobCommandRetry.LeaseMargin = 3 * time.Second
	opt(a)
	b := &Config{}
	b.JobCommandRetry.LeaseMargin = 7 * time.Second
	opt(b)
	if a.JobCommandRetry.LeaseMargin != 3*time.Second || b.JobCommandRetry.LeaseMargin != 7*time.Second {
		t.Fatalf("margins leaked: a=%v b=%v", a.JobCommandRetry.LeaseMargin, b.JobCommandRetry.LeaseMargin)
	}
}
