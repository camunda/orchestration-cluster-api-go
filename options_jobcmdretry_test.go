package camunda

import (
	"context"
	"errors"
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

// A worker override with an unsupported mode must make
// Run fail with ErrConfig rather than silently run with it.
func TestWorkerJobCommandRetryOverrideRejectsInvalid(t *testing.T) {
	c, err := New(WithRestAddress("http://localhost:8080"), WithBasicAuth("u", "p"))
	if err != nil {
		t.Fatal(err)
	}
	for name, jc := range map[string]JobCommandRetryConfig{
		"mode": {UnfencedFailAndError: "always"},
	} {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		h := func(context.Context, *Job) (map[string]any, error) { return nil, nil }
		if err := c.NewJobWorker("t", h, WithWorkerJobCommandRetry(jc)).Run(ctx); !errors.Is(err, ErrConfig) {
			t.Errorf("rest worker %s: err = %v, want ErrConfig", name, err)
		}
		if err := c.NewStreamJobWorker("t", h, WithStreamJobCommandRetry(jc)).Run(ctx); !errors.Is(err, ErrConfig) {
			t.Errorf("stream worker %s: err = %v, want ErrConfig", name, err)
		}
	}
}
