package retry

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

type selfLoop struct{}

func (selfLoop) Error() string   { return "loop" }
func (s selfLoop) Unwrap() error { return s }

// Matching a handler error against the trace must terminate on cycles and
// never hold the trace mutex while it runs.
func TestFailedWithTerminatesOnUnwrapCycle(t *testing.T) {
	tr := &CommandTrace{}
	recorded := errors.New("recorded")
	tr.RecordHelper("1", "completion", JobCommandResult{Attempts: 1}, false, recorded)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, ok := tr.FailedWith("1", selfLoop{}); ok {
			t.Error("cycle matched a recorded command")
		}
		if !tr.ClaimLog("1", selfLoop{}) {
			t.Error("ClaimLog on unmatched cycle should not claim a command")
		}
		if _, ok := tr.FailedWith("1", errors.Join(selfLoop{}, fmt.Errorf("w: %w", recorded))); !ok {
			t.Error("recorded error beside a cycle not matched")
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("trace matching did not terminate on an Unwrap cycle")
	}
}
