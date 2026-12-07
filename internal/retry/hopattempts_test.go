package retry

import "testing"

// An early (unknown-outcome) record of a redirect hop followed by that hop's
// final record must count every hop's attempts once: 307 (1) then 504→400 (2)
// is 3 requests.
func TestRecordAggregatesHopAttemptsAcrossEarlyPublication(t *testing.T) {
	tr := &CommandTrace{}
	tr.record(TracedCommand{invocation: 1, command: 1, Result: JobCommandResult{Attempts: 1}})
	tr.record(TracedCommand{invocation: 2, command: 1, Result: JobCommandResult{Attempts: 1, Unknown: true}, Failed: true})
	tr.record(TracedCommand{invocation: 2, command: 1, Result: JobCommandResult{Attempts: 2, Unknown: true}, Failed: true})
	// The outer layer's own record of the hop never lowers the count.
	tr.record(TracedCommand{invocation: 2, command: 1, Result: JobCommandResult{Attempts: 1}, Failed: true})
	if len(tr.commands) != 1 {
		t.Fatalf("got %d commands, want 1", len(tr.commands))
	}
	if got := tr.commands[0].Result.Attempts; got != 3 {
		t.Fatalf("attempts = %d, want 3", got)
	}
}
