package retry

import "github.com/camunda/orchestration-cluster-api-go/v11/internal/contract"

// Settlement drives the kernel's settle machine (contract.CommandSettle) for one
// job command sent as a request (REST or a unary gRPC call): the machine says
// when the command is final and whether it may be sent again.
type Settlement struct {
	cs contract.CommandSettle
	// final is set for a job delivered over FALCON: a command left Unknown is
	// never resent. Any other command follows the job-command retry rule
	// (contract.Step), which may send it as a fresh command.
	final bool
}

// NewSettlement returns the settle state of a command that was not sent yet.
// unknownIsFinal is JobCommandPolicy.UnknownIsFinal.
func NewSettlement(unknownIsFinal bool) Settlement {
	return Settlement{cs: contract.NewCommandSettle(contract.REST, 0), final: unknownIsFinal}
}

// Observe feeds one attempt's outcome to the machine: its HTTP status, or 0 for
// a transport error, which happened after the request was sent when sent is set.
func (s *Settlement) Observe(status int, sent bool) {
	if status == 0 && !sent {
		_, s.cs = s.cs.Step(contract.EvErrorBeforeSend, 0)
		return
	}
	_, s.cs = s.cs.Step(contract.EvSend, 0)
	_, s.cs = s.cs.Step(contract.MapFrame(contract.FrameCommandResult, status).Settle, 0)
}

// MayResend reports whether the command may go out again after d, the retry
// rule's decision for the attempt last observed.
func (s *Settlement) MayResend(d contract.Decision) bool {
	if d.Action != contract.ActionRetry {
		return false
	}
	if s.cs.MaySend() {
		return true
	}
	if s.final {
		return false
	}
	// The original stays Unknown; the retry rule sends a fresh command.
	s.cs = contract.NewCommandSettle(contract.REST, 0)
	return true
}
