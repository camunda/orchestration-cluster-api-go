package camunda

import (
	"fmt"
	"testing"
)

type asBpmnErr struct{ b *BpmnError }

func (e asBpmnErr) Error() string { return "custom" }
func (e asBpmnErr) As(target any) bool {
	if p, ok := target.(**BpmnError); ok {
		*p = e.b
		return true
	}
	return false
}

type asFailErr struct{ f *JobFailure }

func (e asFailErr) Error() string { return "custom" }
func (e asFailErr) As(target any) bool {
	if p, ok := target.(**JobFailure); ok {
		*p = e.f
		return true
	}
	return false
}

func TestHandlerBpmnErrorHonorsCustomAs(t *testing.T) {
	b := &BpmnError{}
	if got := handlerBpmnError(asBpmnErr{b}); got != b {
		t.Fatalf("direct custom As: got %v", got)
	}
	if got := handlerBpmnError(fmt.Errorf("w: %w", asBpmnErr{b})); got != b {
		t.Fatalf("wrapped custom As: got %v", got)
	}
	if got := handlerBpmnError(asFailErr{&JobFailure{Cause: b}}); got != nil {
		t.Fatalf("custom As JobFailure outermost must fail the job, got %v", got)
	}
}
