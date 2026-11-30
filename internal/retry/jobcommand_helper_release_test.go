package retry

import (
	"errors"
	"testing"
)

// A helper fallback record (e.g. a pre-transport serialization failure) must
// not release another command's in-flight reservation, or Seal would let the
// worker send a duplicate terminal command.
func TestRecordHelperDoesNotReleaseInFlightReservation(t *testing.T) {
	tr := &CommandTrace{}
	if err := tr.begin(reservation{jobKey: "9"}); err != nil {
		t.Fatal(err)
	}
	tr.RecordHelper("9", "completion", JobCommandResult{}, false, errTestSerialize)
	if err := tr.begin(reservation{jobKey: "9"}); !errors.Is(err, ErrTerminalCommandRefused) {
		t.Fatalf("second begin = %v, want refusal while first is in flight", err)
	}
	if tr.Seal("9") {
		t.Fatal("Seal allowed worker ack while a command is still in flight")
	}
}

type testErr string

func (e testErr) Error() string { return string(e) }

const errTestSerialize = testErr("json: unsupported value")
