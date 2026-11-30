package retry

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestClassifyTable(t *testing.T) {
	transport := errors.New("connection reset")
	cases := []struct {
		name   string
		status int
		err    error
		want   Outcome
	}{
		{"2xx", 204, nil, OutcomeApplied},
		{"429", 429, nil, OutcomeNotApplied},
		{"503", 503, nil, OutcomeNotApplied},
		{"pre-send", 0, MarkPreSend(transport), OutcomeNotApplied},
		{"transport after send", 0, transport, OutcomeUnknown},
		{"500", 500, nil, OutcomeUnknown},
		{"502", 502, nil, OutcomeUnknown},
		{"504", 504, nil, OutcomeUnknown},
		{"400", 400, nil, OutcomeRejected},
		{"404", 404, nil, OutcomeRejected},
		{"409", 409, nil, OutcomeRejected},
		{"truncated 2xx", 200, transport, OutcomeUnknown},
		{"body read 400", 400, &BodyReadError{Status: 400, Err: transport}, OutcomeUnknown},
		{"size limit 400", 400, &BodyReadError{Status: 400, Err: ErrBodyTooLarge}, OutcomeUnknown},
		{"size limit 503", 503, &BodyReadError{Status: 503, Err: ErrBodyTooLarge}, OutcomeUnknown},
		{"size limit no status", 0, &BodyReadError{Status: 429, Err: ErrBodyTooLarge}, OutcomeUnknown},
	}
	for _, c := range cases {
		got := Classify(c.status, c.err)
		if got.Outcome != c.want {
			t.Errorf("%s: %v, want %v", c.name, got.Outcome, c.want)
		}
		if c.want == OutcomeRejected && got.Status != c.status {
			t.Errorf("%s: status %d, want %d", c.name, got.Status, c.status)
		}
	}
}

func TestReadBodyLimit(t *testing.T) {
	data, err := ReadBody(strings.NewReader("abcd"), 400, 4)
	if err != nil || string(data) != "abcd" {
		t.Fatalf("exact limit: %q %v", data, err)
	}
	_, err = ReadBody(strings.NewReader("abcde"), 400, 4)
	var bre *BodyReadError
	if !errors.As(err, &bre) || !errors.Is(err, ErrBodyTooLarge) || bre.Status != 400 {
		t.Fatalf("over limit: %v", err)
	}
	if Classify(400, err).Outcome != OutcomeUnknown {
		t.Fatal("size limit not unknown")
	}
}

func TestLimitJobCommandBody(t *testing.T) {
	ok := LimitJobCommandBody(io.NopCloser(bytes.NewReader(make([]byte, MaxJobCommandBody))), 200)
	if _, err := io.ReadAll(ok); err != nil {
		t.Fatalf("body at the limit: %v", err)
	}
	big := LimitJobCommandBody(io.NopCloser(bytes.NewReader(make([]byte, MaxJobCommandBody+1))), 400)
	if _, err := io.ReadAll(big); !errors.Is(err, ErrBodyTooLarge) || Classify(400, err).Outcome != OutcomeUnknown {
		t.Fatalf("body over the limit: %v", err)
	}
}

func TestReservationScopedPerJobAndActivation(t *testing.T) {
	tr := &CommandTrace{}
	rel := tr.Reserve("1", "a")
	if !tr.InFlight("1", "a") {
		t.Fatal("own activation not in flight")
	}
	if tr.InFlight("2", "a") || tr.InFlight("1", "b") {
		t.Fatal("reservation leaked to another job or activation")
	}
	rel()
	rel() // idempotent
	if tr.InFlight("1", "a") {
		t.Fatal("not released")
	}
}

// Concurrent claimers of the same unknown commands each get a disjoint share:
// every command is warned exactly once.
func TestClaimUnloggedUnknownOncePerCommand(t *testing.T) {
	tr := &CommandTrace{}
	ids := make([]uint64, 0, 10)
	for range 10 {
		ids = append(ids, tr.record(TracedCommand{JobKey: "1", Failed: true, Result: JobCommandResult{Unknown: true}}))
	}
	var claimed atomic.Int32
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if i%2 == 0 {
				claimed.Add(int32(len(tr.ClaimUnloggedUnknown("1", ""))))
				return
			}
			if tr.MarkLoggedID(ids[i]) {
				claimed.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := claimed.Load(); got != 10 {
		t.Fatalf("claims = %d, want 10 (one per command)", got)
	}
}
