package retry

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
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

// An intermediate retryable response past MaxJobCommandBody is cut at the
// limit and reports it, even though it is under the old sniff bound. The
// truncated outcome is unknown, so it is retried only where an unknown outcome
// may be retried (a completion here), as for any other unreadable body.
func TestJobCommandRetryBufferHonoursBodyLimit(t *testing.T) {
	calls := 0
	tr := strictTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: 503, Header: http.Header{}, Request: r,
			Body: io.NopCloser(strings.NewReader(strings.Repeat("x", MaxJobCommandBody+1)))}, nil
	}))
	resp, err := tr.RoundTrip(jobCmd(t, "completion", `{}`, context.Background()))
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.ReadAll(resp.Body)
	if !errors.Is(err, ErrBodyTooLarge) || calls < 1 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

// The reservation is held until the body is consumed or closed, and a body
// read failure after RoundTrip makes the traced command unknown.
func TestJobCommandReservationHeldUntilBodyConsumed(t *testing.T) {
	for _, tc := range []struct {
		name    string
		body    io.Reader
		unknown bool
	}{
		{"read fails", io.MultiReader(strings.NewReader("{"), errReader{io.ErrUnexpectedEOF}), true},
		{"too large", strings.NewReader(strings.Repeat("x", MaxJobCommandBody+1)), true},
		{"complete", strings.NewReader("{}"), false},
	} {
		trace := &CommandTrace{}
		ctx := WithCommandTrace(context.Background(), trace)
		tr := strictTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 400, Header: http.Header{}, Request: r, Body: io.NopCloser(tc.body)}, nil
		}))
		resp, err := tr.RoundTrip(jobCmd(t, "completion", `{}`, ctx))
		if err != nil {
			t.Fatal(err)
		}
		if _, ok, inFlight := trace.AckBlocker("7", ""); ok || !inFlight {
			t.Fatalf("%s: before read ok=%v inFlight=%v", tc.name, ok, inFlight)
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		_, ok, inFlight := trace.AckBlocker("7", "")
		if inFlight || ok != tc.unknown {
			t.Fatalf("%s: after read ok=%v inFlight=%v", tc.name, ok, inFlight)
		}
	}
}
