package retry

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

func keyedReq(t *testing.T, ctx context.Context, key string) *http.Request {
	t.Helper()
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://example.invalid/v2/jobs/"+key+"/failure", bytes.NewReader([]byte(`{}`)))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

type errAfter struct {
	r   io.Reader
	err error
}

func (e *errAfter) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if err == io.EOF {
		return n, e.err
	}
	return n, err
}

// A raw command stays registered until its response body is consumed: an
// activation that starts after headers but before the body is read must
// still observe it.
func TestPendingRegistrationLastsUntilBodyConsumed(t *testing.T) {
	for _, end := range []string{"eof", "error", "close"} {
		t.Run(end, func(t *testing.T) {
			finished := 0
			var body io.Reader = strings.NewReader(`{"ok":true}`)
			if end == "error" {
				body = &errAfter{r: body, err: io.ErrUnexpectedEOF}
			}
			tr := strictTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusNoContent, Body: io.NopCloser(body), Request: r}, nil
			}))
			tr.TraceLookup = func(string) ([]*CommandTrace, func() []*CommandTrace) {
				return nil, func() []*CommandTrace { finished++; return nil }
			}
			resp, err := tr.RoundTrip(keyedReq(t, context.Background(), "1"))
			if err != nil {
				t.Fatal(err)
			}
			if finished != 0 {
				t.Fatal("registration ended at response headers, before the body was consumed")
			}
			if end == "close" {
				_ = resp.Body.Close()
			} else {
				_, _ = io.ReadAll(resp.Body)
			}
			_ = resp.Body.Close()
			if finished != 1 {
				t.Fatalf("registration ended %d times, want 1", finished)
			}
		})
	}
}

// drainAndRestore mimics the backpressure layer: it buffers at most limit
// bytes (ignoring a read error) and hands the caller a replacement body.
func drainAndRestore(resp *http.Response, limit int64) {
	data, _ := io.ReadAll(io.LimitReader(resp.Body, limit))
	_ = resp.Body.Close()
	resp.Body = io.NopCloser(bytes.NewReader(data))
}

// An error response an outer layer replaced (capped or truncated) still
// attributes the caller's error to its command.
func TestRawErrorMatchesAcrossBodyReplacement(t *testing.T) {
	big := strings.Repeat("x", 2<<20)
	for _, tc := range []struct {
		name string
		body func() io.Reader
	}{
		{"capped", func() io.Reader { return strings.NewReader(big) }},
		{"truncated", func() io.Reader {
			return &errAfter{r: strings.NewReader(`{"title":"busy"}`), err: io.ErrUnexpectedEOF}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trace := &CommandTrace{}
			tr := strictTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(tc.body()), Request: r}, nil
			}))
			resp, err := tr.RoundTrip(keyedReq(t, WithCommandTrace(context.Background(), trace), "1"))
			if err != nil {
				t.Fatal(err)
			}
			drainAndRestore(resp, 1<<20)
			got, _ := io.ReadAll(resp.Body)
			if !trace.AttachRawError("1", got, errors.New("503")) {
				t.Fatal("raw error not attributed to its command after body replacement")
			}
		})
	}
}

// Two failed commands with equal bodies for different jobs are ambiguous: a
// body that is not the very buffer either response was read into must not be
// attributed to the handler's own command.
func TestRawErrorEqualBodiesAcrossJobs(t *testing.T) {
	trace := &CommandTrace{}
	ctx := WithCommandTrace(context.Background(), trace)
	tr := strictTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusBadRequest, Body: io.NopCloser(strings.NewReader(`{"title":"bad"}`)), Request: r}, nil
	}))
	read := func(key string) []byte {
		resp, err := tr.RoundTrip(keyedReq(t, ctx, key))
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return b
	}
	_ = read("1") // own job's error, swallowed by the handler
	other := read("2")
	if trace.AttachRawError("1", other, errors.New("other")) {
		t.Fatal("another job's error was attributed to the handler's own command")
	}
	if trace.AttachRawError("1", append([]byte(nil), other...), errors.New("copy")) {
		t.Fatal("ambiguous equal body was attributed")
	}
}

// An activation registered after a success response's headers, whose body
// then fails to read, records the command's outcome as unknown and is warned.
func TestLateActivationSeesTruncatedSuccessBody(t *testing.T) {
	late := &CommandTrace{}
	var warned []TracedCommand
	late.OnLateUnknown(func(c TracedCommand) { warned = append(warned, c) })
	late.OnRawUnknown(func(c TracedCommand) { warned = append(warned, c) })
	tr := strictTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		body := &errAfter{r: strings.NewReader(`{"ok"`), err: io.ErrUnexpectedEOF}
		return &http.Response{StatusCode: http.StatusNoContent, Body: io.NopCloser(body), Request: r}, nil
	}))
	tr.Cfg.MaxAttempts = 1
	registered := false
	tr.TraceLookup = func(string) ([]*CommandTrace, func() []*CommandTrace) {
		return nil, func() []*CommandTrace {
			if registered {
				return []*CommandTrace{late}
			}
			return nil
		}
	}
	resp, err := tr.RoundTrip(keyedReq(t, context.Background(), "1"))
	if err != nil {
		t.Fatal(err)
	}
	// The activation starts after headers and is decided before the body is read.
	registered = true
	if !late.Observe("1") {
		t.Fatal("setup: could not register the late activation")
	}
	_ = late.Seal("1") // false: the command is still in flight
	_, rerr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !errors.Is(rerr, io.ErrUnexpectedEOF) {
		t.Fatalf("setup: read error = %v", rerr)
	}
	tc, ok := late.PossiblyApplied("1")
	if !ok || !tc.Result.Unknown || !tc.Failed {
		t.Fatalf("late activation recorded truncated success as known: ok=%v %+v", ok, tc)
	}
	if len(warned) != 1 {
		t.Fatalf("unknown-outcome warnings = %d, want 1", len(warned))
	}
}

// A copied error body equal to two of the job's own failed commands is
// ambiguous between them, but it is a command error for the job either way;
// one equal to another job's failed command is not.
func TestFailedWithBodyOwnJobOnly(t *testing.T) {
	trace := &CommandTrace{}
	ctx := WithCommandTrace(context.Background(), trace)
	tr := strictTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusBadRequest, Body: io.NopCloser(strings.NewReader(`{"title":"bad"}`)), Request: r}, nil
	}))
	read := func(key string) []byte {
		resp, err := tr.RoundTrip(keyedReq(t, ctx, key))
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return b
	}
	_ = read("1")
	b := append([]byte(nil), read("1")...)
	if trace.AttachRawError("1", b, errors.New("copy")) {
		t.Fatal("ambiguous copy attributed to one command")
	}
	if _, ok := trace.FailedWithBody("1", b); !ok {
		t.Fatal("own job's command error not recognised as a command error")
	}
	_ = read("2")
	if _, ok := trace.FailedWithBody("1", b); ok {
		t.Fatal("body shared with another job's command taken as the job's own")
	}
	if _, ok := trace.FailedWithBody("1", []byte(`{"title":"other"}`)); ok {
		t.Fatal("unrelated body taken as a command error")
	}
}
