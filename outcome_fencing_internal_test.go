package camunda

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/retry"
)

// outcomeCase is one outcome class of a job command and the server behaviour
// that produces it.
type outcomeCase struct {
	name   string
	want   retry.Outcome
	status int // for a definite rejection
	serve  func(w http.ResponseWriter)
}

func writeStatus(code int) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) { w.WriteHeader(code) }
}

var outcomeCases = []outcomeCase{
	{name: "applied", want: retry.OutcomeApplied, serve: writeStatus(http.StatusNoContent)},
	{name: "not-applied-503", want: retry.OutcomeNotApplied, serve: writeStatus(http.StatusServiceUnavailable)},
	{name: "not-applied-429", want: retry.OutcomeNotApplied, serve: writeStatus(http.StatusTooManyRequests)},
	{name: "unknown-504", want: retry.OutcomeUnknown, serve: writeStatus(http.StatusGatewayTimeout)},
	{name: "unknown-500", want: retry.OutcomeUnknown, serve: writeStatus(http.StatusInternalServerError)},
	{name: "unknown-truncated-2xx", want: retry.OutcomeUnknown, serve: func(w http.ResponseWriter) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"a"`)
	}},
	{name: "unknown-truncated-400", want: retry.OutcomeUnknown, serve: func(w http.ResponseWriter) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"title"`)
	}},
	{name: "unknown-size-limit-400", want: retry.OutcomeUnknown, serve: func(w http.ResponseWriter) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, strings.Repeat("x", maxErrorBody+1))
	}},
	{name: "unknown-size-limit-2xx", want: retry.OutcomeUnknown, serve: func(w http.ResponseWriter) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, strings.Repeat("x", maxErrorBody+1))
	}},
	{name: "rejected-400", want: retry.OutcomeRejected, status: 400, serve: writeStatus(http.StatusBadRequest)},
	{name: "rejected-404", want: retry.OutcomeRejected, status: 404, serve: writeStatus(http.StatusNotFound)},
	{name: "rejected-409", want: retry.OutcomeRejected, status: 409, serve: writeStatus(http.StatusConflict)},
}

// Every outcome class, times two overlapping activations of the same job key
// (different lease tokens, both handlers in flight at once), through the light
// ack path and the generated client: the single classifier reads each the
// same way, neither activation's ledger sees the other's command, the worker
// sends no automatic command after the handler's own one, and each unknown
// outcome is warned exactly once per command. Run with -race.
func TestJobCommandOutcomeClassesOverlappingActivations(t *testing.T) {
	const activations = 2
	for _, tc := range outcomeCases {
		for _, generated := range []bool{false, true} {
			name := tc.name + "/light"
			if generated {
				name = tc.name + "/generated"
			}
			t.Run(name, func(t *testing.T) {
				var completions, others atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.Copy(io.Discard, r.Body)
					if strings.HasSuffix(r.URL.Path, "/completion") {
						completions.Add(1)
						tc.serve(w)
						return
					}
					others.Add(1)
					w.WriteHeader(http.StatusNoContent)
				}))
				t.Cleanup(srv.Close)
				c, buf := newAckClient(t, srv.URL)
				c.raw.GetConfig().Debug = generated
				jc := c.resolveJobCommandRetry(nil)

				var sent sync.WaitGroup
				sent.Add(activations)
				errs := make([]error, activations)
				var done sync.WaitGroup
				for i := range activations {
					done.Add(1)
					go func() {
						defer done.Done()
						job := &Job{key: "7", retries: 3, leaseToken: fmt.Sprintf("tok-%d", i)}
						h := func(ctx context.Context, job *Job) (map[string]any, error) {
							err := c.CompleteActivatedJob(ctx, job, nil)
							errs[i] = err
							sent.Done()
							sent.Wait() // both activations are inside their handler
							return nil, err
						}
						vars, herr := c.invokeHandler(context.Background(), h, job, &jc)
						c.restAck(context.Background(), job, vars, herr, jc)
					}()
				}
				done.Wait()

				for i, err := range errs {
					if tc.want == retry.OutcomeApplied {
						if err != nil {
							t.Fatalf("activation %d: err = %v, want nil", i, err)
						}
						continue
					}
					cl := classifyJobCommandErr(err)
					if cl.Outcome != tc.want || (tc.want == retry.OutcomeRejected && cl.Status != tc.status) {
						t.Fatalf("activation %d: classified %v (status %d), want %v (%d); err = %v",
							i, cl.Outcome, cl.Status, tc.want, tc.status, err)
					}
				}
				if n := others.Load(); n != 0 {
					t.Fatalf("automatic failJob/throwError sent %d times after the handler's own command", n)
				}
				if completions.Load() < activations {
					t.Fatalf("completions = %d, want at least one per activation", completions.Load())
				}
				out := buf.String()
				wantWarn := 0
				if tc.want == retry.OutcomeUnknown {
					wantWarn = activations
				}
				if got := countLines(out, "outcome unknown"); got != wantWarn {
					t.Fatalf("unknown-outcome warnings = %d, want %d\n%s", got, wantWarn, out)
				}
			})
		}
	}
}

// A command the handler sent for another job (or another activation of its
// own job) that is still in flight does not hold back this activation's
// acknowledgement; its own in-flight command does.
func TestReservationsAreScopedPerJobAndActivation(t *testing.T) {
	c, _ := newAckClient(t, "http://127.0.0.1:1")
	job := &Job{key: "7", leaseToken: "a"}
	trace := &retry.CommandTrace{}

	other := trace.Reserve("8", "x")
	otherActivation := trace.Reserve("7", "b")
	vars, err := c.checkHandlerLedger(job, trace, map[string]any{"k": 1}, nil)
	if err != nil || vars["k"] != 1 {
		t.Fatalf("blocked by another job's reservation: vars = %v, err = %v", vars, err)
	}
	other()
	otherActivation()

	own := trace.Reserve("7", "a")
	defer own()
	if _, err := c.checkHandlerLedger(job, trace, nil, nil); err == nil {
		t.Fatal("ack not held back by the activation's own in-flight command")
	} else if jce, ok := ownJobCommandErr(err, job); !ok || !jce.possiblyApplied {
		t.Fatalf("err = %v, want a possibly-applied own command error", err)
	}
}

// The gRPC classifier agrees with the REST one for the same condition.
func TestGRPCAndRESTClassifyAlike(t *testing.T) {
	for status, rest := range map[int]error{
		404: &APIError{Status: 404}, 429: &APIError{Status: 429}, 504: &APIError{Status: 504},
		409: &APIError{Status: 409}, 400: &APIError{Status: 400},
	} {
		if got := classifyJobCommandErr(rest); got != retry.Classify(status, nil) {
			t.Fatalf("status %d: %v", status, got)
		}
	}
	if got := classifyJobCommandErr(&ResponseBodyError{Status: 400, Err: ErrResponseBodyTooLarge}); got.Outcome != retry.OutcomeUnknown {
		t.Fatalf("size limit classified %v, want UNKNOWN", got.Outcome)
	}
	if !errors.Is(&ResponseBodyError{Status: 400, Err: ErrResponseBodyTooLarge}, ErrResponseBodyTooLarge) {
		t.Fatal("ResponseBodyError does not unwrap")
	}
}

// A handler that discards an unknown-outcome command's error and returns the
// error of a second command on the same activation still gets a warning for
// the discarded command, and the returned command is warned about once.
func TestEarlyReturnWarnsDiscardedUnknownCommand(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if strings.HasSuffix(r.URL.Path, "/completion") {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	t.Cleanup(srv.Close)
	c, buf := newAckClient(t, srv.URL)
	jc := c.resolveJobCommandRetry(nil)
	job := &Job{key: "7", retries: 3}
	h := func(ctx context.Context, job *Job) (map[string]any, error) {
		_ = c.CompleteJob(ctx, JobKey("7"), JobCompletionRequest{})
		return nil, c.FailJob(ctx, JobKey("7"), JobFailRequest{})
	}
	vars, herr := c.invokeHandler(context.Background(), h, job, &jc)
	c.restAck(context.Background(), job, vars, herr, jc)
	out := buf.String()
	if got := countLines(out, "outcome unknown"); got != 1 {
		t.Fatalf("unknown-outcome warnings = %d, want 1\n%s", got, out)
	}
}

// A handler that returns the error of a helper it called for another
// activation of the same job key is not acknowledged by that command: its own
// activation still gets its automatic failJob.
func TestHelperErrorForOtherActivationDoesNotSkipAck(t *testing.T) {
	var fails atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if strings.HasSuffix(r.URL.Path, "/failure") {
			fails.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.WriteHeader(http.StatusBadRequest) // definite rejection of B's completion
	}))
	t.Cleanup(srv.Close)
	c, _ := newAckClient(t, srv.URL)
	jc := c.resolveJobCommandRetry(nil)
	other := &Job{key: "7", retries: 3, leaseToken: "tok-b"}
	other.ledger = &retry.CommandTrace{}
	a := &Job{key: "7", retries: 3, leaseToken: "tok-a"}
	h := func(ctx context.Context, _ *Job) (map[string]any, error) {
		return nil, c.CompleteActivatedJob(ctx, other, nil)
	}
	vars, herr := c.invokeHandler(context.Background(), h, a, &jc)
	if _, ok := ownJobCommandErr(herr, a); ok {
		t.Fatalf("another activation's helper error was taken as this activation's: %v", herr)
	}
	c.restAck(context.Background(), a, vars, herr, jc)
	if fails.Load() != 1 {
		t.Fatalf("failJob sent %d times, want 1", fails.Load())
	}
}

// A command for another job that becomes unknown after the handler returned
// (sent on the handler's context, sharing its trace) is still warned about,
// under its own job key: the late hook claims it, so dropping it would lose
// its only warning.
func TestLateUnknownForOtherJobIsWarned(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	c, buf := newAckClient(t, srv.URL)
	jc := c.resolveJobCommandRetry(nil)
	job := &Job{key: "7", retries: 3}
	var hctx context.Context
	h := func(ctx context.Context, _ *Job) (map[string]any, error) {
		hctx = ctx
		return nil, nil
	}
	if _, err := c.invokeHandler(context.Background(), h, job, &jc); err != nil {
		t.Fatal(err)
	}
	_ = c.CompleteJob(hctx, JobKey("8"), JobCompletionRequest{})
	out := buf.String()
	if got := countLines(out, "job 8: completeJob outcome unknown"); got != 1 {
		t.Fatalf("late unknown warnings for job 8 = %d, want 1\n%s", got, out)
	}
}

// A command for another job that finished UNKNOWN before the handler returned,
// and whose error the handler discarded, is warned about under its own job
// key, exactly once, on both the plain return path and the path where the
// handler returns its own job command's error.
func TestDiscardedUnknownForOtherJobIsWarned(t *testing.T) {
	for _, ownErr := range []bool{false, true} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			if strings.Contains(r.URL.Path, "/8/") {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusBadRequest)
		}))
		c, buf := newAckClient(t, srv.URL)
		jc := c.resolveJobCommandRetry(nil)
		job := &Job{key: "7", retries: 3}
		h := func(ctx context.Context, _ *Job) (map[string]any, error) {
			_ = c.CompleteJob(ctx, JobKey("8"), JobCompletionRequest{})
			if ownErr {
				return nil, c.FailJob(ctx, JobKey("7"), JobFailRequest{})
			}
			return nil, nil
		}
		vars, herr := c.invokeHandler(context.Background(), h, job, &jc)
		c.restAck(context.Background(), job, vars, herr, jc)
		srv.Close()
		out := buf.String()
		if got := countLines(out, "job 8: completeJob outcome unknown"); got != 1 {
			t.Fatalf("ownErr=%v: warnings for job 8 = %d, want 1\n%s", ownErr, got, out)
		}
	}
}
