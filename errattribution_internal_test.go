package camunda

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/diag"
	"github.com/camunda/orchestration-cluster-api-go/v11/internal/retry"
)

// asOnlyErr exposes the error it adapts only through an As(any) bool hook,
// without Unwrap.
type asOnlyErr struct{ inner error }

func (e asOnlyErr) Error() string        { return "adapted: " + e.inner.Error() }
func (e asOnlyErr) As(target any) bool   { return errors.As(e.inner, target) }
func (e asOnlyErr) Is(target error) bool { return errors.Is(e.inner, target) }

// asOnlyNoIs is an As-only adapter without an Is hook either.
type asOnlyNoIs struct{ inner error }

func (e asOnlyNoIs) Error() string      { return "adapted: " + e.inner.Error() }
func (e asOnlyNoIs) As(target any) bool { return errors.As(e.inner, target) }

// asOnlySliceErr is a non-comparable As-only adapter: comparing two of them as
// error interfaces with == panics.
type asOnlySliceErr struct {
	inner error
	tags  []string
}

func (e asOnlySliceErr) Error() string      { return "sliced: " + e.inner.Error() }
func (e asOnlySliceErr) As(target any) bool { return errors.As(e.inner, target) }

// selfAsSliceErr yields a copy of itself through its *error hook.
type selfAsSliceErr struct{ tags []string }

func (e selfAsSliceErr) Error() string { return "self" }
func (e selfAsSliceErr) As(target any) bool {
	if p, ok := target.(*error); ok {
		*p = e
		return true
	}
	return false
}

// selfAsFuncErr yields a copy of itself through its *error hook and holds a
// callback, so reflect.DeepEqual never reports the copy equal to itself.
type selfAsFuncErr struct{ cb func() }

func (e selfAsFuncErr) Error() string { return "self-func" }
func (e selfAsFuncErr) As(target any) bool {
	switch p := target.(type) {
	case *error:
		*p = e
		return true
	case *interface{ Unwrap() error }:
		*p = selfUnwrapFuncErr(e)
		return true
	}
	return false
}

// selfUnwrapFuncErr is a different type, so it is checked separately.
type selfUnwrapFuncErr struct{ cb func() }

func (e selfUnwrapFuncErr) Error() string { return "unwrap-func" }
func (e selfUnwrapFuncErr) Unwrap() error { return nil }

// A self-yielding As-only adapter whose value is not reflexively DeepEqual (a
// func field) must not make the walkers loop forever.
func TestSelfYieldingAdapterWithCallbackTerminates(t *testing.T) {
	adapter := selfAsFuncErr{cb: func() {}}
	// Its self-copy yield never finishes within the budget, so the adapter
	// is opaque: no subtree is chosen and the outcome is unknown.
	if sub := asHookSubtree(adapter); sub != nil {
		t.Fatalf("self-yielding adapter subtree = %v, want nil (unknown)", sub)
	}
	onlySelf := selfAsFuncOnly{cb: func() {}}
	if sub := asHookSubtree(onlySelf); sub != nil {
		t.Fatalf("self-yielding adapter subtree = %v, want nil", sub)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = isJoinedErr(adapter)
		_ = isJoinedErr(onlySelf)
		_ = foreignJobCommandErr(onlySelf, &Job{})
		_, _ = ownJobCommandErr(onlySelf, &Job{})
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("walkers did not terminate on a self-yielding adapter with a callback")
	}
}

// selfAsFuncOnly yields only a copy of itself and holds a callback.
type selfAsFuncOnly struct{ cb func() }

func (e selfAsFuncOnly) Error() string { return "self-func-only" }
func (e selfAsFuncOnly) As(target any) bool {
	if p, ok := target.(*error); ok {
		*p = e
		return true
	}
	return false
}

func TestSameErrorNonComparable(t *testing.T) {
	a := asOnlySliceErr{inner: errors.New("x"), tags: []string{"a"}}
	b := asOnlySliceErr{inner: errors.New("y"), tags: []string{"b"}}
	if sameError(a, b) || !sameError(a, a) {
		t.Fatal("sameError on non-comparable adapters")
	}
	// A comparable struct holding a non-comparable value in an interface field.
	ca, cb := asOnlyErr{a}, asOnlyErr{b}
	if sameError(ca, cb) || !sameError(ca, ca) {
		t.Fatal("sameError on comparable wrappers of non-comparable values")
	}
	if sub := asHookSubtree(selfAsSliceErr{tags: []string{"s"}}); sub != nil {
		t.Fatalf("self-yielding adapter subtree = %v, want nil", sub)
	}
}

// Camunda/orchestration-cluster-api-go#321 (1): the error-tree walkers honor a
// node's As(any) bool hook, so an untraced own completion timeout behind an
// As-only adapter keeps its request attribution and never leads to failJob.
func TestAsOnlyAdapterKeepsOwnCommandAttribution(t *testing.T) {
	untraced := func(srvURL string) error {
		reqURL := srvURL + "/v2/jobs/9/completion"
		return &testSDKRequestError{err: &url.Error{Op: "Post", URL: reqURL, Err: context.DeadlineExceeded},
			method: http.MethodPost, url: reqURL}
	}
	for _, tc := range []struct {
		name    string
		combine func(stale, current error) error
	}{
		{"adapter alone", func(_, c error) error { return asOnlyErr{c} }},
		{"adapter alone, no Is", func(_, c error) error { return asOnlyNoIs{c} }},
		{"join stale, adapter", func(s, c error) error { return errors.Join(s, asOnlyErr{c}) }},
		{"join adapter, stale", func(s, c error) error { return errors.Join(asOnlyNoIs{c}, s) }},
		{"adapter around join", func(s, c error) error { return asOnlyNoIs{errors.Join(s, c)} }},
		{"adapter around join current first", func(s, c error) error { return asOnlyErr{errors.Join(c, s)} }},
		{"adapter around join of two requests", func(_, c error) error {
			other := &testSDKRequestError{err: errors.New("rejected"), method: http.MethodPost,
				url: "http://other.example.com/v2/jobs/8/completion"}
			return asOnlyNoIs{errors.Join(other, c)}
		}},
		{"nested non-comparable adapters", func(s, c error) error {
			return asOnlySliceErr{inner: asOnlySliceErr{inner: errors.Join(s, c), tags: []string{"in"}}, tags: []string{"out"}}
		}},
		{"selective hook around join, foreign command first", func(s, c error) error {
			return selectiveAs{inner: errors.Join(s, c)}
		}},
		{"selective hook around join, foreign request first", func(_, c error) error {
			other := &testSDKRequestError{err: errors.New("rejected"), method: http.MethodPost,
				url: "http://other.example.com/v2/jobs/8/completion"}
			return selectiveAs{inner: errors.Join(other, c)}
		}},
		{"eight nested adapters and wrappers", func(s, c error) error {
			e := errors.Join(s, c)
			for i := 0; i < 8; i++ {
				if i%2 == 0 {
					e = asOnlyNoIs{fmt.Errorf("w%d: %w", i, e)}
				} else {
					e = selectiveAs{inner: fmt.Errorf("w%d: %w", i, e)}
				}
			}
			return e
		}},
		{"wrapped adapter in join", func(s, c error) error {
			return fmt.Errorf("h: %w", errors.Join(s, fmt.Errorf("w: %w", asOnlyNoIs{c})))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newAckServer(t, http.StatusNoContent)
			c, _ := newAckClient(t, srv.URL)
			jc := c.resolveJobCommandRetry(nil)

			first := &Job{key: "9", retries: 3}
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				return nil, c.CompleteActivatedJob(ctx, j, nil)
			}, first, jc)
			c.restAck(context.Background(), first, vars, err, jc)

			second := &Job{key: "9", retries: 3}
			vars, err = c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				stale := c.CompleteActivatedJob(context.Background(), first, nil)
				return nil, tc.combine(stale, untraced(srv.URL))
			}, second, jc)
			c.restAck(context.Background(), second, vars, err, jc)
			if got := srv.failures.Load(); got != 0 {
				t.Fatalf("failJob sent %d times, want 0 (handler error: %v)", got, err)
			}
		})
	}
}

// Camunda/orchestration-cluster-api-go#321 (2): a saved raw-client
// CompleteJob(...).Execute() rejection for lease A carries its lease identity,
// so joined with a saved-context refusal it is never attributed to lease B and
// never suppresses B's automatic failJob.
func TestSavedRawClientRejectionKeepsLeaseIdentity(t *testing.T) {
	for _, tc := range []struct {
		name    string
		combine func(stale, saved error) error
		want    int32 // an As hook is incomplete attribution: no automatic failJob
	}{
		{"join", func(s, v error) error { return errors.Join(s, v) }, 1},
		{"join saved first", func(s, v error) error { return errors.Join(v, s) }, 1},
		{"wrapped join", func(s, v error) error { return fmt.Errorf("h: %w", errors.Join(s, v)) }, 1},
		{"adapted saved", func(s, v error) error { return errors.Join(s, asOnlyNoIs{v}) }, 0},
		{"saved alone", func(_, v error) error { return v }, 1},
		{"adapter around join", func(s, v error) error { return asOnlyNoIs{errors.Join(s, v)} }, 0},
		{"adapter around join saved first", func(s, v error) error { return asOnlyErr{errors.Join(v, s)} }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var failures atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/failure"):
					failures.Add(1)
					w.WriteHeader(http.StatusNoContent)
				case strings.HasSuffix(r.URL.Path, "/completion"):
					w.WriteHeader(http.StatusBadRequest)
				default:
					w.WriteHeader(http.StatusNoContent)
				}
			}))
			t.Cleanup(srv.Close)
			c, _ := newAckClient(t, srv.URL)
			jc := c.resolveJobCommandRetry(nil)

			first := &Job{key: "9", retries: 3, leaseToken: "A"}
			var savedCtx context.Context
			var saved error
			vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				savedCtx = ctx
				body := camundaapi.JobCompletionRequest{}
				body.SetJobLeaseToken(camundaapi.JobLeaseToken("A"))
				_, saved = c.Raw().JobAPI.CompleteJob(ctx, "9").JobCompletionRequest(body).Execute()
				return nil, saved
			}, first, jc)
			c.restAck(context.Background(), first, vars, err, jc)
			if saved == nil {
				t.Fatal("raw completion did not fail")
			}
			before := failures.Load()

			second := &Job{key: "9", retries: 3, leaseToken: "B"}
			vars, err = c.invokeHandler(context.Background(), func(ctx context.Context, j *Job) (map[string]any, error) {
				stale := c.CompleteJob(savedCtx, "9", camundaapi.JobCompletionRequest{})
				return nil, tc.combine(stale, saved)
			}, second, jc)
			c.restAck(context.Background(), second, vars, err, jc)
			if got := failures.Load() - before; got != tc.want {
				t.Fatalf("failJob sent %d times for lease B, want %d", got, tc.want)
			}
		})
	}
}

// cycA and cycB yield each other through their *error hooks.
type cycA struct{ b *cycB }
type cycB struct{ a *cycA }

func (e *cycA) Error() string { return "cyc-a" }
func (e *cycA) As(target any) bool {
	if p, ok := target.(*error); ok {
		*p = e.b
		return true
	}
	return false
}
func (e *cycB) Error() string { return "cyc-b" }
func (e *cycB) As(target any) bool {
	if p, ok := target.(*error); ok {
		*p = e.a
		return true
	}
	return false
}

// loopAdapter yields an Unwrap wrapper that points back at the adapter.
type loopAdapter struct{ name string }
type loopWrap struct{ back error }

func (e *loopAdapter) Error() string { return e.name }
func (e *loopAdapter) As(target any) bool {
	if p, ok := target.(*error); ok {
		*p = loopWrap{back: e}
		return true
	}
	return false
}
func (e loopWrap) Error() string { return "wrap" }
func (e loopWrap) Unwrap() error { return e.back }

// selectiveAs declines *error but delegates every other target to errors.As
// on what it wraps.
type selectiveAs struct{ inner error }

func (e selectiveAs) Error() string { return "selective: " + e.inner.Error() }
func (e selectiveAs) As(target any) bool {
	if _, ok := target.(*error); ok {
		return false
	}
	return errors.As(e.inner, target)
}

// Cycles across As and Unwrap edges (A->B->A, adapter->wrapper->adapter) must
// not make the walkers loop.
func TestAsUnwrapCyclesTerminate(t *testing.T) {
	a := &cycA{}
	a.b = &cycB{a: a}
	l := &loopAdapter{name: "loop"}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for _, e := range []error{a, a.b, l} {
			_ = isJoinedErr(e)
			_ = foreignJobCommandErr(e, &Job{})
			_, _ = ownJobCommandErr(e, &Job{})
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("walkers did not terminate on an As/Unwrap cycle")
	}
}

// A hook that declines *error must still expose the request wrapper enclosing
// a joined transport cause, not the nested join.
func TestSelectiveAsHookKeepsRequestBoundary(t *testing.T) {
	reqURL := "http://example.com/v2/jobs/9/completion"
	req := &testSDKRequestError{err: errors.Join(context.DeadlineExceeded, errors.New("x")),
		method: http.MethodPost, url: reqURL}
	sub := asHookSubtree(selectiveAs{inner: req})
	if sub != error(req) {
		t.Fatalf("subtree = %T, want the request error", sub)
	}
	if isJoinedErr(selectiveAs{inner: req}) {
		t.Fatal("request error behind a selective hook treated as a join")
	}
}

// A selective As hook around a join too wide for the node budget must not
// select a smaller projection (a stale command alone) and so classify the
// adapter as foreign, hiding this activation's own completion timeout.
func TestBudgetExhaustedJoinIsNotForeign(t *testing.T) {
	job := &Job{key: "9", leaseToken: "current"}
	stale := &jobCommandError{command: "completeJob", jobKey: "9", leaseToken: "old", err: errors.New("stale")}
	own := &testSDKRequestError{err: context.DeadlineExceeded, method: http.MethodPost,
		url: "http://example.com/v2/jobs/9/completion"}
	parts := []error{stale, own}
	for i := 0; i < maxHookWalkNodes+10; i++ {
		parts = append(parts, fmt.Errorf("unrelated %d", i))
	}
	adapter := selectiveAs{inner: errors.Join(parts...)}
	if sub := asHookSubtree(adapter); sub != nil {
		t.Fatalf("subtree = %T, want nil (incomplete attribution)", sub)
	}
	if foreignJobCommandErr(adapter, job) {
		t.Fatal("budget-exhausted join classified as foreign")
	}
}

// disjointAs declines *error and both Unwrap targets but forwards the
// attribution targets: its yields (a stale command and the current request)
// are disjoint, so no single subtree encloses them.
type disjointAs struct {
	stale *jobCommandError
	req   error
	api   *APIError
}

func (e disjointAs) Error() string { return "disjoint" }
func (e disjointAs) As(target any) bool {
	switch t := target.(type) {
	case **jobCommandError:
		*t = e.stale
		return true
	case *interface{ SDKRequest() (string, string) }:
		return e.req != nil && errors.As(e.req, t)
	case **APIError:
		if e.api == nil {
			return false
		}
		*t = e.api
		return true
	}
	return false
}

func TestDisjointAsHookYieldsAttributedIndependently(t *testing.T) {
	job := &Job{key: "9", leaseToken: "cur"}
	stale := &jobCommandError{command: "completeJob", jobKey: "9", leaseToken: "old", err: errors.New("stale")}
	own := &testSDKRequestError{err: context.DeadlineExceeded, method: http.MethodPost,
		url: "http://example.com/v2/jobs/9/completion"}
	adapter := disjointAs{stale: stale, req: own}
	if !asHookAmbiguous(adapter) {
		t.Fatal("disjoint yields not reported ambiguous")
	}
	if asHookSubtree(adapter) != nil {
		t.Fatal("disjoint yields reduced to one subtree")
	}
	if foreignJobCommandErr(adapter, job) {
		t.Fatal("disjoint adapter classified as foreign")
	}
	c := &CamundaClient{}
	if c.foreignTracedErr(adapter, job, &retry.CommandTrace{}) {
		t.Fatal("disjoint adapter classified as traced-foreign")
	}
	if !isJoinedErr(adapter) {
		t.Fatal("disjoint adapter attributed as a whole")
	}
}

// An adapter exposing a stale command and the current completion's
// request-attributed *APIError (declining every other target) must not be
// classified as wholly foreign: the current command's outcome is unknown.
func TestDisjointAsHookAPIErrorYieldAttributedIndependently(t *testing.T) {
	job := &Job{key: "9", leaseToken: "cur"}
	stale := &jobCommandError{command: "completeJob", jobKey: "9", leaseToken: "old", err: errors.New("stale")}
	api := &APIError{Status: http.StatusGatewayTimeout, requestMethod: http.MethodPost,
		requestURL: "http://example.com/v2/jobs/9/completion", requestLeaseToken: "cur", requestTokenKnown: true}
	adapter := disjointAs{stale: stale, api: api}
	if !asHookAmbiguous(adapter) {
		t.Fatal("disjoint yields not reported ambiguous")
	}
	if asHookSubtree(adapter) != nil {
		t.Fatal("disjoint yields reduced to one subtree")
	}
	if foreignJobCommandErr(adapter, job) {
		t.Fatal("disjoint adapter with current APIError classified as foreign")
	}
	c := &CamundaClient{}
	if c.foreignTracedErr(adapter, job, &retry.CommandTrace{}) {
		t.Fatal("disjoint adapter with current APIError classified as traced-foreign")
	}
	if !isJoinedErr(adapter) {
		t.Fatal("disjoint adapter attributed as a whole")
	}
}

// The current activation's own command error behind a disjoint hook is found.
func TestDisjointAsHookFindsOwnCommand(t *testing.T) {
	job := &Job{key: "9", leaseToken: "cur"}
	stale := &jobCommandError{command: "completeJob", jobKey: "9", leaseToken: "old", err: errors.New("stale")}
	cur := &jobCommandError{command: "completeJob", jobKey: "9", leaseToken: "cur", err: context.DeadlineExceeded, unknown: true}
	adapter := disjointAs{stale: stale, req: &testSDKRequestError{err: cur, method: http.MethodPost,
		url: "http://example.com/v2/jobs/9/completion"}}
	c := &CamundaClient{}
	marked := c.markTracedJobCommandErr(adapter, job, &retry.CommandTrace{})
	if _, ok := ownJobCommandErr(marked, job); !ok {
		t.Fatalf("own command behind disjoint hook not attributed: %T", marked)
	}
}

// A wide join behind a selective hook that holds a command of this job fails
// closed to an unknown outcome of this activation: no automatic failJob.
func TestBudgetExhaustedJoinFailsClosed(t *testing.T) {
	job := &Job{key: "9", leaseToken: "cur"}
	stale := &jobCommandError{command: "completeJob", jobKey: "9", leaseToken: "old", err: errors.New("stale")}
	parts := []error{stale, context.DeadlineExceeded}
	for i := 0; i < maxHookWalkNodes+10; i++ {
		parts = append(parts, fmt.Errorf("unrelated %d", i))
	}
	adapter := selectiveAs{inner: errors.Join(parts...)}
	c := &CamundaClient{}
	marked := c.markTracedJobCommandErr(adapter, job, &retry.CommandTrace{})
	jce, ok := ownJobCommandErr(marked, job)
	if !ok || !jce.unknown || !jce.possiblyApplied {
		t.Fatalf("incomplete attribution did not fail closed: %T %+v", marked, jce)
	}
	// An unfinished walk is ambiguous whatever it saw: unknown outcome, no
	// automatic failJob, without attributing the rest.
	plain := selectiveAs{inner: errors.Join(parts[1:]...)}
	if jce, ok := ownJobCommandErr(c.markTracedJobCommandErr(plain, job, &retry.CommandTrace{}), job); !ok || !jce.unknown {
		t.Fatal("unfinished walk not treated as an unknown outcome")
	}
}

// A wide join behind an As-only adapter whose first part is another job's
// request error and which also holds this job's unknown completion: the walk
// exhausts its budget, so ownership is ambiguous and must not fall back to the
// first projection (job 8), which would allow an automatic failJob of job 9.
func TestBudgetExhaustedForeignJobFirstWideJoinIsUnknown(t *testing.T) {
	job := &Job{key: "9", leaseToken: "cur"}
	cfg, err := loadConfig(func(string) string { return "" }, nil, WithRestAddress("http://example.com"), WithNoAuth())
	if err != nil {
		t.Fatal(err)
	}
	c := &CamundaClient{cfg: cfg}
	parts := []error{
		&testSDKRequestError{err: errors.New("job 8 failed"), method: http.MethodPost, url: "http://example.com/v2/jobs/8/completion"},
		&testSDKRequestError{err: context.DeadlineExceeded, method: http.MethodPost, url: "http://example.com/v2/jobs/9/completion"},
	}
	for i := 0; i < maxHookWalkNodes+10; i++ {
		parts = append(parts, fmt.Errorf("unrelated %d", i))
	}
	marked := c.markTracedJobCommandErr(selectiveAs{inner: errors.Join(parts...)}, job, &retry.CommandTrace{})
	jce, ok := ownJobCommandErr(marked, job)
	if !ok || !jce.unknown || !jce.possiblyApplied {
		t.Fatalf("ambiguous wide join not an unknown outcome: %T %+v", marked, jce)
	}
}

// An unleased activation's hook exposing a saved helper's command error, that
// helper's nested *APIError, and an unrelated request error is an As hook:
// attribution is incomplete, so the outcome is unknown (never a detached
// definite own error). An independent own yield is still found.
func TestNestedAsHookProjectionNotAttributed(t *testing.T) {
	trace := &retry.CommandTrace{}
	job := &Job{key: "9", ledger: trace}
	api := &APIError{Status: http.StatusGatewayTimeout, requestMethod: http.MethodPost,
		requestURL: "http://example.com/v2/jobs/9/completion"}
	saved := &jobCommandError{command: "completeJob", jobKey: "9", activation: &retry.CommandTrace{}, err: api}
	unrelated := &testSDKRequestError{err: errors.New("boom"), method: http.MethodGet,
		url: "http://example.com/v2/process-instances/1"}
	adapter := disjointAs{stale: saved, api: api, req: unrelated}
	cfg, err := loadConfig(func(string) string { return "" }, nil, WithRestAddress("http://example.com"), WithNoAuth())
	if err != nil {
		t.Fatal(err)
	}
	c := &CamundaClient{cfg: cfg}
	if jce, ok := ownJobCommandErr(c.markTracedJobCommandErr(adapter, job, trace), job); !ok || !jce.unknown || jce.err != nil {
		t.Fatalf("As-hook adapter not an unknown outcome: %+v", jce)
	}
	// Disjoint: the own command is an independent yield, not nested.
	cur := &jobCommandError{command: "completeJob", jobKey: "9", activation: trace, err: context.DeadlineExceeded, unknown: true}
	own := disjointAs{stale: saved, api: api, req: &testSDKRequestError{err: cur, method: http.MethodPost,
		url: "http://example.com/v2/jobs/9/completion"}}
	if _, ok := ownJobCommandErr(c.markTracedJobCommandErr(own, job, trace), job); !ok {
		t.Fatal("independent own yield beside a nested projection not attributed")
	}
}

// A wide join behind a selective hook that holds only raw request errors of
// this job's command (no *jobCommandError wrapper) also fails closed: the
// truncated walk may have dropped this activation's own request error next
// to a saved one of another activation.
func TestBudgetExhaustedRawRequestJoinFailsClosed(t *testing.T) {
	job := &Job{key: "9", leaseToken: "cur"}
	cfg, err := loadConfig(func(string) string { return "" }, nil, WithRestAddress("http://example.com"), WithNoAuth())
	if err != nil {
		t.Fatal(err)
	}
	c := &CamundaClient{cfg: cfg}
	savedA := &tokenSDKRequestError{testSDKRequestError{err: errors.New("stale"), method: http.MethodPost,
		url: "http://example.com/v2/jobs/9/completion"}, "old"}
	ownB := &tokenSDKRequestError{testSDKRequestError{err: context.DeadlineExceeded, method: http.MethodPost,
		url: "http://example.com/v2/jobs/9/completion"}, "cur"}
	parts := []error{savedA, ownB}
	for i := 0; i < maxHookWalkNodes+10; i++ {
		parts = append(parts, fmt.Errorf("unrelated %d", i))
	}
	marked := c.markTracedJobCommandErr(selectiveAs{inner: errors.Join(parts...)}, job, &retry.CommandTrace{})
	jce, ok := ownJobCommandErr(marked, job)
	if !ok || !jce.unknown || !jce.possiblyApplied {
		t.Fatalf("incomplete raw-request attribution did not fail closed: %T %+v", marked, jce)
	}
	// restAck sends nothing, but warns that the outcome is unknown: no trace
	// warning covers an untraced raw request error.
	buf := &syncBuffer{}
	c.logger = diag.New(diag.LevelTrace, buf, fixedNow{})
	c.restAck(context.Background(), job, nil, marked, JobCommandRetryConfig{})
	if out := buf.String(); !strings.Contains(out, "outcome unknown") {
		t.Fatalf("log = %q, want an unknown-outcome warning", out)
	}
}

// tokenSDKRequestError is a raw request error that records its lease token.
type tokenSDKRequestError struct {
	testSDKRequestError
	token string
}

func (e *tokenSDKRequestError) SDKRequestLeaseToken() (string, bool) { return e.token, true }

// fixedNow is a diag.Clock for log assertions.
type fixedNow struct{}

func (fixedNow) Now() time.Time { return time.Unix(0, 0) }

// selfUnwrapErr unwraps to itself: a cycle wholly inside a hook yield.
type selfUnwrapErr struct{}

func (e *selfUnwrapErr) Error() string { return "self" }
func (e *selfUnwrapErr) Unwrap() error { return e }

// TestSelfUnwrappingChainsTerminate: chain walkers must not hang on a
// wrapper whose Unwrap returns itself.
func TestSelfUnwrappingChainsTerminate(t *testing.T) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		e := &selfUnwrapErr{}
		_ = isJoinedErr(e)
		_ = foreignJobCommandErr(e, &Job{key: "1"})
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("chain walk did not terminate on a self-unwrapping wrapper")
	}
}

// selfLoopWrap's Unwrap returns itself: a cycle only a bounded walk survives.
type selfLoopWrap struct{}

func (selfLoopWrap) Error() string   { return "loop" }
func (w selfLoopWrap) Unwrap() error { return w }

// asLoopAdapter is As-only and yields a selfLoopWrap through its hook.
type asLoopAdapter struct{}

func (asLoopAdapter) Error() string { return "adapter" }
func (asLoopAdapter) As(target any) bool {
	if p, ok := target.(*selfLoopWrap); ok {
		*p = selfLoopWrap{}
		return true
	}
	if p, ok := target.(*error); ok {
		*p = selfLoopWrap{}
		return true
	}
	return false
}

func TestOwnJobCommandErrTerminatesOnHookYieldedUnwrapCycle(t *testing.T) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, ok := ownJobCommandErr(asLoopAdapter{}, &Job{}); ok {
			t.Error("cycle reported as own job command error")
		}
		if _, ok := ownJobCommandErr(selfLoopWrap{}, &Job{}); ok {
			t.Error("cycle reported as own job command error")
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("ownJobCommandErr did not terminate on an Unwrap cycle")
	}
}

func TestMarkTracedJobCommandErrTerminatesOnSelfUnwrappingAdapters(t *testing.T) {
	c := &CamundaClient{}
	job := &Job{key: "1", leaseToken: "cur"}
	// A populated trace: matching a yielded cyclic error against a recorded
	// failed command must be bounded too (it runs errors.Is-like matching).
	populated := &retry.CommandTrace{}
	populated.RecordHelper("1", "completion", retry.JobCommandResult{Attempts: 1}, false, errors.New("recorded failure"))
	for _, err := range []error{asLoopAdapter{}, selfLoopWrap{}, errors.Join(asLoopAdapter{}, selfLoopWrap{})} {
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = c.markTracedJobCommandErr(err, job, &retry.CommandTrace{})
			_ = c.markTracedJobCommandErr(err, job, populated)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("markTracedJobCommandErr did not terminate on %T", err)
		}
	}
}

// A wide unrelated join before a nested join holding this activation's own
// command error exhausts the shared node budget; attribution is then
// incomplete and must fail closed to an unknown outcome, never fall back to
// the handler error (which restAck would answer with an automatic failJob).
func TestSharedBudgetExhaustionFailsClosedForNestedOwnPart(t *testing.T) {
	job := &Job{key: "9", leaseToken: "cur"}
	cfg, err := loadConfig(func(string) string { return "" }, nil, WithRestAddress("http://example.com"), WithNoAuth())
	if err != nil {
		t.Fatal(err)
	}
	c := &CamundaClient{cfg: cfg}
	ownTimeout := &tokenSDKRequestError{testSDKRequestError{err: context.DeadlineExceeded, method: http.MethodPost,
		url: "http://example.com/v2/jobs/9/completion"}, "cur"}
	var wide []error
	for i := 0; i < maxHookWalkNodes+10; i++ {
		wide = append(wide, errors.Join(fmt.Errorf("unrelated %d", i)))
	}
	joined := errors.Join(errors.Join(wide...), errors.Join(errors.New("other"), ownTimeout))
	marked := c.markTracedJobCommandErr(joined, job, &retry.CommandTrace{})
	jce, ok := ownJobCommandErr(marked, job)
	if !ok || !jce.unknown || !jce.possiblyApplied {
		t.Fatalf("budget-exhausted attribution did not fail closed: %T %+v", marked, jce)
	}
	buf := &syncBuffer{}
	c.logger = diag.New(diag.LevelTrace, buf, fixedNow{})
	c.restAck(context.Background(), job, nil, marked, JobCommandRetryConfig{})
	out := buf.String()
	if !strings.Contains(out, "outcome unknown") || strings.Contains(strings.ToLower(out), "failjob") {
		t.Fatalf("log = %q, want an unknown-outcome warning and no failJob", out)
	}
}

// nestedFwdErr is an As-only adapter forwarding only *error (to its inner
// error) and SDKRequest targets (through errors.As on it).
type nestedFwdErr struct{ inner error }

func (e nestedFwdErr) Error() string { return "fwd: " + e.inner.Error() }
func (e nestedFwdErr) As(target any) bool {
	if p, ok := target.(*error); ok {
		*p = e.inner
		return true
	}
	if p, ok := target.(*interface{ SDKRequest() (string, string) }); ok {
		return errors.As(e.inner, p)
	}
	return false
}

// A distinct nested adapter of the adapter's own type whose tree exceeds the
// node budget is not a self-copy cycle: attribution must fail closed.
func TestNestedSameTypeAdapterExhaustedIsIncomplete(t *testing.T) {
	parts := make([]error, 0, maxHookWalkNodes+10)
	parts = append(parts, &jobCommandError{})
	for i := 0; i < maxHookWalkNodes+5; i++ {
		parts = append(parts, errors.New("unrelated"))
	}
	outer := nestedFwdErr{inner: nestedFwdErr{inner: errors.Join(parts...)}}
	if !asHookIncomplete(outer) {
		t.Fatal("asHookIncomplete = false, want true for an exhausted nested same-type adapter")
	}
	if !asHookAmbiguous(outer) {
		t.Fatal("asHookAmbiguous = false, want true for an exhausted nested same-type adapter")
	}
}

// multiAsErr unwraps to several branches and also has an As hook that
// forwards to a saved stale refusal, hiding its other branches.
type multiAsErr struct {
	stale error
	parts []error
}

func (e *multiAsErr) Error() string      { return "multi" }
func (e *multiAsErr) Unwrap() []error    { return e.parts }
func (e *multiAsErr) As(target any) bool { return errors.As(e.stale, target) }

// backEdgeAs yields errors.Join(itself, own) through *error and declines
// every other target.
type backEdgeAs struct{ own error }

func (e *backEdgeAs) Error() string { return "back-edge" }
func (e *backEdgeAs) As(target any) bool {
	if p, ok := target.(*error); ok {
		*p = errors.Join(e, e.own)
		return true
	}
	return false
}

// Only plain single-Unwrap chains are attributable; a mixed As/multi-Unwrap
// error and an As-only adapter whose yield leads back to itself are
// incomplete attribution: the worker sends no automatic failJob, even with an
// empty trace and a stale refusal that the hook selects.
func TestIncompleteAttributionShapesSendNoFailJob(t *testing.T) {
	ownTimeout := func(url string) error {
		return &testSDKRequestError{err: context.DeadlineExceeded, method: http.MethodPost, url: url + "/v2/jobs/9/completion"}
	}
	stale := &jobCommandError{command: "completeJob", jobKey: "9", leaseToken: "A", err: errors.New("refused")}
	for _, tc := range []struct {
		name  string
		build func(url string) error
	}{
		{"mixed As and multi-Unwrap", func(u string) error {
			return &multiAsErr{stale: stale, parts: []error{stale, ownTimeout(u)}}
		}},
		{"As-only back-edge yield", func(u string) error { return &backEdgeAs{own: ownTimeout(u)} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var failures atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/failure") {
					failures.Add(1)
				}
				w.WriteHeader(http.StatusNoContent)
			}))
			t.Cleanup(srv.Close)
			c, _ := newAckClient(t, srv.URL)
			jc := c.resolveJobCommandRetry(nil)
			job := &Job{key: "9", retries: 3, leaseToken: "B"}
			herr := tc.build(srv.URL)
			vars, err := c.invokeHandler(context.Background(), func(context.Context, *Job) (map[string]any, error) {
				return nil, herr
			}, job, jc)
			c.restAck(context.Background(), job, vars, err, jc)
			if got := failures.Load(); got != 0 {
				t.Fatalf("failJob sent %d times, want 0", got)
			}
		})
	}
}

// An As hook counts as possibly hiding a command error only when the
// activation's trace holds a command that failed or whose outcome is unknown.
// With no command sent, a business-outcome adapter (BpmnError, JobFailure)
// still leads to throwError / failJob; after the handler's own command timed
// out, the worker sends no automatic command.
func TestAsHookAttributionFollowsTrace(t *testing.T) {
	adapters := []struct {
		name string
		wrap func(error) error
		path string
	}{
		{"asBpmnErr", func(error) error { return asBpmnErr{&BpmnError{Code: "E"}} }, "/error"},
		{"asFailErr", func(error) error { return asFailErr{&JobFailure{Cause: errors.New("f")}} }, "/failure"},
		{"mixed As hiding own timeout behind plain detail", func(own error) error {
			if own == nil {
				own = errors.New("plain")
			}
			return &multiAsErr{stale: own, parts: []error{errors.New("detail")}}
		}, "/failure"},
	}
	for _, a := range adapters {
		for _, mode := range []string{"none", "timeout", "400"} {
			sendCmd := mode != "none"
			name := a.name + "/no command sent"
			switch mode {
			case "timeout":
				name = a.name + "/own command timed out"
			case "400":
				name = a.name + "/own command rejected with 400"
			}
			t.Run(name, func(t *testing.T) {
				var acks atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if strings.HasSuffix(r.URL.Path, "/completion") && mode == "400" {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					if strings.HasSuffix(r.URL.Path, "/completion") {
						select { // outlast the handler's 50ms deadline
						case <-r.Context().Done():
						case <-time.After(500 * time.Millisecond):
						}
						return
					}
					if strings.HasSuffix(r.URL.Path, a.path) {
						acks.Add(1)
					}
					w.WriteHeader(http.StatusNoContent)
				}))
				t.Cleanup(srv.Close)
				c, _ := newAckClient(t, srv.URL)
				jc := c.resolveJobCommandRetry(nil)
				job := &Job{key: "9", retries: 3, leaseToken: "B"}
				vars, err := c.invokeHandler(context.Background(), func(ctx context.Context, _ *Job) (map[string]any, error) {
					var own error
					if sendCmd {
						cctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
						defer cancel()
						if own = c.CompleteJob(cctx, "9", camundaapi.JobCompletionRequest{}); own == nil {
							t.Fatal("completion did not fail")
						}
					}
					return nil, a.wrap(own)
				}, job, jc)
				c.restAck(context.Background(), job, vars, err, jc)
				want := int32(1)
				if mode == "timeout" {
					want = 0
				}
				if got := acks.Load(); got != want {
					t.Fatalf("%s sent %d times, want %d", a.path, got, want)
				}
			})
		}
	}
}
