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

	camundaapi "github.com/camunda/orchestration-cluster-api-go/v11/client"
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
	}{
		{"join", func(s, v error) error { return errors.Join(s, v) }},
		{"join saved first", func(s, v error) error { return errors.Join(v, s) }},
		{"wrapped join", func(s, v error) error { return fmt.Errorf("h: %w", errors.Join(s, v)) }},
		{"adapted saved", func(s, v error) error { return errors.Join(s, asOnlyNoIs{v}) }},
		{"saved alone", func(_, v error) error { return v }},
		{"adapter around join", func(s, v error) error { return asOnlyNoIs{errors.Join(s, v)} }},
		{"adapter around join saved first", func(s, v error) error { return asOnlyErr{errors.Join(v, s)} }},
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
			if got := failures.Load() - before; got != 1 {
				t.Fatalf("failJob sent %d times for lease B, want 1 (handler error: %v)", got, err)
			}
		})
	}
}
