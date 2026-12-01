package retry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// SDK retry-backed client x {307, 308} x {completion, failure}: a redirect of
// a command whose body cannot be re-sent is recorded as an unknown outcome,
// even though the retry layer below first recorded the 3xx as a rejection.
func TestRedirectMatrixRetryBackedUnreplayable(t *testing.T) {
	for _, code := range []int{307, 308} {
		for _, kind := range []string{"completion", "failure"} {
			t.Run(fmt.Sprintf("%d/%s", code, kind), func(t *testing.T) {
				var hits atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/v2/jobs/5/"+kind {
						_, _ = io.Copy(io.Discard, r.Body)
						w.Header().Set("Location", "/moved/v2/jobs/5/"+kind)
						w.WriteHeader(code)
						return
					}
					hits.Add(1)
					w.WriteHeader(http.StatusNoContent)
				}))
				defer srv.Close()
				tr := &CommandTrace{Scope: 21}
				ctx := WithCommandTrace(context.Background(), tr)
				req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/"+kind, opaqueReader{strings.NewReader(`{}`)})
				resp, err := redirectClient(21).Do(req)
				if err == nil {
					finish(resp)
				}
				if !errors.Is(err, ErrUnreplayableRedirect) || hits.Load() != 0 {
					t.Fatalf("hits %d err %v, want ErrUnreplayableRedirect and nothing re-sent", hits.Load(), err)
				}
				if n := tr.Len(); n != 1 {
					t.Fatalf("recorded %d commands, want 1", n)
				}
				if _, ok := tr.PossiblyApplied("5"); !ok {
					t.Fatal("unreplayable redirect not recorded as an unknown outcome")
				}
				// A second terminal command on the activation is refused.
				req2, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/completion", strings.NewReader(`{}`))
				if resp2, err2 := redirectClient(21).Do(req2); !errors.Is(err2, ErrTerminalCommandRefused) {
					if err2 == nil {
						finish(resp2)
					}
					t.Fatalf("second command err %v, want refused", err2)
				}
			})
		}
	}
}

// WithHTTPClient (NoRetry): a hop sent after a truncated 307 (unknown
// outcome) that is answered 404, or 409 on a fenced command, is settled as
// the retry layer would settle it, traced (handler) or not (background).
func TestNoRetryHopAfterUnknownOutcomeSettles(t *testing.T) {
	cases := []struct {
		name   string
		kind   string
		body   string
		status int
	}{
		{"unfenced completion, 404", "completion", `{}`, http.StatusNotFound},
		{"fenced completion, 409", "completion", `{"jobLeaseToken":"A"}`, http.StatusConflict},
		{"fenced failure, 404", "failure", `{"jobLeaseToken":"A"}`, http.StatusNotFound},
		{"fenced failure, 409", "failure", `{"jobLeaseToken":"A"}`, http.StatusConflict},
	}
	for _, tc := range cases {
		for _, traced := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/traced=%v", tc.name, traced), func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/v2/jobs/5/"+tc.kind {
						_, _ = io.Copy(io.Discard, r.Body)
						w.Header().Set("Location", "/moved/v2/jobs/5/"+tc.kind)
						w.Header().Set("Content-Length", "100")
						w.WriteHeader(http.StatusTemporaryRedirect)
						_, _ = w.Write([]byte("short"))
						if hj, ok := w.(http.Hijacker); ok {
							c, _, _ := hj.Hijack()
							_ = c.Close()
						}
						return
					}
					_, _ = io.Copy(io.Discard, r.Body)
					w.WriteHeader(tc.status)
				}))
				defer srv.Close()
				ctx := context.Background()
				var tr *CommandTrace
				if traced {
					tr = &CommandTrace{Scope: 22}
					ctx = WithCommandTrace(ctx, tr)
				}
				req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/"+tc.kind, strings.NewReader(tc.body))
				resp, err := customClient(22).Do(req)
				if err != nil {
					t.Fatal(err)
				}
				finish(resp)
				if resp.StatusCode != http.StatusNoContent {
					t.Fatalf("status %d, want 204 (settled by %d)", resp.StatusCode, tc.status)
				}
				if traced {
					tr.mu.Lock()
					defer tr.mu.Unlock()
					var settled int
					for _, c := range tr.commands {
						settled = max(settled, c.Result.Settled)
					}
					if settled != tc.status {
						t.Fatalf("trace settled %d, want %d", settled, tc.status)
					}
				}
			})
		}
	}
}
