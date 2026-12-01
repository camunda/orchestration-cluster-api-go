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

// opaqueReader hides its type from http.NewRequest, so the request has a
// body but no GetBody: a 307/308 cannot replay it.
type opaqueReader struct{ io.Reader }

// WithHTTPClient x NoRetry x {301, 302, 307, 308} x {body, bodyless}: a hop
// keeps the command's identity, a cross-job hop is refused, a 307/308 that
// cannot replay its body is an unknown outcome, and the command is settled
// exactly once.
func TestRedirectMatrixCustomClientNoRetry(t *testing.T) {
	for _, code := range []int{301, 302, 307, 308} {
		for _, bodyless := range []bool{false, true} {
			for _, crossJob := range []bool{false, true} {
				name := fmt.Sprintf("%d/bodyless=%v/crossJob=%v", code, bodyless, crossJob)
				t.Run(name, func(t *testing.T) {
					var hits atomic.Int32
					target := "/moved/v2/jobs/5/completion"
					if crossJob {
						target = "/moved/v2/jobs/6/completion"
					}
					srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.URL.Path == "/v2/jobs/5/completion" {
							_, _ = io.Copy(io.Discard, r.Body)
							w.Header().Set("Location", target)
							w.WriteHeader(code)
							return
						}
						hits.Add(1)
						w.WriteHeader(http.StatusNoContent)
					}))
					defer srv.Close()
					scope := NewScope()
					tr := &CommandTrace{Scope: scope}
					ctx := WithCommandTrace(context.Background(), tr)
					var body io.Reader = strings.NewReader(`{}`)
					if bodyless {
						body = opaqueReader{strings.NewReader(`{}`)}
					}
					req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/completion", body)
					resp, err := customClient(scope).Do(req)
					if err == nil {
						finish(resp)
					}
					if n := tr.Len(); n != 1 {
						t.Fatalf("recorded %d commands, want exactly 1", n)
					}
					switch {
					case crossJob && !(bodyless && code >= 307):
						if hits.Load() != 0 || !errors.Is(err, ErrTerminalCommandRefused) {
							t.Fatalf("hits %d err %v, want refused", hits.Load(), err)
						}
					case bodyless && code >= 307:
						if hits.Load() != 0 {
							t.Fatalf("bodyless %d re-sent without its body", code)
						}
						if !errors.Is(err, ErrUnreplayableRedirect) {
							t.Fatalf("err %v, want ErrUnreplayableRedirect", err)
						}
						if _, ok := tr.PossiblyApplied("5"); !ok {
							t.Fatalf("unreplayable %d not an unknown outcome (err %v)", code, err)
						}
					default:
						if err != nil || hits.Load() != 1 {
							t.Fatalf("hits %d err %v, want followed once", hits.Load(), err)
						}
						if _, ok := tr.PossiblyApplied("5"); !ok {
							t.Fatal("followed command not recorded under job 5")
						}
					}
				})
			}
		}
	}
}
