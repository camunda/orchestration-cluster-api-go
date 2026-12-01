package retry

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// A 307 whose body is cut short settles the hop's outcome as unknown only
// after the round trip returns (while http.Client drains it). The next hop of
// an unfenced failure must still see that evidence and not resend the command.
func TestTruncatedRedirectBodyBlocksUnfencedHop(t *testing.T) {
	var target atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/jobs/5/failure" {
			w.Header().Set("Location", "/moved")
			w.Header().Set("Content-Length", "100")
			w.WriteHeader(http.StatusTemporaryRedirect)
			_, _ = w.Write([]byte("short"))
			if hj, ok := w.(http.Hijacker); ok {
				c, _, _ := hj.Hijack()
				_ = c.Close()
			}
			return
		}
		target.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	trace := &CommandTrace{Scope: 12}
	res := &JobCommandResult{}
	ctx := WithJobCommandPolicy(WithCommandTrace(context.Background(), trace), JobCommandPolicy{Result: res})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v2/jobs/5/failure", strings.NewReader(`{}`))
	resp, err := redirectClient(12).Do(req)
	if err == nil {
		finish(resp)
	}
	if n := target.Load(); n != 0 {
		t.Fatalf("redirect target sent %d times after a truncated redirect, want 0", n)
	}
	if !errors.Is(err, ErrTerminalCommandRefused) {
		t.Fatalf("err %v, want a refusal", err)
	}
	if _, ok := trace.PossiblyApplied("5"); !ok {
		t.Fatal("trace lost the unknown outcome")
	}
}
