package retry

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
)

// UnknownIsFinal holds across a redirect: when the 307's body is cut short the
// first hop's outcome is unknown, so no hop may resend the command, not even a
// completion or a fenced one, with or without the SDK retry layer.
func TestUnknownIsFinalRefusesHopAfterTruncatedRedirect(t *testing.T) {
	for _, cmd := range []struct{ kind, body string }{
		{"completion", `{}`},
		{"completion", `{"jobLeaseToken":"A"}`},
		{"failure", `{"jobLeaseToken":"A"}`},
		{"error", `{"jobLeaseToken":"A"}`},
	} {
		for name, client := range map[string]func(uint64) *http.Client{"sdk": redirectClient, "custom": customClient} {
			for _, traced := range []bool{true, false} {
				for _, final := range []bool{true, false} {
					scope := NewScope()
					var hits atomic.Int32
					path := "/v2/jobs/5/" + cmd.kind
					srv := truncatedRedirectServer(t, path, "/moved"+path, &hits)
					ctx := context.Background()
					policy := JobCommandPolicy{JobKey: "5", UnknownIsFinal: final}
					if traced {
						ctx = WithCommandTrace(ctx, &CommandTrace{Scope: scope})
						policy.Scope = scope
					}
					ctx = WithJobCommandPolicy(ctx, policy)
					req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+path, strings.NewReader(cmd.body))
					resp, err := client(scope).Do(req)
					if err == nil {
						finish(resp)
					}
					want := int32(1)
					if final {
						want = 0
					}
					if hits.Load() != want {
						t.Errorf("%s %s %s traced=%v final=%v: %d resends, want %d (err %v)", name, cmd.kind, cmd.body, traced, final, hits.Load(), want, err)
					}
					if final && (!errors.Is(err, ErrTerminalCommandRefused) || !RefusedAfterUnknown(err)) {
						t.Errorf("%s %s traced=%v: err = %v, want a refusal after an unknown outcome", name, cmd.kind, traced, err)
					}
				}
			}
		}
	}
}
