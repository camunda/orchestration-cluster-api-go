package retry

import (
	"context"
	"net/http"
	"strings"
	"testing"
)

type rtFunc func(*http.Request) (*http.Response, error)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// A RoundTripper that omits Response.Request must not break the trace's
// association between the response and the command.
func TestTraceRestoresMissingResponseRequest(t *testing.T) {
	tr := &Transport{Base: rtFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusBadRequest, Body: http.NoBody, Header: http.Header{}}, nil
	}), Cfg: Config{MaxAttempts: 1}, NonIdempotent: func(*http.Request) bool { return true }}
	trace := &CommandTrace{}
	ctx := WithCommandTrace(context.Background(), trace)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://x/v2/jobs/5/completion", strings.NewReader(`{}`))
	resp, err := tr.jobCommandRoundTrip(req, 1)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if resp.Request != req {
		t.Fatal("Response.Request not restored")
	}
}
