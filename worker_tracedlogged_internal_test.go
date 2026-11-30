package camunda

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/camunda/orchestration-cluster-api-go/v10/internal/retry"
)

// A handler returning the underlying error of a command a helper already
// logged must keep that logged state, so the failure is logged exactly once.
func TestMarkTracedJobCommandErrPreservesLogged(t *testing.T) {
	tr := &retry.CommandTrace{}
	ctx := retry.WithCommandTrace(context.Background(), tr)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://x/v2/jobs/7/completion", nil)
	base := rtFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 400, Body: http.NoBody, Request: r}, nil
	})
	tp := &retry.Transport{Base: base, Cfg: retry.Config{MaxAttempts: 1},
		NonIdempotent: func(*http.Request) bool { return true }}
	resp, err := tp.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	mapped := errors.New("api 400")
	retry.AttachResponseError(resp, mapped)
	tr.ClaimLog("7", mapped) // a helper logged it
	err = (&CamundaClient{}).markTracedJobCommandErr(mapped, &Job{key: "7"}, tr)
	var jce *jobCommandError
	if !errors.As(err, &jce) || !jce.logged {
		t.Fatalf("logged state lost: %#v", err)
	}
}

type rtFunc func(*http.Request) (*http.Response, error)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
