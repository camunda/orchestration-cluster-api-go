package retry

import (
	"context"
	"errors"
	"net/http"
	"testing"
)

// A custom transport may return a response without Request; the trace must
// still let AttachResponseError match the mapped error to the command.
func TestTraceJobCommandSetsMissingResponseRequest(t *testing.T) {
	tr := &CommandTrace{}
	req, _ := http.NewRequestWithContext(WithCommandTrace(context.Background(), tr),
		http.MethodPost, "http://x/v2/jobs/123/completion", nil)
	resp := &http.Response{StatusCode: 400}
	traceJobCommand(req, &JobCommandResult{Attempts: 1}, resp, nil)
	if resp.Request != req {
		t.Fatal("response request not set")
	}
	mapped := errors.New("api 400")
	AttachResponseError(resp, mapped)
	if _, ok := tr.FailedWith("123", mapped); !ok {
		t.Fatal("mapped error not associated with traced command")
	}
}
