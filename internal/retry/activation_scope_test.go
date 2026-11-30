package retry

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestLeaseTokenOfReadsOversizedBody(t *testing.T) {
	body := `{"variables":{"x":"` + strings.Repeat("a", maxBodySniff+1) + `"},"jobLeaseToken":"tok"}`
	req, _ := http.NewRequest(http.MethodPost, "http://h/v2/jobs/1/completion", bytes.NewBufferString(body))
	req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(body)), nil }
	if got := leaseTokenOf(req); got != "tok" {
		t.Fatalf("leaseTokenOf = %q, want tok", got)
	}
}

func TestRedirectOfJobCommand(t *testing.T) {
	isCmd := func(r *http.Request) bool { return strings.HasSuffix(r.URL.Path, "/failure") }
	orig, _ := http.NewRequest(http.MethodPost, "http://h/v2/jobs/1/failure", nil)
	hop, _ := http.NewRequest(http.MethodGet, "http://h/elsewhere", nil)
	hop.Response = &http.Response{StatusCode: 307, Request: orig}
	if !redirectOfJobCommand(hop, isCmd) {
		t.Fatal("redirect hop of a job command not recognised")
	}
	plain, _ := http.NewRequest(http.MethodGet, "http://h/elsewhere", nil)
	if redirectOfJobCommand(plain, isCmd) {
		t.Fatal("plain request treated as a job-command hop")
	}
}

func TestFailedWithActivationIgnoresOtherToken(t *testing.T) {
	e := errors.New("boom")
	tr := &CommandTrace{commands: []TracedCommand{{JobKey: "1", token: "B", Failed: true, err: e}}}
	if _, ok := tr.FailedWithActivation("1", "A", e); ok {
		t.Fatal("another activation's error matched")
	}
	if _, ok := tr.FailedWithActivation("1", "B", e); !ok {
		t.Fatal("own activation's error not matched")
	}
}
