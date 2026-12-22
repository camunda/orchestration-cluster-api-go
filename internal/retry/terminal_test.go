package retry

import (
	"errors"
	"net/http"
	"testing"
)

var errPoolFull = errors.New("transport pool full")

// A terminal pre-send rejection (e.g. the transport pool's overflow policy)
// is never retried, by the ordinary loop or the job-command loop, and keeps
// its never-sent classification.
func TestTerminalPreSendNotRetried(t *testing.T) {
	for name, mk := range map[string]func(http.RoundTripper) http.RoundTripper{
		"ordinary":    func(b http.RoundTripper) http.RoundTripper { return newTransport(b) },
		"job-command": func(b http.RoundTripper) http.RoundTripper { return strictTransport(b) },
	} {
		t.Run(name, func(t *testing.T) {
			rt := &errSeqRT{errs: []error{MarkTerminalPreSend(errPoolFull)}}
			r := req(t)
			if name == "job-command" {
				r = jobCommandReq(t, "http://example")
			}
			_, err := mk(rt).RoundTrip(r)
			if !errors.Is(err, errPoolFull) || !IsPreSendError(err) || !IsTerminalError(err) {
				t.Fatalf("err = %v, want the terminal pre-send rejection", err)
			}
			if n := rt.calls.Load(); n != 1 {
				t.Fatalf("attempts = %d, want 1", n)
			}
		})
	}
}
