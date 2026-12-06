package retry

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/url"
	"testing"
)

type identityErrRT struct{ err error }

func (e identityErrRT) RoundTrip(*http.Request) (*http.Response, error) { return nil, e.err }

func TestIdentityTransportTagsJobCommandTransportErrorsWithLeaseToken(t *testing.T) {
	base := errors.New("reset")
	rt := &IdentityTransport{Base: identityErrRT{base}}
	for _, tc := range []struct {
		name, method, path, body, token string
		tagged                          bool
	}{
		{"leased command", http.MethodPost, "/v2/jobs/9/completion", `{"jobLeaseToken":"tok"}`, "tok", true},
		{"unleased command", http.MethodPost, "/v2/jobs/9/failure", `{"retries":1}`, "", true},
		{"other path", http.MethodPost, "/v2/process-instances", `{}`, "", false},
		{"GET", http.MethodGet, "/v2/jobs/9/completion", "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest(tc.method, "http://h"+tc.path, bytes.NewBufferString(tc.body))
			_, err := rt.RoundTrip(req)
			if !errors.Is(err, base) {
				t.Fatalf("err = %v, want wrapping base", err)
			}
			var ide *RequestIdentityError
			if got := errors.As(err, &ide); got != tc.tagged {
				t.Fatalf("tagged = %v, want %v", got, tc.tagged)
			}
			if tc.tagged && ide.LeaseToken != tc.token {
				t.Fatalf("token = %q, want %q", ide.LeaseToken, tc.token)
			}
		})
	}
}

// *url.Error inspects only its immediate cause for Timeout/Temporary, so the
// identity wrapper must forward both classifications.
func TestRequestIdentityErrorPreservesTimeoutClassification(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		timeout bool
	}{
		{"deadline", context.DeadlineExceeded, true},
		{"net timeout", timeoutErr{}, true},
		{"plain", errors.New("reset"), false},
	} {
		ue := &url.Error{Op: "Post", URL: "http://x/v2/jobs/1/completion", Err: &RequestIdentityError{LeaseToken: "t", Err: tc.err}}
		if ue.Timeout() != tc.timeout {
			t.Errorf("%s: Timeout() = %v, want %v", tc.name, ue.Timeout(), tc.timeout)
		}
		if ue.Temporary() != tc.timeout {
			t.Errorf("%s: Temporary() = %v, want %v", tc.name, ue.Temporary(), tc.timeout)
		}
	}
}

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }
