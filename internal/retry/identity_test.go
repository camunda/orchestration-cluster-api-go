package retry

import (
	"bytes"
	"errors"
	"net/http"
	"testing"
)

type errRT struct{ err error }

func (e errRT) RoundTrip(*http.Request) (*http.Response, error) { return nil, e.err }

func TestIdentityTransportTagsJobCommandTransportErrorsWithLeaseToken(t *testing.T) {
	base := errors.New("reset")
	rt := &IdentityTransport{Base: errRT{base}}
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
