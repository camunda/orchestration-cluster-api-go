package camundaapi

import (
	"errors"
	"testing"
)

type foreignAttributed struct{ err error }

func (e foreignAttributed) Error() string { return e.err.Error() }
func (e foreignAttributed) Unwrap() error { return e.err }
func (e foreignAttributed) SDKRequest() (method, url string) {
	return "POST", "http://x/v2/jobs/2/completion"
}

// A joined post-send error carrying another request's attribution must still be
// attributed to this call's own probe.
func TestMarkUnsentAlwaysUsesOwnProbe(t *testing.T) {
	p := &sendProbe{sent: true, method: "POST", url: "http://x/v2/jobs/1/completion", leaseToken: "A", tokenKnown: true}
	err := markUnsent(p, errors.Join(errors.New("reset"), foreignAttributed{errors.New("saved B")}))
	var s *sdkRequestError
	if !errors.As(err, &s) {
		t.Fatalf("not wrapped: %T", err)
	}
	if s.url != p.url || s.leaseToken != "A" {
		t.Fatalf("attribution = %q %q, want own probe", s.url, s.leaseToken)
	}
}

func TestIsLeaseJobCommandPath(t *testing.T) {
	for p, want := range map[string]bool{
		"/v2/jobs/1/completion":                  true,
		"/v2/jobs/1/failure":                     true,
		"/v2/jobs/1/error/":                      true,
		"/jobs/proxy/v2/deployments":             false,
		"/jobs/proxy/v2/user-tasks/1/completion": false,
		"/v2/jobs/activation":                    false,
		"/v2/jobs//completion":                   false,
	} {
		if got := isLeaseJobCommandPath(p); got != want {
			t.Errorf("%q = %v, want %v", p, got, want)
		}
	}
}
