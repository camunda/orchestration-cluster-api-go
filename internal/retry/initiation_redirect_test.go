package retry

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

// redirectedInitiation sends an initiating POST that is answered code, then
// first (0 is a transport error) once on the hop, then 200. It returns the
// methods sent and the final status.
func redirectedInitiation(t *testing.T, code, first int) (methods []string, status int) {
	t.Helper()
	tr := &Transport{
		Base: rtFunc(func(r *http.Request) (*http.Response, error) {
			methods = append(methods, r.Method)
			if r.Body != nil {
				_ = r.Body.Close()
			}
			resp := &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Header: http.Header{}, Request: r}
			switch len(methods) {
			case 1:
				resp.StatusCode = code
				resp.Header.Set("Location", "/elsewhere")
			case 2:
				if first == 0 {
					return nil, errors.New("connection reset by peer")
				}
				resp.StatusCode = first
			}
			return resp, nil
		}),
		Cfg:        Config{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
		Clock:      instantClock{},
		Random:     fixedRandom(0.5),
		Initiating: func(r *http.Request) bool { return strings.HasSuffix(r.URL.Path, "/publication") },
	}
	resp, err := (&http.Client{Transport: tr}).Post("http://x/v2/messages/publication", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("sent %v: %v", methods, err)
	}
	finish(resp)
	return methods, resp.StatusCode
}

// A redirect that turns the initiating POST into a GET reads, so the GET is
// retried like any other read. The POST is never sent again.
func TestRedirectedInitiationRetriesTheRead(t *testing.T) {
	for _, code := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther} {
		for _, first := range []int{0, 429, 502, 503, 504} {
			t.Run(fmt.Sprintf("%d then %d", code, first), func(t *testing.T) {
				methods, status := redirectedInitiation(t, code, first)
				if want := []string{"POST", "GET", "GET"}; !slices.Equal(methods, want) || status != http.StatusOK {
					t.Fatalf("sent %v, final status %d; want %v and 200", methods, status, want)
				}
			})
		}
	}
}

// A 307 hop is still the initiating POST: a 502 leaves its outcome unknown, so
// it is not resent without the opt-in.
func TestRedirectedInitiationSendsAPostHopOnce(t *testing.T) {
	methods, status := redirectedInitiation(t, http.StatusTemporaryRedirect, http.StatusBadGateway)
	if want := []string{"POST", "POST"}; !slices.Equal(methods, want) || status != http.StatusBadGateway {
		t.Fatalf("sent %v, final status %d; want %v and 502", methods, status, want)
	}
}
