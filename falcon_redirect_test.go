package camunda

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestFalconAuthTransportDoesNotLeakOnCrossHostRedirect(t *testing.T) {
	var leaked string
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked = r.Header.Get("Authorization")
	}))
	defer other.Close()
	var gotOrigin string
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotOrigin = r.Header.Get("Authorization")
		http.Redirect(w, r, other.URL, http.StatusFound)
	}))
	defer origin.Close()
	tr := &falconAuthTransport{base: http.DefaultTransport, header: func(context.Context) (http.Header, error) {
		return http.Header{"Authorization": {"Bearer secret"}}, nil
	}}
	resp, err := (&http.Client{Transport: tr}).Get(origin.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if gotOrigin != "Bearer secret" {
		t.Fatalf("origin got %q", gotOrigin)
	}
	if leaked != "" {
		t.Fatalf("leaked %q", leaked)
	}
}
