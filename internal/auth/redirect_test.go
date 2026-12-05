package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestTransportDoesNotLeakCredentialsOnCrossHostRedirect(t *testing.T) {
	for _, tc := range []struct {
		name string
		tr   *Transport
	}{
		{"bearer", &Transport{Strategy: Bearer, BearerToken: "secret"}},
		{"basic", &Transport{Strategy: Basic, BasicUsername: "u", BasicPassword: "p"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var leaked string
			other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				leaked = r.Header.Get("Authorization")
			}))
			defer other.Close()
			var gotOrigin string
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotOrigin = r.Header.Get("Authorization")
				http.Redirect(w, r, other.URL+"/x", http.StatusFound)
			}))
			defer origin.Close()
			c := &http.Client{Transport: tc.tr}
			resp, err := c.Get(origin.URL)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if gotOrigin == "" {
				t.Fatal("origin did not receive credentials")
			}
			if leaked != "" {
				t.Fatalf("credentials leaked to redirect target: %q", leaked)
			}
		})
	}
}

func TestTransportKeepsCredentialsOnSameHostRedirect(t *testing.T) {
	var got string
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			http.Redirect(w, r, "/next", http.StatusFound)
			return
		}
		got = r.Header.Get("Authorization")
	}))
	defer srv.Close()
	resp, err := (&http.Client{Transport: &Transport{Strategy: Bearer, BearerToken: "secret"}}).Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if got != "Bearer secret" {
		t.Fatalf("got %q", got)
	}
}
