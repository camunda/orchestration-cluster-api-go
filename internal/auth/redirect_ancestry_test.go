package auth

import (
	"net/http"
	"net/url"
	"testing"
)

// A custom RoundTripper may hand back redirect responses without
// Response.Request. Credential injection must fail closed then, because the
// origin of the chain cannot be established.
func TestSameOriginAsInitialFailsClosedOnIncompleteAncestry(t *testing.T) {
	mk := func(raw string) *http.Request {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		return &http.Request{URL: u}
	}
	initial := mk("https://api.example.com/v2/x")
	if !SameOriginAsInitial(initial) {
		t.Fatal("initial request must be same-origin")
	}

	// Redirect whose Response carries no Request.
	orphan := mk("https://evil.example.net/x")
	orphan.Response = &http.Response{}
	if SameOriginAsInitial(orphan) {
		t.Error("redirect with missing Response.Request must fail closed")
	}

	// Broken link deeper in the chain.
	mid := mk("https://api.example.com/v2/y")
	mid.Response = &http.Response{}
	deep := mk("https://api.example.com/v2/z")
	deep.Response = &http.Response{Request: mid}
	if SameOriginAsInitial(deep) {
		t.Error("incomplete ancestry deeper in the chain must fail closed")
	}

	// Redirect target with no URL.
	noURL := &http.Request{Response: &http.Response{Request: initial}}
	if SameOriginAsInitial(noURL) {
		t.Error("redirect without a URL must fail closed")
	}

	// Complete same-origin chain still passes.
	ok := mk("https://api.example.com/v2/other")
	ok.Response = &http.Response{Request: initial}
	if !SameOriginAsInitial(ok) {
		t.Error("complete same-origin chain must pass")
	}
}
