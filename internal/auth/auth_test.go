package auth

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func tokenServer(t *testing.T, counter *int32) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(counter, 1)
		if err := r.ParseForm(); err != nil {
			t.Errorf("parse form: %v", err)
		}
		if got := r.Form.Get("grant_type"); got != "client_credentials" {
			t.Errorf("grant_type = %q, want client_credentials", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"tok-%d","expires_in":3600}`, atomic.LoadInt32(counter))
	}))
}

func TestTokenSourceCachesInMemory(t *testing.T) {
	var calls int32
	srv := tokenServer(t, &calls)
	defer srv.Close()

	ts := NewTokenSource(OAuthConfig{TokenURL: srv.URL, ClientID: "id", ClientSecret: "sec"}, &settableClock{t: time.Unix(1_000_000, 0)})
	for i := 0; i < 3; i++ {
		tok, err := ts.Token(context.Background())
		if err != nil {
			t.Fatalf("Token: %v", err)
		}
		if tok != "tok-1" {
			t.Errorf("expected cached tok-1, got %q", tok)
		}
	}
	if calls != 1 {
		t.Errorf("expected a single token fetch, got %d", calls)
	}
}

func TestTokenSourceRefreshesAfterExpiry(t *testing.T) {
	var calls int32
	srv := tokenServer(t, &calls)
	defer srv.Close()

	current := time.Unix(1_000_000, 0)
	clk := &settableClock{t: current}
	ts := NewTokenSource(OAuthConfig{TokenURL: srv.URL, ClientID: "id", ClientSecret: "sec"}, clk)

	if _, err := ts.Token(context.Background()); err != nil {
		t.Fatalf("first Token: %v", err)
	}
	// Advance beyond the refresh window (3600s * 0.9 = 3240s).
	clk.set(current.Add(4000 * time.Second))
	tok, err := ts.Token(context.Background())
	if err != nil {
		t.Fatalf("second Token: %v", err)
	}
	if tok != "tok-2" {
		t.Errorf("expected refreshed tok-2, got %q", tok)
	}
	if calls != 2 {
		t.Errorf("expected 2 fetches across expiry, got %d", calls)
	}
}

func TestTokenSourceDiskCacheSharedAcrossInstances(t *testing.T) {
	var calls int32
	srv := tokenServer(t, &calls)
	defer srv.Close()
	dir := usableCacheDir(t)

	first := NewTokenSource(OAuthConfig{TokenURL: srv.URL, ClientID: "id", ClientSecret: "sec", CacheDir: dir}, &settableClock{t: time.Unix(1_000_000, 0)})
	if _, err := first.Token(context.Background()); err != nil {
		t.Fatalf("first instance Token: %v", err)
	}
	// A fresh instance (simulating a process restart) should reuse the disk token.
	second := NewTokenSource(OAuthConfig{TokenURL: srv.URL, ClientID: "id", ClientSecret: "sec", CacheDir: dir}, &settableClock{t: time.Unix(1_000_000, 0)})
	tok, err := second.Token(context.Background())
	if err != nil {
		t.Fatalf("second instance Token: %v", err)
	}
	if tok != "tok-1" {
		t.Errorf("expected disk-cached tok-1, got %q", tok)
	}
	if calls != 1 {
		t.Errorf("expected disk cache to avoid a second fetch, got %d fetches", calls)
	}
}

// captureRT records the request it saw and returns 200.
type captureRT struct{ last *http.Request }

func (c *captureRT) RoundTrip(r *http.Request) (*http.Response, error) {
	c.last = r
	return &http.Response{StatusCode: 200, Body: http.NoBody, Header: make(http.Header), Request: r}, nil
}

func TestTransportBasicAndNone(t *testing.T) {
	cap := &captureRT{}
	tr := &Transport{Base: cap, Strategy: Basic, BasicUsername: "u", BasicPassword: "p"}
	req, _ := http.NewRequest(http.MethodGet, "http://example/v2/topology", nil)
	if _, err := tr.RoundTrip(req); err != nil {
		t.Fatal(err)
	}
	if u, p, ok := cap.last.BasicAuth(); !ok || u != "u" || p != "p" {
		t.Errorf("expected basic auth u/p, got ok=%v u=%q p=%q", ok, u, p)
	}
	// The original request must not have been mutated.
	if req.Header.Get("Authorization") != "" {
		t.Error("original request was mutated with an Authorization header")
	}

	capNone := &captureRT{}
	trNone := &Transport{Base: capNone, Strategy: None}
	req2, _ := http.NewRequest(http.MethodGet, "http://example/v2/topology", nil)
	if _, err := trNone.RoundTrip(req2); err != nil {
		t.Fatal(err)
	}
	if capNone.last.Header.Get("Authorization") != "" {
		t.Error("None strategy should not set an Authorization header")
	}
}

func TestTransportOAuthBearer(t *testing.T) {
	var calls int32
	srv := tokenServer(t, &calls)
	defer srv.Close()
	ts := NewTokenSource(OAuthConfig{TokenURL: srv.URL, ClientID: "id", ClientSecret: "sec"}, &settableClock{t: time.Unix(1_000_000, 0)})

	cap := &captureRT{}
	tr := &Transport{Base: cap, Strategy: OAuth, TokenSource: ts}
	req, _ := http.NewRequest(http.MethodGet, "http://example/v2/topology", nil)
	if _, err := tr.RoundTrip(req); err != nil {
		t.Fatal(err)
	}
	if got := cap.last.Header.Get("Authorization"); got != "Bearer tok-1" {
		t.Errorf("expected bearer token header, got %q", got)
	}
}

// settableClock lets a test move token expiry forward without waiting.
type settableClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *settableClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *settableClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

func TestTransportStaticBearer(t *testing.T) {
	var got string
	tr := &Transport{Strategy: Bearer, BearerToken: "tok", Base: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		got = r.Header.Get("Authorization")
		return &http.Response{StatusCode: 200, Body: http.NoBody, Request: r}, nil
	})}
	req, _ := http.NewRequest(http.MethodGet, "http://example.invalid/", nil)
	if _, err := tr.RoundTrip(req); err != nil {
		t.Fatal(err)
	}
	if got != "Bearer tok" {
		t.Errorf("Authorization = %q", got)
	}
	if req.Header.Get("Authorization") != "" {
		t.Error("caller request mutated")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
