package retry

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"testing"
	"time"
)

// hangListener accepts connections and never answers, closing them at cleanup.
func hangListener(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		var conns []net.Conn
		defer func() {
			for _, c := range conns {
				_ = c.Close()
			}
		}()
		for {
			c, err := ln.Accept()
			if err != nil {
				<-done
				return
			}
			conns = append(conns, c)
		}
	}()
	t.Cleanup(func() { _ = ln.Close(); close(done) })
	return ln
}

func TestPreSendTracerExpiredContextBeforeAttempt(t *testing.T) {
	called := false
	tr := &PreSendTracer{Base: rtFunc(func(*http.Request) (*http.Response, error) {
		called = true
		return nil, errors.New("unreachable")
	})}
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://example.com/v2/jobs/1/completion", nil)
	_, err := tr.RoundTrip(req)
	if called {
		t.Fatal("base called with an expired context")
	}
	if !IsPreSendError(err) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want pre-send DeadlineExceeded", err)
	}
	if got := Classify(Evidence{Err: err}); got != OutcomeNotApplied {
		t.Fatalf("Classify = %v, want NOT_APPLIED", got)
	}
}

// An HTTP/2 stream wait: the connection is obtained (GotConn) but the
// deadline fires before any header is written.
func TestPreSendTracerDeadlineAfterGotConnBeforeHeaders(t *testing.T) {
	tr := &PreSendTracer{Base: rtFunc(func(r *http.Request) (*http.Response, error) {
		ct := httptrace.ContextClientTrace(r.Context())
		ct.GetConn("example.com:443")
		if ct.GotConn != nil {
			ct.GotConn(httptrace.GotConnInfo{Reused: true})
		}
		return nil, context.DeadlineExceeded
	})}
	req, _ := http.NewRequest(http.MethodPost, "https://example.com/", nil)
	if _, err := tr.RoundTrip(req); !IsPreSendError(err) {
		t.Fatalf("err = %v, want pre-send", err)
	}
}

func TestPreSendTracerDeadlineAfterHeadersIsUnknown(t *testing.T) {
	tr := &PreSendTracer{Base: rtFunc(func(r *http.Request) (*http.Response, error) {
		ct := httptrace.ContextClientTrace(r.Context())
		ct.GetConn("example.com:443")
		if ct.GotConn != nil {
			ct.GotConn(httptrace.GotConnInfo{})
		}
		ct.WroteHeaders()
		return nil, context.DeadlineExceeded
	})}
	req, _ := http.NewRequest(http.MethodPost, "https://example.com/", nil)
	_, err := tr.RoundTrip(req)
	if IsPreSendError(err) {
		t.Fatalf("err = %v marked pre-send after headers were written", err)
	}
	if got := Classify(Evidence{Err: err}); got != OutcomeUnknown {
		t.Fatalf("Classify = %v, want UNKNOWN", got)
	}
}

func TestPreSendTracerDeadlineDuringProxyConnect(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	release := make(chan struct{})
	defer close(release)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		_, _ = http.ReadRequest(bufio.NewReader(c)) // the CONNECT; never answered
		<-release
	}()
	proxy, _ := url.Parse("http://" + ln.Addr().String())
	tr := &PreSendTracer{Base: &http.Transport{Proxy: http.ProxyURL(proxy)}}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://example.com/v2/jobs/1/completion", nil)
	_, err = tr.RoundTrip(req)
	if err == nil || !IsPreSendError(err) {
		t.Fatalf("err = %v, want pre-send", err)
	}
}

func TestPreSendTracerUserTLSHandshakeTimeout(t *testing.T) {
	ln := hangListener(t)
	tr := &PreSendTracer{Base: &http.Transport{TLSHandshakeTimeout: 50 * time.Millisecond}}
	req, _ := http.NewRequest(http.MethodPost, "https://"+ln.Addr().String()+"/", nil)
	_, err := tr.RoundTrip(req)
	if err == nil || !IsPreSendError(err) {
		t.Fatalf("err = %v, want pre-send", err)
	}
}
