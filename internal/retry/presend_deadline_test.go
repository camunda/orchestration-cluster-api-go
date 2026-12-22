package retry

import (
	"bufio"
	"context"
	"errors"
	"io"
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

// Once a connection is obtained (GotConn) the transport's writer runs
// concurrently with RoundTrip (HTTP/1 write loop, HTTP/2 stream writer) and
// may have sent the request before WroteHeaders fires, so the outcome must
// stay unknown.
func TestPreSendTracerDeadlineAfterGotConnBeforeHeadersIsUnknown(t *testing.T) {
	tr := &PreSendTracer{Base: rtFunc(func(r *http.Request) (*http.Response, error) {
		ct := httptrace.ContextClientTrace(r.Context())
		ct.GetConn("example.com:443")
		if ct.GotConn != nil {
			ct.GotConn(httptrace.GotConnInfo{Reused: true})
		}
		return nil, context.DeadlineExceeded
	})}
	req, _ := http.NewRequest(http.MethodPost, "https://example.com/", nil)
	_, err := tr.RoundTrip(req)
	if IsPreSendError(err) {
		t.Fatalf("err = %v marked pre-send after GotConn", err)
	}
	if got := Classify(Evidence{Err: err}); got != OutcomeUnknown {
		t.Fatalf("Classify = %v, want UNKNOWN", got)
	}
}

type closeTrackBody struct{ closed bool }

func (b *closeTrackBody) Read([]byte) (int, error) { return 0, io.EOF }
func (b *closeTrackBody) Close() error             { b.closed = true; return nil }

func TestPreSendTracerExpiredContextClosesBody(t *testing.T) {
	tr := &PreSendTracer{Base: rtFunc(func(*http.Request) (*http.Response, error) { return nil, errors.New("unreachable") })}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	body := &closeTrackBody{}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://example.com/", body)
	if _, err := tr.RoundTrip(req); err == nil {
		t.Fatal("want error")
	}
	if !body.closed {
		t.Fatal("request body not closed on expired-context return")
	}
}

type tlsTimeoutErr struct{}

func (tlsTimeoutErr) Error() string   { return "tls: handshake timeout" }
func (tlsTimeoutErr) Timeout() bool   { return true }
func (tlsTimeoutErr) Temporary() bool { return true }

func TestPreSendErrorPreservesTimeout(t *testing.T) {
	for _, inner := range []error{tlsTimeoutErr{}, context.DeadlineExceeded} {
		ue := &url.Error{Op: "Post", URL: "https://example.com/", Err: MarkPreSend(inner)}
		if !ue.Timeout() {
			t.Fatalf("url.Error.Timeout() = false for marked %v", inner)
		}
	}
	ue := &url.Error{Op: "Post", URL: "https://example.com/", Err: MarkPreSend(errors.New("x"))}
	if ue.Timeout() {
		t.Fatal("non-timeout reported as timeout")
	}
}

type idleCounter struct{ n int }

func (c *idleCounter) RoundTrip(*http.Request) (*http.Response, error) { return nil, errors.New("x") }
func (c *idleCounter) CloseIdleConnections()                           { c.n++ }

func TestPreSendTracerForwardsCloseIdleConnections(t *testing.T) {
	base := &idleCounter{}
	(&http.Client{Transport: &PreSendTracer{Base: base}}).CloseIdleConnections()
	if base.n != 1 {
		t.Fatalf("CloseIdleConnections forwarded %d times, want 1", base.n)
	}
	(&PreSendTracer{}).CloseIdleConnections() // default transport: must not panic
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
	defer func() { _ = ln.Close() }()
	release := make(chan struct{})
	defer close(release)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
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
