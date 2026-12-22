package retry

import (
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptrace"
	"sync"
)

// preSendError marks an error that is known to have happened before the
// request was written to the server (for example, an OAuth token fetch or a
// failed TLS handshake). IsPreSendError recognises it.
type preSendError struct{ err error }

func (e *preSendError) Error() string { return e.err.Error() }
func (e *preSendError) Unwrap() error { return e.err }
func (e *preSendError) PreSend() bool { return true }

// preSendMarker is implemented by errors (in this or other packages, e.g. the
// auth layer's token-fetch error) that know the request was never sent.
type preSendMarker interface{ PreSend() bool }

// MarkPreSend wraps err to record that the request was never sent. A nil err
// stays nil.
func MarkPreSend(err error) error {
	if err == nil {
		return nil
	}
	var p preSendMarker
	if errors.As(err, &p) && p.PreSend() {
		return err
	}
	return &preSendError{err: err}
}

// terminalPreSendError is a pre-send error that must not be retried (e.g. the
// transport pool rejected the call under its overflow policy).
type terminalPreSendError struct{ preSendError }

func (e *terminalPreSendError) Terminal() bool { return true }

// MarkTerminalPreSend wraps err as never sent and not retryable. A nil err
// stays nil.
func MarkTerminalPreSend(err error) error {
	if err == nil {
		return nil
	}
	return &terminalPreSendError{preSendError{err: err}}
}

// IsTerminalError reports whether err was marked as not retryable.
func IsTerminalError(err error) bool {
	var t interface{ Terminal() bool }
	return errors.As(err, &t) && t.Terminal()
}

// PreSendTracer is the innermost RoundTripper layer: it traces connection
// acquisition and the request write (httptrace GetConn/GotConn/WroteRequest)
// and, when the round trip fails before a connection was obtained and before
// the request was written (dial, TLS handshake or connection-pool wait,
// including a deadline that expires in that stage), marks the error as
// pre-send. A failure after that stage leaves the outcome unknown. It sits below the auth layer, so the token
// fetch's own connections are not traced.
type PreSendTracer struct {
	Base http.RoundTripper
}

func (t *PreSendTracer) base() http.RoundTripper {
	if t.Base != nil {
		return t.Base
	}
	return http.DefaultTransport
}

// RoundTrip implements http.RoundTripper.
func (t *PreSendTracer) RoundTrip(req *http.Request) (*http.Response, error) {
	var mu sync.Mutex
	var handshakeFailed, getConn, gotConn, wrote bool
	trace := &httptrace.ClientTrace{
		GetConn: func(string) {
			mu.Lock()
			getConn = true
			mu.Unlock()
		},
		WroteRequest: func(httptrace.WroteRequestInfo) {
			mu.Lock()
			wrote = true
			mu.Unlock()
		},
		TLSHandshakeDone: func(_ tls.ConnectionState, err error) {
			if err != nil {
				mu.Lock()
				handshakeFailed = true
				mu.Unlock()
			}
		},
		GotConn: func(httptrace.GotConnInfo) {
			mu.Lock()
			gotConn = true
			mu.Unlock()
		},
	}
	r := req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
	resp, err := t.base().RoundTrip(r)
	if err != nil {
		mu.Lock()
		// No connection was obtained (dial, TLS handshake or pool wait
		// failed or timed out) and nothing was written: the request never
		// left. GetConn proves the hooks are live, so a custom base
		// RoundTripper that does not trace is never mistaken for pre-send.
		preSend := !wrote && !gotConn && (getConn || handshakeFailed)
		mu.Unlock()
		if preSend {
			return nil, MarkPreSend(err)
		}
	}
	return resp, err
}
