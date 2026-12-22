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

// PreSendTracer is the innermost RoundTripper layer: it traces connection
// acquisition and the request write (httptrace GetConn/GotConn/WroteRequest)
// and, when the round trip fails before any request header was written (dial,
// proxy CONNECT, TLS handshake, connection-pool wait or HTTP/2 stream-slot
// wait, including a deadline that expires in that stage, or a context already
// done before the attempt), marks the error as pre-send. A failure after the
// headers were written leaves the outcome unknown. It sits below the auth layer, so the token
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
	if err := req.Context().Err(); err != nil {
		// The deadline already expired (or the call was cancelled) before
		// this attempt started: nothing is sent.
		return nil, MarkPreSend(err)
	}
	var mu sync.Mutex
	var handshakeFailed, getConn, wroteHeaders, wrote bool
	trace := &httptrace.ClientTrace{
		GetConn: func(string) {
			mu.Lock()
			getConn = true
			mu.Unlock()
		},
		WroteHeaders: func() {
			mu.Lock()
			wroteHeaders = true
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
	}
	r := req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
	resp, err := t.base().RoundTrip(r)
	if err != nil {
		mu.Lock()
		// Not even the request headers were written: the failure (or
		// deadline) hit while dialing, in a proxy CONNECT, in the TLS
		// handshake, waiting for a pooled connection, or waiting for an
		// HTTP/2 stream slot on an obtained connection. The request never
		// left. GetConn proves the hooks are live, so a custom base
		// RoundTripper that does not trace is never mistaken for pre-send.
		preSend := !wroteHeaders && !wrote && (getConn || handshakeFailed)
		mu.Unlock()
		if preSend {
			return nil, MarkPreSend(err)
		}
	}
	return resp, err
}
