package retry

import (
	"context"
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

// Timeout forwards the wrapped error's timeout classification: *url.Error
// inspects only its immediate cause, so the marker must not hide it.
func (e *preSendError) Timeout() bool {
	if t, ok := e.err.(interface{ Timeout() bool }); ok {
		return t.Timeout()
	}
	return errors.Is(e.err, context.DeadlineExceeded)
}

// Temporary forwards the wrapped error's temporary classification.
func (e *preSendError) Temporary() bool {
	if t, ok := e.err.(interface{ Temporary() bool }); ok {
		return t.Temporary()
	}
	return e.Timeout()
}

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

// poolRejectedError is a terminal pre-send error from the transport pool's
// local rejection (contract Pool_Acquire answered Rejected). The default retry
// rule treats it as final; the job-command loop applies
// contract.PoolRejectionStep to it instead.
type poolRejectedError struct{ terminalPreSendError }

func (e *poolRejectedError) PoolRejected() bool { return true }

// MarkPoolRejected wraps err as never sent, terminal, and rejected locally by
// the transport pool. A nil err stays nil.
func MarkPoolRejected(err error) error {
	if err == nil {
		return nil
	}
	return &poolRejectedError{terminalPreSendError{preSendError{err: err}}}
}

// IsPoolRejected reports whether err is a local transport-pool rejection
// (see MarkPoolRejected): the request was never sent.
func IsPoolRejected(err error) bool {
	var p interface{ PoolRejected() bool }
	return errors.As(err, &p) && p.PoolRejected()
}

// IsTerminalError reports whether err was marked as not retryable.
func IsTerminalError(err error) bool {
	var t interface{ Terminal() bool }
	return errors.As(err, &t) && t.Terminal()
}

// PreSendTracer is the innermost RoundTripper layer: it traces connection
// acquisition and the request write (httptrace GetConn/GotConn/WroteRequest)
// and, when the round trip fails before any request header was written (dial,
// proxy CONNECT, TLS handshake, connection-pool wait or HTTP/2 stream-slot
// wait (before a connection is obtained), including a deadline that expires in that stage, or a context already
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

// setNotSent records on the call's send probe, if the generated client put one
// on the request's context, whether this attempt was provably not sent. The
// probe outlives the returned error, which http.Client drops when its own
// Timeout expires. The key is the generated client's sendProbeKey, an unnamed
// type (see scripts/hooks/hook_12_mark_presend_errors.py).
//
// The proof is about this attempt only. It never covers a call whose earlier
// attempt has an unknown outcome or whose earlier redirect hop was answered.
func setNotSent(req *http.Request, notSent bool) {
	p, ok := req.Context().Value(struct{ SDKSendProbe struct{} }{}).(interface{ SDKSetNotSent(bool) })
	if ok {
		p.SDKSetNotSent(notSent && req.Response == nil && !UnknownOutcomeRecorded(req.Context()))
	}
}

// IsNotSentError reports whether err proves that its request was not sent:
// it is a pre-send error, or the transport recorded the proof on the call's
// send probe before http.Client replaced the error.
func IsNotSentError(err error) bool {
	var e interface{ SDKRequestNotSent() bool }
	return IsPreSendError(err) || errors.As(err, &e) && e.SDKRequestNotSent()
}

// RoundTrip implements http.RoundTripper.
func (t *PreSendTracer) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		// The deadline already expired (or the call was cancelled) before
		// this attempt started: nothing is sent.
		if req.Body != nil {
			_ = req.Body.Close() // RoundTripper must close the body even on error
		}
		setNotSent(req, true)
		return nil, MarkPreSend(err)
	}
	setNotSent(req, false)
	var mu sync.Mutex
	var handshakeFailed, getConn, gotConn, wroteHeaders, wrote bool
	trace := &httptrace.ClientTrace{
		GetConn: func(string) {
			mu.Lock()
			getConn = true
			mu.Unlock()
		},
		GotConn: func(httptrace.GotConnInfo) {
			mu.Lock()
			gotConn = true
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
		// No connection was obtained: the failure (or deadline) hit while
		// dialing, in a proxy CONNECT, in the TLS handshake or waiting for a
		// pooled connection, so the request never left. Once GotConn fired
		// the outcome stays unknown: the HTTP/1 write loop and the HTTP/2
		// stream writer run concurrently with RoundTrip and can return on
		// cancellation before WroteHeaders/WroteRequest fire, while the
		// server already received the request. GetConn proves the hooks are
		// live, so a custom base RoundTripper that does not trace is never
		// mistaken for pre-send.
		preSend := !wroteHeaders && !wrote && !gotConn && (getConn || handshakeFailed)
		mu.Unlock()
		setNotSent(req, preSend)
		if preSend {
			return nil, MarkPreSend(err)
		}
	}
	return resp, err
}

// CloseIdleConnections forwards to the base transport so the http.Client
// close chain reaches the supplied (or default) transport.
func (t *PreSendTracer) CloseIdleConnections() {
	if c, ok := t.base().(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}
