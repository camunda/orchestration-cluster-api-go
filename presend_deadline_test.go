package camunda

import (
	"context"
	"errors"
	"net"
	"net/http"
	"testing"
	"time"
)

// A TLS handshake timeout from a user-supplied http.Client never sent the
// request, so it is not reported as an unknown outcome
// (camunda/orchestration-cluster-api-go#395).
func TestUserClientTLSHandshakeTimeoutIsNotUnknown(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME", "")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer func() { _ = c.Close() }()
		}
	}()
	hc := &http.Client{Transport: &http.Transport{TLSHandshakeTimeout: 50 * time.Millisecond}}
	c := newCreateClient(t, "https://"+ln.Addr().String(), WithHTTPClient(hc))
	err = create(context.Background(), c)
	if err == nil {
		t.Fatal("want an error")
	}
	var ou *OutcomeUnknownError
	if errors.As(err, &ou) {
		t.Fatalf("err = %v, want not-sent, not *OutcomeUnknownError", err)
	}
}

func TestExpiredDeadlineBeforeFirstAttemptIsNotUnknown(t *testing.T) {
	t.Setenv("CAMUNDA_SDK_RETRY_UNKNOWN_OUTCOME", "")
	srv, n := createServer(t, 200)
	for name, opts := range map[string][]Option{
		"sdk chain":   nil,
		"user client": {WithHTTPClient(&http.Client{})},
	} {
		c := newCreateClient(t, srv.URL, opts...)
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		err := create(ctx, c)
		cancel()
		var ou *OutcomeUnknownError
		if err == nil || errors.As(err, &ou) {
			t.Errorf("%s: err = %v, want not-sent, not *OutcomeUnknownError", name, err)
		}
	}
	if got := n.Load(); got != 0 {
		t.Errorf("%d requests reached the server, want 0", got)
	}
}
