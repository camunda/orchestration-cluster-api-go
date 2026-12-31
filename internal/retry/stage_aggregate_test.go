package retry

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

// errSeqRT returns errs[i] on call i.
type errSeqRT struct {
	calls atomic.Int32
	errs  []error
}

func (s *errSeqRT) RoundTrip(*http.Request) (*http.Response, error) {
	n := int(s.calls.Add(1)) - 1
	if n >= len(s.errs) {
		n = len(s.errs) - 1
	}
	return nil, s.errs[n]
}

var errDial = errors.New("dial tcp: connection refused")

func guardedCreate(t *testing.T, ctx context.Context, base http.RoundTripper, max int) (error, bool) {
	t.Helper()
	tr := newTransport(base)
	tr.Cfg.MaxAttempts = max
	tr.RetryUnknownOutcome = true
	tr.Initiating = func(*http.Request) bool { return true }
	ctx, rec := WithUnknownOutcomeRecorder(ctx)
	r, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://example/v2/process-instances", nil)
	_, err := tr.RoundTrip(r)
	return err, rec.Load()
}

// Attempt 1 times out after send, attempt 2 fails to dial: the earlier
// attempt may have reached the server, so the outcome stays unknown.
func TestUnknownThenPreSendStaysUnknown(t *testing.T) {
	rt := &errSeqRT{errs: []error{context.DeadlineExceeded, MarkPreSend(errDial)}}
	err, unknown := guardedCreate(t, context.Background(), rt, 2)
	if !errors.Is(err, errDial) || IsPreSendError(err) || !IsUnknownOutcomeError(err) || !unknown {
		t.Errorf("err = %v unknown = %v, want the last error marked unknown", err, unknown)
	}
}

// Every attempt failed before send: a definite not-sent error.
func TestAllPreSendNotUnknown(t *testing.T) {
	rt := &errSeqRT{errs: []error{MarkPreSend(errDial)}}
	err, unknown := guardedCreate(t, context.Background(), rt, 3)
	if !IsPreSendError(err) || unknown {
		t.Errorf("err = %v unknown = %v, want pre-send, not unknown", err, unknown)
	}
}

type ctxClock struct{}

func (ctxClock) Sleep(ctx context.Context, _ time.Duration) error {
	<-ctx.Done()
	return ctx.Err()
}

// The deadline expires in the backoff after a pre-send failure: nothing was
// ever sent, so the error is pre-send.
func TestDeadlineInBackoffIsPreSend(t *testing.T) {
	rt := &errSeqRT{errs: []error{MarkPreSend(errDial)}}
	tr := newTransport(rt)
	tr.Clock = ctxClock{}
	tr.Initiating = func(*http.Request) bool { return true }
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	ctx, rec := WithUnknownOutcomeRecorder(ctx)
	r, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://example/v2/process-instances", nil)
	_, err := tr.RoundTrip(r)
	if !IsPreSendError(err) || !errors.Is(err, context.DeadlineExceeded) || rec.Load() {
		t.Errorf("err = %v unknown = %v, want pre-send deadline", err, rec.Load())
	}
}
