package camunda

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/retry"
)

// countingZeros yields size zero bytes and counts how many were read.
type countingZeros struct {
	left int64
	read atomic.Int64
}

func (z *countingZeros) Read(p []byte) (int, error) {
	if z.left <= 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > z.left {
		p = p[:z.left]
	}
	clear(p)
	z.left -= int64(len(p))
	z.read.Add(int64(len(p)))
	return len(p), nil
}

func (z *countingZeros) Close() error { return nil }

// An automatic acknowledgement sent without a command trace must read an
// oversized error body only up to the SDK cap and return a typed error,
// never buffer the whole body.
func TestAutoAckErrorBodyIsCappedWithoutTrace(t *testing.T) {
	const limit = 8 << 20
	for _, suffix := range []string{"completion", "failure", "error"} {
		t.Run(suffix, func(t *testing.T) {
			body := &countingZeros{left: 64 << 20}
			hc := &http.Client{Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: body, Header: http.Header{}, Request: r}, nil
			})}
			c, err := New(WithHTTPClient(hc))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			err = c.postJobAck(context.Background(), "JobAPIService.CompleteJob", "7", suffix, emptyObject)
			var rbe *ResponseBodyError
			if !errors.As(err, &rbe) || rbe.Status != http.StatusServiceUnavailable {
				t.Fatalf("err = %v, want *ResponseBodyError with status 503", err)
			}
			if !errors.Is(err, retry.ErrResponseTooLarge) {
				t.Fatalf("err = %v, want ErrResponseTooLarge", err)
			}
			if n := body.read.Load(); n > limit+1 {
				t.Fatalf("read %d bytes of the error body, cap is %d", n, limit)
			}
		})
	}
}
