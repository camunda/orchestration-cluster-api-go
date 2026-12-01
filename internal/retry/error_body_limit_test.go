package retry

import (
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
)

// An error response's body reaches the caller's io.ReadAll through the
// tracedBody wrapper even when no retry layer read it (final attempt, custom
// HTTP client). It must be capped so a huge error body cannot exhaust memory,
// and the cut-short read must record an unknown outcome.
func TestErrorResponseBodyIsCapped(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		size   int64
		tooBig bool
	}{
		{"400 oversized", 400, maxBodySniff + 1, true},
		{"503 oversized", 503, maxBodySniff + 4096, true},
		{"500 exactly limit", 500, maxBodySniff, false},
		{"200 oversized not capped", 200, maxBodySniff + 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trace := &CommandTrace{}
			ctx := WithCommandTrace(context.Background(), trace)
			body := io.NopCloser(io.LimitReader(zeroReader{}, tc.size))
			tt := &TraceTransport{Base: &bodyRT{status: tc.status, body: body}, IsJobCommand: func(*http.Request) bool { return true }}
			resp, err := tt.RoundTrip(jobCmd(t, "failure", `{}`, ctx))
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(resp.Body)
			if tc.tooBig {
				if !errors.Is(err, ErrResponseTooLarge) {
					t.Fatalf("err = %v, want ErrResponseTooLarge", err)
				}
				if int64(len(data)) > maxBodySniff {
					t.Fatalf("read %d bytes, cap is %d", len(data), maxBodySniff)
				}
				if _, ok := trace.PossiblyApplied("7"); !ok {
					t.Fatal("capped error body did not record an unknown outcome")
				}
				return
			}
			if err != nil || int64(len(data)) != tc.size {
				t.Fatalf("read %d bytes, err %v; want %d, nil", len(data), err, tc.size)
			}
		})
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}
