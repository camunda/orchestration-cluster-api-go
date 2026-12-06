package retry

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
)

// A 2xx body that ends before it was read to the end leaves the command's
// outcome unknown, however it ended: OnUnknown warns about it either way.
func TestUnfinishedSuccessBodyNotifiesUnknown(t *testing.T) {
	for _, tc := range []struct {
		name   string
		finish func(io.ReadCloser)
	}{
		{"closed unread", func(b io.ReadCloser) { _ = b.Close() }},
		{"closed partially read", func(b io.ReadCloser) {
			_, _ = b.Read(make([]byte, 2))
			_ = b.Close()
		}},
		{"read failure", func(b io.ReadCloser) {
			_, _ = io.ReadAll(b)
			_ = b.Close()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var warned []TracedCommand
			trace := &CommandTrace{OnUnknown: func(c TracedCommand) { warned = append(warned, c) }}
			ctx := WithCommandTrace(context.Background(), trace)
			var body io.ReadCloser = io.NopCloser(strings.NewReader(`{"some":"body"}`))
			if tc.name == "read failure" {
				body = io.NopCloser(io.MultiReader(strings.NewReader(`{"a":`), failingReader{io.ErrUnexpectedEOF}))
			}
			tt := &TraceTransport{Base: &bodyRT{status: 200, body: body}, IsJobCommand: func(*http.Request) bool { return true }}
			resp, err := tt.RoundTrip(jobCmd(t, "completion", `{}`, ctx))
			if err != nil {
				t.Fatal(err)
			}
			tc.finish(resp.Body)
			if len(warned) != 1 {
				t.Fatalf("OnUnknown called %d times, want 1", len(warned))
			}
		})
	}
}

type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }
