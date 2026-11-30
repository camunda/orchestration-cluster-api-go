package camunda

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/retry"
)

type settledStallBody struct{ release chan struct{} }

func (b *settledStallBody) Read([]byte) (int, error) { <-b.release; return 0, io.EOF }
func (b *settledStallBody) Close() error             { return nil }

type settledRT func(*http.Request) (*http.Response, error)

func (f settledRT) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// A raw command whose final error headers arrived with no activation running
// warns an activation that registers while the body stalls at once, not when
// the body ends; the activation records the command once and holds no
// reservation afterwards.
func TestRawFinalErrorDeliveredToActivationRegisteringDuringStalledBody(t *testing.T) {
	for _, status := range []int{http.StatusBadGateway, http.StatusGatewayTimeout, http.StatusInternalServerError} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var reg handlerTraceRegistry
			release := make(chan struct{})
			defer func() {
				select {
				case <-release:
				default:
					close(release)
				}
			}()
			tr := &retry.Transport{
				Base: settledRT(func(r *http.Request) (*http.Response, error) {
					return &http.Response{StatusCode: status, Body: &settledStallBody{release: release}, Request: r}, nil
				}),
				Cfg:                retry.Config{MaxAttempts: 1},
				Clock:              LiveClock{},
				Random:             LiveRandom{},
				NonIdempotent:      func(*http.Request) bool { return true },
				TraceLookup:        reg.lookup,
				TraceLookupSettled: reg.lookupSettled,
			}
			req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://example.invalid/v2/jobs/1/failure", bytes.NewReader([]byte(`{}`)))
			if err != nil {
				t.Fatal(err)
			}
			resp, err := tr.RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			var mu sync.Mutex
			warned := 0
			act := &retry.CommandTrace{}
			act.OnRawUnknown(func(retry.TracedCommand) { mu.Lock(); warned++; mu.Unlock() })
			reg.add(&Job{key: "1"}, act)
			if _, ok := act.PossiblyApplied("1"); !ok {
				t.Fatal("activation registering during the stalled body did not record the known outcome")
			}
			mu.Lock()
			got := warned
			mu.Unlock()
			const want = 1
			if got != want {
				t.Fatalf("warnings with the body stalled = %d, want %d", got, want)
			}
			if act.Seal("1") {
				t.Fatal("activation may send its own command after an unknown outcome")
			}
			close(release)
			done := make(chan struct{})
			go func() { _, _ = io.ReadAll(resp.Body); _ = resp.Body.Close(); close(done) }()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("body read hung")
			}
			mu.Lock()
			got = warned
			mu.Unlock()
			if got != want {
				t.Fatalf("warnings = %d, want %d", got, want)
			}
		})
	}
}
