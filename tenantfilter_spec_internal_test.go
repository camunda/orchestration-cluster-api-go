package camunda

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protojson"
)

// activationRecorder is a REST stub that passes on the first activation body. It
// advertises the FALCON command stream and counts attempts to use it.
func activationRecorder(t *testing.T) (url string, bodies chan map[string]any, falconDials *atomic.Int32) {
	t.Helper()
	bodies = make(chan map[string]any, 1)
	falconDials = new(atomic.Int32)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/topology"):
			_, _ = w.Write([]byte(`{"nano":{"falconPath":"/falcon"}}`))
		case strings.HasSuffix(r.URL.Path, "/jobs/activation"):
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			select {
			case bodies <- body:
			default:
			}
			_, _ = w.Write([]byte(`{"jobs":[]}`))
		default:
			falconDials.Add(1)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL, bodies, falconDials
}

func runInBackground(t *testing.T, run func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
}

// startStream runs w against a fake gateway and returns the stream request it
// opened, as protobuf JSON.
func startStream(t *testing.T, w *StreamJobWorker) map[string]any {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	fake := &fakeGateway{streamReqs: make(chan *pb.StreamActivatedJobsRequest, 1)}
	srv := grpc.NewServer()
	pb.RegisterGatewayServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	w.dial = bufDial(lis)
	runInBackground(t, w.Run)
	raw, err := protojson.Marshal(waitFor(t, fake.streamReqs))
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// Every property of the activateJobs request must be settable through the worker
// options. The list comes from the bundled spec, so a property added later fails
// this test until the workers support it.
func TestWorkerActivationCarriesEverySpecProperty(t *testing.T) {
	want := map[string]any{
		"type":              "work",
		"worker":            "worker-a",
		"timeout":           float64(12000),
		"maxJobsToActivate": float64(3),
		"fetchVariable":     []any{"orderId"},
		"requestTimeout":    float64(4000),
		"tenantIds":         []any{"tenant-a"},
		"tenantFilter":      "ASSIGNED",
		"withLease":         true,
	}
	check := func(t *testing.T, body map[string]any, notApplicable ...string) {
		t.Helper()
		skip := map[string]bool{}
		for _, p := range notApplicable {
			skip[p] = true
		}
		for _, p := range specRequestProperties(t, "JobActivationRequest") {
			if skip[p] {
				continue
			}
			if got, ok := body[p]; !ok {
				t.Errorf("activation request lacks %q: %v", p, body)
			} else if !sameWireValue(got, want[p]) {
				t.Errorf("%s = %#v, want %#v", p, got, want[p])
			}
		}
	}
	url, bodies, _ := activationRecorder(t)
	c, err := New(WithRestAddress(url), WithNoAuth(), WithLogLevel(LogOff))
	if err != nil {
		t.Fatal(err)
	}

	t.Run("REST worker", func(t *testing.T) {
		w := c.NewJobWorker("work", noopHandler, WithWorkerName("worker-a"), WithJobTimeout(12*time.Second),
			WithMaxConcurrentJobs(3), WithFetchVariables("orderId"), WithRequestTimeout(4*time.Second),
			WithWorkerTenantIDs("tenant-a"), WithWorkerTenantFilter(TENANTFILTERENUM_ASSIGNED), WithJobLease(true))
		if _, err := w.activate(context.Background(), 3); err != nil {
			t.Fatal(err)
		}
		check(t, waitFor(t, bodies))
	})

	stream := func(opts ...StreamWorkerOption) *StreamJobWorker {
		return c.NewStreamJobWorker("work", noopHandler, append([]StreamWorkerOption{
			WithStreamWorkerName("worker-a"), WithStreamJobTimeout(12 * time.Second),
			WithStreamFetchVariables("orderId"), WithStreamTenantIDs("tenant-a"),
			WithStreamTenantFilter(TENANTFILTERENUM_ASSIGNED), WithStreamJobLease(true)}, opts...)...)
	}
	t.Run("sidecar poll", func(t *testing.T) {
		if _, err := stream().pollOnce(context.Background(), 3); err != nil {
			t.Fatal(err)
		}
		// The sidecar leaves the long-poll timeout to the server.
		check(t, waitFor(t, bodies), "requestTimeout")
	})
	t.Run("gRPC stream", func(t *testing.T) {
		// A stream has no batch size and no long-poll timeout.
		check(t, startStream(t, stream(WithStreamPollInterval(-1))), "maxJobsToActivate", "requestTimeout")
	})
}

// The filter decides whether the default tenant is sent, on every channel.
func TestWorkerTenantFilter(t *testing.T) {
	for _, tc := range []struct {
		name       string
		filter     TenantFilterEnum
		ids        []string
		wantFilter string
		wantIDs    any // nil: tenantIds must be absent
	}{
		{"unset", "", nil, "PROVIDED", []any{"acme"}},
		{"provided", TENANTFILTERENUM_PROVIDED, nil, "PROVIDED", []any{"acme"}},
		{"provided with ids", TENANTFILTERENUM_PROVIDED, []string{"a", "b"}, "PROVIDED", []any{"a", "b"}},
		{"assigned omits the default tenant", TENANTFILTERENUM_ASSIGNED, nil, "ASSIGNED", nil},
		{"assigned leaves explicit ids alone", TENANTFILTERENUM_ASSIGNED, []string{"a"}, "ASSIGNED", []any{"a"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := func(channel string, body map[string]any) {
				t.Helper()
				filter := body["tenantFilter"]
				if filter == nil && channel == "gRPC stream" {
					filter = "PROVIDED" // protobuf omits the zero value
				}
				if filter != tc.wantFilter {
					t.Errorf("%s: tenantFilter = %v, want %s", channel, filter, tc.wantFilter)
				}
				if ids := body["tenantIds"]; !reflect.DeepEqual(ids, tc.wantIDs) {
					t.Errorf("%s: tenantIds = %v, want %v", channel, ids, tc.wantIDs)
				}
			}
			url, bodies, _ := activationRecorder(t)
			c, err := New(WithRestAddress(url), WithNoAuth(), WithLogLevel(LogOff), WithFalcon(false),
				WithDefaultTenantID("acme"))
			if err != nil {
				t.Fatal(err)
			}
			w := c.NewJobWorker("work", noopHandler, WithWorkerTenantFilter(tc.filter), WithWorkerTenantIDs(tc.ids...))
			if _, err := w.activate(context.Background(), 1); err != nil {
				t.Fatal(err)
			}
			check("REST worker", waitFor(t, bodies))

			s := c.NewStreamJobWorker("work", noopHandler, WithStreamTenantFilter(tc.filter), WithStreamTenantIDs(tc.ids...))
			check("gRPC stream", startStream(t, s))
			check("sidecar poll", waitFor(t, bodies))
		})
	}
}

// The FALCON subscribe frame has no tenant filter, so an ASSIGNED worker must
// poll over REST even when the gateway offers the stream.
func TestAssignedTenantFilterBypassesFalcon(t *testing.T) {
	for _, tc := range []struct {
		filter   TenantFilterEnum
		wantDial bool
	}{
		{TENANTFILTERENUM_PROVIDED, true}, // proves the gateway offers the stream
		{TENANTFILTERENUM_ASSIGNED, false},
	} {
		t.Run(string(tc.filter), func(t *testing.T) {
			url, bodies, dials := activationRecorder(t)
			c, err := New(WithRestAddress(url), WithNoAuth(), WithLogLevel(LogOff), WithFalcon(true))
			if err != nil {
				t.Fatal(err)
			}
			runInBackground(t, c.NewJobWorker("work", noopHandler, WithWorkerTenantFilter(tc.filter)).Run)
			// The stub refuses the WebSocket, so both workers end up on REST.
			if body := waitFor(t, bodies); body["tenantFilter"] != string(tc.filter) {
				t.Errorf("tenantFilter = %v, want %s", body["tenantFilter"], tc.filter)
			}
			if got := dials.Load() > 0; got != tc.wantDial {
				t.Errorf("tried the FALCON stream = %v, want %v", got, tc.wantDial)
			}
		})
	}
}

func TestWorkerRejectsInvalidTenantFilter(t *testing.T) {
	c, err := New(WithNoAuth(), WithLogLevel(LogOff))
	if err != nil {
		t.Fatal(err)
	}
	for name, run := range map[string]func(context.Context) error{
		"REST worker":   c.NewJobWorker("work", noopHandler, WithWorkerTenantFilter("assigned")).Run,
		"stream worker": c.NewStreamJobWorker("work", noopHandler, WithStreamTenantFilter("assigned")).Run,
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := run(ctx); !errors.Is(err, ErrConfig) {
			t.Errorf("%s: Run = %v, want ErrConfig", name, err)
		}
		cancel()
	}
}
