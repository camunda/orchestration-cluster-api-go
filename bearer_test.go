package camunda

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/coder/websocket"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/falcon"
)

const testBearerToken = "s3cr3t-nano-token"

func TestBearerStrategyExplicitFromEnv(t *testing.T) {
	cfg, err := loadConfig(envFrom(map[string]string{
		"CAMUNDA_AUTH_STRATEGY": "bearer",
		"CAMUNDA_BEARER_TOKEN":  testBearerToken,
	}), nil)
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if cfg.AuthStrategy != AuthBearer || cfg.BearerToken != testBearerToken {
		t.Errorf("got strategy %v token %q", cfg.AuthStrategy, cfg.BearerToken)
	}
	if cfg.AuthStrategy.String() != "BEARER" {
		t.Errorf("String() = %q", cfg.AuthStrategy.String())
	}
}

func TestBearerStrategyInferredFromToken(t *testing.T) {
	cfg, err := loadConfig(envFrom(map[string]string{"CAMUNDA_BEARER_TOKEN": testBearerToken}), nil)
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if cfg.AuthStrategy != AuthBearer {
		t.Errorf("AuthStrategy = %v, want BEARER", cfg.AuthStrategy)
	}
}

// Existing precedence is unchanged: OAuth and Basic credentials win over a token.
func TestBearerInferenceKeepsExistingPrecedence(t *testing.T) {
	cfg, err := loadConfig(envFrom(map[string]string{
		"CAMUNDA_BEARER_TOKEN":        testBearerToken,
		"CAMUNDA_BASIC_AUTH_USERNAME": "u",
		"CAMUNDA_BASIC_AUTH_PASSWORD": "p",
	}), nil)
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if cfg.AuthStrategy != AuthBasic {
		t.Errorf("AuthStrategy = %v, want BASIC", cfg.AuthStrategy)
	}
	cfg, err = loadConfig(envFrom(map[string]string{
		"CAMUNDA_BEARER_TOKEN":  testBearerToken,
		"CAMUNDA_CLIENT_ID":     "id",
		"CAMUNDA_CLIENT_SECRET": "secret",
		"CAMUNDA_OAUTH_URL":     "https://login.example/token",
	}), nil)
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if cfg.AuthStrategy != AuthOAuth {
		t.Errorf("AuthStrategy = %v, want OAUTH", cfg.AuthStrategy)
	}
}

func TestBearerStrategyMissingTokenFails(t *testing.T) {
	_, err := loadConfig(envFrom(map[string]string{"CAMUNDA_AUTH_STRATEGY": "BEARER"}), nil)
	if !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), "CAMUNDA_BEARER_TOKEN") {
		t.Errorf("expected ErrConfig naming CAMUNDA_BEARER_TOKEN, got %v", err)
	}
	if _, err := New(WithBearerToken(""), WithLogLevel(LogOff)); !errors.Is(err, ErrConfig) {
		t.Errorf("New(WithBearerToken(\"\")) = %v, want ErrConfig", err)
	}
}

func TestBearerTokenRedacted(t *testing.T) {
	cfg, err := loadConfig(noEnv, nil, WithBearerToken(testBearerToken))
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	for _, s := range []string{cfg.String(), cfg.GoString()} {
		if strings.Contains(s, testBearerToken) {
			t.Errorf("token leaked in config dump: %s", s)
		}
	}
}

// bearerServer records the Authorization header of every request by path.
func bearerServer(t *testing.T) (*httptest.Server, func(path string) []string) {
	t.Helper()
	var mu sync.Mutex
	seen := map[string][]string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen[r.URL.Path] = append(seen[r.URL.Path], r.Header.Get("Authorization"))
		mu.Unlock()
		if r.URL.Path == "/v2/topology" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"brokers":[],"clusterSize":1,"partitionsCount":1,"replicationFactor":1,"gatewayVersion":"8.9.0","lastCompletedChangeId":"-1"}`))
			return
		}
		http.Error(w, "nope", http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)
	return srv, func(p string) []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), seen[p]...)
	}
}

func assertBearerOnAllPaths(t *testing.T, client *CamundaClient, srvURL string, seen func(string) []string) {
	t.Helper()
	want := "Bearer " + testBearerToken
	ctx := context.Background()

	// REST operation.
	_, _ = client.GetTopology(ctx)
	if got := seen("/v2/topology"); len(got) != 1 || got[0] != want {
		t.Errorf("REST Authorization = %q, want [%q]", got, want)
	}

	d, err := client.buildFalconDialer()
	if err != nil {
		t.Fatalf("buildFalconDialer: %v", err)
	}
	// Capability probe goes through the dialer's HTTP client.
	_, _ = falcon.Detect(ctx, srvURL+"/v2", d.HTTPClient)
	if got := seen("/v2/topology"); len(got) != 2 || got[1] != want {
		t.Errorf("probe Authorization = %q, want second %q", got, want)
	}
	// WebSocket upgrade request also goes through it.
	_, _, _ = websocket.Dial(ctx, strings.Replace(srvURL, "http", "ws", 1)+"/falcon-upgrade", &websocket.DialOptions{HTTPClient: d.HTTPClient})
	if got := seen("/falcon-upgrade"); len(got) != 1 || got[0] != want {
		t.Errorf("Falcon upgrade Authorization = %q, want [%q]", got, want)
	}
}

func TestBearerHeaderOnRESTProbeAndFalconUpgrade(t *testing.T) {
	srv, seen := bearerServer(t)
	client, err := New(WithRestAddress(srv.URL), WithBearerToken(testBearerToken), WithFalcon(false), WithLogLevel(LogOff))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	assertBearerOnAllPaths(t, client, srv.URL, seen)
}

func TestBearerHeaderWithCustomHTTPClient(t *testing.T) {
	srv, seen := bearerServer(t)
	hc := &http.Client{}
	client, err := New(WithRestAddress(srv.URL), WithBearerToken(testBearerToken), WithHTTPClient(hc), WithFalcon(false), WithLogLevel(LogOff))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	assertBearerOnAllPaths(t, client, srv.URL, seen)
	if hc.Transport != nil {
		t.Error("caller-owned HTTP client was mutated")
	}
}

func TestBearerHeaderWithCustomTransport(t *testing.T) {
	srv, seen := bearerServer(t)
	client, err := New(WithRestAddress(srv.URL), WithBearerToken(testBearerToken), WithTransport(http.DefaultTransport.(*http.Transport).Clone()), WithFalcon(false), WithLogLevel(LogOff))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	assertBearerOnAllPaths(t, client, srv.URL, seen)
}

func TestStaticBearerPerRPCMetadata(t *testing.T) {
	md, err := (&staticBearerPerRPC{token: testBearerToken}).GetRequestMetadata(context.Background())
	if err != nil || md["authorization"] != "Bearer "+testBearerToken {
		t.Errorf("metadata = %v, err %v", md, err)
	}
}
