package camunda

import (
	"context"
	"crypto/tls"
	"encoding/pem"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Post-quantum TLS readiness (camunda/orchestration-cluster-api-go#312).
// Go's crypto/tls negotiates the hybrid X25519MLKEM768 key exchange by default.
// Pinning CurvePreferences, CipherSuites or MaxVersion in a tls.Config the SDK
// builds would silently disable it, so every SDK-built config must leave them
// at their zero value.

func assertNoPinnedTLS(t *testing.T, name string, c *tls.Config) {
	t.Helper()
	if c == nil {
		t.Fatalf("%s: tls.Config is nil", name)
	}
	if c.CurvePreferences != nil {
		t.Errorf("%s: CurvePreferences = %v, want nil (pinning disables X25519MLKEM768)", name, c.CurvePreferences)
	}
	if c.CipherSuites != nil {
		t.Errorf("%s: CipherSuites = %v, want nil", name, c.CipherSuites)
	}
	if c.MaxVersion != 0 {
		t.Errorf("%s: MaxVersion = %x, want 0 (TLS 1.3 is required for the hybrid)", name, c.MaxVersion)
	}
}

func testServerCAPEM(t *testing.T, server *httptest.Server) string {
	t.Helper()
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}))
}

// TestSDKBuiltTLSConfigsDoNotPinKeyExchange covers every tls.Config the SDK
// builds: REST base transport, OAuth token client, Falcon dialer and the gRPC
// stream worker (both the SDK-material and the system-roots path).
func TestSDKBuiltTLSConfigsDoNotPinKeyExchange(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer server.Close()
	tlsMaterial := TLSConfig{CA: testServerCAPEM(t, server)}

	assertNoPinnedTLS(t, "systemTLSConfig (gRPC https)", systemTLSConfig())

	built, err := buildTLSConfig(tlsMaterial)
	if err != nil {
		t.Fatalf("buildTLSConfig: %v", err)
	}
	assertNoPinnedTLS(t, "buildTLSConfig (REST, gRPC, Falcon)", built)

	cfg := &Config{TLS: tlsMaterial, MaxIdleConns: 1, MaxIdleConnsPerHost: 1}
	base, err := buildBaseTransport(cfg)
	if err != nil {
		t.Fatalf("buildBaseTransport: %v", err)
	}
	assertNoPinnedTLS(t, "REST base transport", base.(*http.Transport).TLSClientConfig)

	hc, err := oauthHTTPClient(cfg)
	if err != nil {
		t.Fatalf("oauthHTTPClient: %v", err)
	}
	assertNoPinnedTLS(t, "OAuth token client", hc.Transport.(*http.Transport).TLSClientConfig)
}

// TestOAuthTokenClientUsesSDKTLSMaterial: the OAuth token endpoint must be
// reached with the same CA / mTLS material as REST. Before the fix the token
// client used the default transport and failed against a private CA.
func TestOAuthTokenClientUsesSDKTLSMaterial(t *testing.T) {
	tokenServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"access_token":"tls-token","expires_in":3600}`)
	}))
	defer tokenServer.Close()

	cfg := &Config{
		AuthStrategy: AuthOAuth,
		OAuthURL:     tokenServer.URL,
		ClientID:     "client",
		ClientSecret: "secret",
		TLS:          TLSConfig{CA: testServerCAPEM(t, tokenServer)},
	}
	authT, err := buildAuthTransport(cfg, LiveClock{})
	if err != nil {
		t.Fatalf("buildAuthTransport: %v", err)
	}
	tok, err := authT.TokenSource.Token(context.Background())
	if err != nil {
		t.Fatalf("Token against private-CA token endpoint: %v", err)
	}
	if tok != "tls-token" {
		t.Fatalf("token = %q, want tls-token", tok)
	}
}

// TestOAuthTokenClientHonoursWithTransport: a caller transport (proxy, CA)
// also carries the token request.
func TestOAuthTokenClientHonoursWithTransport(t *testing.T) {
	rt := http.DefaultTransport.(*http.Transport).Clone()
	hc, err := oauthHTTPClient(&Config{Transport: rt})
	if err != nil {
		t.Fatalf("oauthHTTPClient: %v", err)
	}
	if hc.Transport != rt {
		t.Fatal("OAuth token client does not use the WithTransport transport")
	}
}

// TestNoPinnedTLSKeyExchangeInSource is the lint guard: hand-written SDK code
// (root, internal/, cmd/, examples/; not generated client/ or pb/) must not set
// tls.Config fields that pin key-exchange groups, cipher suites or the maximum
// TLS version, nor reference concrete curve IDs.
func TestNoPinnedTLSKeyExchangeInSource(t *testing.T) {
	forbiddenFields := map[string]bool{"CurvePreferences": true, "CipherSuites": true, "MaxVersion": true}
	forbiddenSel := map[string]bool{"X25519": true, "X25519MLKEM768": true, "CurveP256": true, "CurveP384": true, "CurveP521": true}
	fset := token.NewFileSet()
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch path {
			case "client", "pb", "external-spec", "node_modules", ".git", "tools":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.KeyValueExpr:
				if id, ok := x.Key.(*ast.Ident); ok && forbiddenFields[id.Name] {
					t.Errorf("%s: sets %s (pins TLS, disables post-quantum key exchange)", fset.Position(x.Pos()), id.Name)
				}
			case *ast.SelectorExpr:
				if pkg, ok := x.X.(*ast.Ident); ok && pkg.Name == "tls" && forbiddenSel[x.Sel.Name] {
					t.Errorf("%s: references tls.%s (pins a key-exchange group)", fset.Position(x.Pos()), x.Sel.Name)
				} else if forbiddenFields[x.Sel.Name] {
					t.Errorf("%s: touches .%s (pins TLS, disables post-quantum key exchange)", fset.Position(x.Pos()), x.Sel.Name)
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestOAuthTokenSourcesUseSharedConstructor guards that every OAuth token source
// is built through newOAuthTokenSource, so none of them (REST, gRPC streaming,
// Falcon) silently drops the SDK's TLS material or custom transport.
func TestOAuthTokenSourcesUseSharedConstructor(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		n := strings.Count(string(src), "auth.NewTokenSource(")
		if f == "client.go" && n == 1 {
			continue
		}
		if n > 0 {
			t.Errorf("%s calls auth.NewTokenSource directly %d time(s); use newOAuthTokenSource", f, n)
		}
	}
}
