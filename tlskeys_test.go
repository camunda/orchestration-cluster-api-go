package camunda

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/diag"
)

// TLS hardening (camunda/orchestration-cluster-api-go#325): the default
// configuration must keep connecting whatever chain the server presents (P-256
// included), and weak user-supplied material only produces a warning.

type testKeyKind struct {
	name string
	gen  func(t *testing.T) crypto.Signer
}

func ecKey(c elliptic.Curve) func(t *testing.T) crypto.Signer {
	return func(t *testing.T) crypto.Signer {
		k, err := ecdsa.GenerateKey(c, rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
}

func rsaKey(bits int) func(t *testing.T) crypto.Signer {
	return func(t *testing.T) crypto.Signer {
		k, err := rsa.GenerateKey(rand.Reader, bits)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
}

type testCert struct {
	cert    *x509.Certificate
	key     crypto.Signer
	certPEM []byte
	keyPEM  []byte
}

func issueCert(t *testing.T, tmpl *x509.Certificate, key crypto.Signer, parent *testCert) *testCert {
	t.Helper()
	signerCert, signerKey := tmpl, key
	if parent != nil {
		signerCert, signerKey = parent.cert, parent.key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, signerCert, key.Public(), signerKey)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return &testCert{
		cert:    cert,
		key:     key,
		certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		keyPEM:  pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
	}
}

func newTestCA(t *testing.T, key crypto.Signer) *testCert {
	return issueCert(t, &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}, key, nil)
}

func newTestLeaf(t *testing.T, ca *testCert, key crypto.Signer, usage x509.ExtKeyUsage) *testCert {
	return issueCert(t, &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "leaf"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{usage},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}, key, ca)
}

// TestDefaultTLSConfigConnectsToP256AndP384Chains: the SDK-built transport
// must connect to servers whose CA is P-256 (still common in Camunda 8
// deployments) as well as P-384 (CNSA 1.0), with mutual TLS.
func TestDefaultTLSConfigConnectsToP256AndP384Chains(t *testing.T) {
	for _, kk := range []testKeyKind{
		{"P-256", ecKey(elliptic.P256())},
		{"P-384", ecKey(elliptic.P384())},
	} {
		t.Run(kk.name, func(t *testing.T) {
			ca := newTestCA(t, kk.gen(t))
			srvLeaf := newTestLeaf(t, ca, kk.gen(t), x509.ExtKeyUsageServerAuth)
			cliLeaf := newTestLeaf(t, ca, kk.gen(t), x509.ExtKeyUsageClientAuth)

			srvPair, err := tls.X509KeyPair(srvLeaf.certPEM, srvLeaf.keyPEM)
			if err != nil {
				t.Fatal(err)
			}
			clientCAs := x509.NewCertPool()
			clientCAs.AddCert(ca.cert)
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if len(r.TLS.PeerCertificates) == 0 {
					w.WriteHeader(http.StatusUnauthorized)
				}
			}))
			srv.TLS = &tls.Config{Certificates: []tls.Certificate{srvPair}, ClientCAs: clientCAs, ClientAuth: tls.RequireAndVerifyClientCert}
			srv.StartTLS()
			defer srv.Close()

			cfg := &Config{
				TLS:                 TLSConfig{Cert: string(cliLeaf.certPEM), Key: string(cliLeaf.keyPEM), CA: string(ca.certPEM)},
				MaxIdleConns:        1,
				MaxIdleConnsPerHost: 1,
			}
			base, err := buildBaseTransport(cfg)
			if err != nil {
				t.Fatalf("buildBaseTransport: %v", err)
			}
			assertNoPinnedTLS(t, "REST base transport", base.(*http.Transport).TLSClientConfig)
			resp, err := (&http.Client{Transport: base}).Get(srv.URL)
			if err != nil {
				t.Fatalf("GET with %s chain: %v", kk.name, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, want 200", resp.StatusCode)
			}
		})
	}
}

func TestWeakTLSKeyWarnings(t *testing.T) {
	cases := []struct {
		kind testKeyKind
		weak string
	}{
		{testKeyKind{"P-256", ecKey(elliptic.P256())}, "ECDSA P-256"},
		{testKeyKind{"P-224", ecKey(elliptic.P224())}, "ECDSA P-224"},
		{testKeyKind{"RSA-2048", rsaKey(2048)}, "RSA-2048"},
		{testKeyKind{"P-384", ecKey(elliptic.P384())}, ""},
		{testKeyKind{"RSA-3072", rsaKey(3072)}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.kind.name, func(t *testing.T) {
			ca := newTestCA(t, tc.kind.gen(t))
			leaf := newTestLeaf(t, ca, tc.kind.gen(t), x509.ExtKeyUsageClientAuth)
			tlsCfg := TLSConfig{Cert: string(leaf.certPEM), Key: string(leaf.keyPEM), CA: string(ca.certPEM)}

			got := weakTLSKeyWarnings(tlsCfg)
			if tc.weak == "" {
				if len(got) != 0 {
					t.Fatalf("warnings = %q, want none", got)
				}
			} else if len(got) != 2 || !strings.Contains(got[0], "client key is "+tc.weak) || !strings.Contains(got[1], "test-ca") || !strings.Contains(got[1], tc.weak) {
				t.Fatalf("warnings = %q, want client key and CA flagged as %s", got, tc.weak)
			}
			// Never a rejection.
			if _, err := buildTLSConfig(tlsCfg); err != nil {
				t.Fatalf("buildTLSConfig rejected %s material: %v", tc.kind.name, err)
			}
		})
	}
}

func TestWeakTLSKeyWarningsIgnoresUnconfiguredAndInvalid(t *testing.T) {
	if got := weakTLSKeyWarnings(TLSConfig{}); got != nil {
		t.Fatalf("unconfigured: %q", got)
	}
	if got := weakTLSKeyWarnings(TLSConfig{CA: "not pem", Cert: "x", Key: "y"}); got != nil {
		t.Fatalf("invalid: %q", got)
	}
}

// TestNewLogsOneWeakTLSKeyWarning: client construction logs exactly one
// warning naming the key types, and still succeeds.
func TestNewLogsOneWeakTLSKeyWarning(t *testing.T) {
	ca := newTestCA(t, ecKey(elliptic.P256())(t))
	leaf := newTestLeaf(t, ca, rsaKey(2048)(t), x509.ExtKeyUsageClientAuth)
	var buf bytes.Buffer
	logger := diag.New(diag.LevelWarn, &buf, LiveClock{})
	logWeakTLSKeys(logger, TLSConfig{Cert: string(leaf.certPEM), Key: string(leaf.keyPEM), CA: string(ca.certPEM)})
	out := buf.String()
	if strings.Count(out, "\n") != 1 || !strings.Contains(out, "RSA-2048") || !strings.Contains(out, "ECDSA P-256") || !strings.Contains(out, "[WARN]") {
		t.Fatalf("log = %q, want one WARN line naming RSA-2048 and ECDSA P-256", out)
	}
	t.Setenv("CAMUNDA_MTLS_CERT", string(leaf.certPEM))
	t.Setenv("CAMUNDA_MTLS_KEY", string(leaf.keyPEM))
	t.Setenv("CAMUNDA_MTLS_CA", string(ca.certPEM))
	var newBuf bytes.Buffer
	logOutput = &newBuf
	t.Cleanup(func() { logOutput = nil })
	if _, err := New(WithNoAuth(), WithLogLevel(LogWarn)); err != nil {
		t.Fatalf("New rejected weak material: %v", err)
	}
	newOut := newBuf.String()
	if strings.Count(newOut, "below CNSA") != 1 || !strings.Contains(newOut, "RSA-2048") || !strings.Contains(newOut, "ECDSA P-256") {
		t.Fatalf("New log = %q, want exactly one weak-key WARN naming RSA-2048 and ECDSA P-256", newOut)
	}
	// A custom HTTP client or transport bypasses SDK TLS for REST: no
	// inspection in New, but the gRPC dial still uses it and warns.
	for name, opt := range map[string]Option{"WithHTTPClient": WithHTTPClient(&http.Client{}), "WithTransport": WithTransport(&http.Transport{})} {
		newBuf.Reset()
		cli, err := New(WithNoAuth(), WithLogLevel(LogWarn), opt)
		if err != nil {
			t.Fatalf("%s: New: %v", name, err)
		}
		if strings.Contains(newBuf.String(), "below CNSA") {
			t.Fatalf("%s: log = %q, want no weak-key warning for bypassed SDK TLS", name, newBuf.String())
		}
		// The gRPC stream worker still dials with the SDK TLS material, so
		// the dial must warn.
		conn, err := cli.grpcConn()
		if err != nil {
			t.Fatalf("%s: grpcConn: %v", name, err)
		}
		_ = conn.Close()
		if strings.Count(newBuf.String(), "below CNSA") != 1 {
			t.Fatalf("%s: grpc dial log = %q, want one weak-key warning", name, newBuf.String())
		}
	}
}

// TestWeakTLSKeyWarningsInspectsClientChainIntermediates: a P-384 leaf
// bundled with a P-256 intermediate must flag the intermediate even when the
// configured CA is strong or unset.
func TestWeakTLSKeyWarningsInspectsClientChainIntermediates(t *testing.T) {
	root := newTestCA(t, ecKey(elliptic.P384())(t))
	inter := issueCert(t, &x509.Certificate{
		SerialNumber:          big.NewInt(3),
		Subject:               pkix.Name{CommonName: "weak-intermediate"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}, ecKey(elliptic.P256())(t), root)
	leaf := newTestLeaf(t, inter, ecKey(elliptic.P384())(t), x509.ExtKeyUsageClientAuth)
	chain := string(leaf.certPEM) + string(inter.certPEM)
	for name, ca := range map[string]string{"strong CA": string(root.certPEM), "no CA": ""} {
		got := weakTLSKeyWarnings(TLSConfig{Cert: chain, Key: string(leaf.keyPEM), CA: ca})
		if len(got) != 1 || !strings.Contains(got[0], "weak-intermediate") || !strings.Contains(got[0], "ECDSA P-256") {
			t.Fatalf("%s: warnings = %q, want only the P-256 intermediate flagged", name, got)
		}
	}
}

// TestConfigPreservesTLSPaths: resolving TLS files internally must not change
// what the public Config() accessor returns.
func TestConfigPreservesTLSPaths(t *testing.T) {
	ca := newTestCA(t, ecKey(elliptic.P256())(t))
	leaf := newTestLeaf(t, ca, ecKey(elliptic.P256())(t), x509.ExtKeyUsageClientAuth)
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	certP, keyP, caP := write("c", leaf.certPEM), write("k", leaf.keyPEM), write("ca", ca.certPEM)
	t.Setenv("CAMUNDA_MTLS_CERT_PATH", certP)
	t.Setenv("CAMUNDA_MTLS_KEY_PATH", keyP)
	t.Setenv("CAMUNDA_MTLS_CA_PATH", caP)
	cli, err := New(WithNoAuth())
	if err != nil {
		t.Fatal(err)
	}
	got := cli.Config().TLS
	if got.CertPath != certP || got.KeyPath != keyP || got.CAPath != caP {
		t.Fatalf("paths changed: %+v", got)
	}
	if got.Cert != "" || got.Key != "" || got.CA != "" {
		t.Fatal("Config() exposes inlined TLS material the caller never set")
	}
}
