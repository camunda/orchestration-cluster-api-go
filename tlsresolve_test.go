package camunda

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// An empty TLS file must fail New rather than silently disabling TLS
// (which would let the gRPC dial fall back to plaintext).
func TestNewRejectsEmptyTLSFiles(t *testing.T) {
	for _, env := range []string{"CAMUNDA_MTLS_CA_PATH", "CAMUNDA_MTLS_CERT_PATH", "CAMUNDA_MTLS_KEY_PATH"} {
		t.Run(env, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "empty.pem")
			if err := os.WriteFile(p, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			t.Setenv(env, p)
			_, err := New(WithNoAuth())
			if !errors.Is(err, ErrConfig) {
				t.Fatalf("New err = %v, want ErrConfig", err)
			}
		})
	}
}

// Config() returns the caller's live configuration, so mutations such as
// WorkerDefaults still reach workers created afterwards.
func TestConfigIsLiveConfiguration(t *testing.T) {
	cli, err := New(WithNoAuth())
	if err != nil {
		t.Fatal(err)
	}
	cli.Config().WorkerDefaults.MaxConcurrentJobs = 77
	if got := cli.cfg.WorkerDefaults.MaxConcurrentJobs; got != 77 {
		t.Fatalf("runtime MaxConcurrentJobs = %d, want 77", got)
	}
}

// Under WithTransport the Falcon dialer and its OAuth token client use the
// caller's transport, so an unreadable SDK CA path must not break the dialer.
func TestFalconDialerWithTransportIgnoresSDKTLSFiles(t *testing.T) {
	t.Setenv("CAMUNDA_MTLS_CA_PATH", filepath.Join(t.TempDir(), "missing.pem"))
	cli, err := New(WithOAuth("id", "secret", "https://token.invalid/token"), WithTransport(http.DefaultTransport))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cli.buildFalconDialer(); err != nil {
		t.Fatalf("buildFalconDialer err = %v, want nil", err)
	}
}

// The cached TLS material must never appear when a client is
// formatted with %v, %+v or %#v (formatting of an unexported value field bypasses TLSConfig.String).
func TestClientFormattingDoesNotLeakCachedTLS(t *testing.T) {
	const secret = "-----BEGIN PRIVATE KEY-----SECRETKEYMATERIAL"
	cc := &CamundaClient{cfg: &Config{}, tls: &TLSConfig{CA: secret, Cert: secret, Key: secret}}
	for _, verb := range []string{"%v", "%+v", "%#v"} {
		if out := fmt.Sprintf(verb, cc); strings.Contains(out, "SECRETKEYMATERIAL") {
			t.Errorf("%s leaks cached TLS material: %s", verb, out)
		}
	}
}
