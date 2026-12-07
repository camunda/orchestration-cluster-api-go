package camunda

import (
	"errors"
	"os"
	"path/filepath"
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
