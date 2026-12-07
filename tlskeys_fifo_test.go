//go:build unix

package camunda

import (
	"bytes"
	"crypto/elliptic"
	"crypto/x509"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestNewReadsTLSFilesOnce: TLS files are read exactly once per consumer path,
// so a one-shot source (a FIFO fed by a single writer) never blocks New on a
// reread by the weak-key inspection or another TLS consumer.
func TestNewReadsTLSFilesOnce(t *testing.T) {
	ca := newTestCA(t, ecKey(elliptic.P256())(t))
	leaf := newTestLeaf(t, ca, rsaKey(2048)(t), x509.ExtKeyUsageClientAuth)
	dir := t.TempDir()
	fifo := func(name string, data []byte) string {
		p := filepath.Join(dir, name)
		if err := syscall.Mkfifo(p, 0o600); err != nil {
			t.Skipf("mkfifo: %v", err)
		}
		go func() {
			f, err := os.OpenFile(p, os.O_WRONLY, 0)
			if err != nil {
				return
			}
			_, _ = f.Write(data)
			_ = f.Close()
		}()
		return p
	}
	t.Setenv("CAMUNDA_MTLS_CERT_PATH", fifo("cert", leaf.certPEM))
	t.Setenv("CAMUNDA_MTLS_KEY_PATH", fifo("key", leaf.keyPEM))
	t.Setenv("CAMUNDA_MTLS_CA_PATH", fifo("ca", ca.certPEM))
	var buf bytes.Buffer
	logOutput = &buf
	t.Cleanup(func() { logOutput = nil })
	done := make(chan error, 1)
	var cli *CamundaClient
	go func() {
		var err error
		cli, err = New(WithNoAuth(), WithLogLevel(LogWarn))
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("New: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("New blocked rereading one-shot TLS files")
	}
	if strings.Count(buf.String(), "below CNSA") != 1 {
		t.Fatalf("log = %q, want one weak-key warning", buf.String())
	}
	conn, err := cli.grpcConn()
	if err != nil {
		t.Fatalf("grpcConn: %v", err)
	}
	_ = conn.Close()
}
