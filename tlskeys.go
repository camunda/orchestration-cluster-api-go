package camunda

import (
	"crypto/ecdsa"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"strings"

	"github.com/camunda/orchestration-cluster-api-go/v11/internal/diag"
)

// cnsaMinRSABits is the smallest RSA modulus CNSA 1.0 accepts.
const (
	cnsaMinRSABits = 3072
	cnsaMinECBits  = 384
)

// logOutput is where New's logger writes; nil means stderr. Tests override it
// to assert on construction-time log lines.
var logOutput io.Writer

// weakTLSKeyWarnings inspects user-supplied mTLS material (client key pair, any
// intermediates bundled with it, and CA certificates) and returns one message per key below CNSA 1.0 strength:
// an EC P-256 key or an RSA key under 3072 bits
// (camunda/orchestration-cluster-api-go#325). It is advisory only: it never
// returns an error, and material it cannot parse is skipped because
// buildTLSConfig reports that as a configuration error. The SDK keeps
// connecting with such keys exactly as before. It never reads files: callers
// pass material already resolved by resolveTLSMaterial, so path fields are
// ignored.
func weakTLSKeyWarnings(t TLSConfig) []string {
	if !t.IsConfigured() {
		return nil
	}
	var out []string
	certPEM := []byte(t.Cert)
	keyPEM := []byte(t.Key)
	if len(certPEM) > 0 && len(keyPEM) > 0 {
		if pair, err := tls.X509KeyPair(certPEM, keyPEM); err == nil && len(pair.Certificate) > 0 {
			if leaf, err := x509.ParseCertificate(pair.Certificate[0]); err == nil {
				if w := weakKeyDescription(leaf.PublicKey); w != "" {
					out = append(out, "mTLS client key is "+w)
				}
			}
			// Intermediates bundled after the leaf are CA keys too.
			for _, der := range pair.Certificate[1:] {
				if c, err := x509.ParseCertificate(der); err == nil {
					if w := weakKeyDescription(c.PublicKey); w != "" {
						out = append(out, fmt.Sprintf("client chain CA certificate %q key is %s", c.Subject.CommonName, w))
					}
				}
			}
		}
	}
	caPEM := []byte(t.CA)
	for rest := caPEM; len(rest) > 0; {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			continue
		}
		if w := weakKeyDescription(cert.PublicKey); w != "" {
			out = append(out, fmt.Sprintf("CA certificate %q key is %s", cert.Subject.CommonName, w))
		}
	}
	return out
}

// weakKeyDescription names the key type when it is below CNSA 1.0, else "".
func weakKeyDescription(pub any) string {
	switch k := pub.(type) {
	case *ecdsa.PublicKey:
		if p := k.Params(); p.BitSize < cnsaMinECBits {
			return "ECDSA " + p.Name
		}
	case *rsa.PublicKey:
		if bits := k.N.BitLen(); bits < cnsaMinRSABits {
			return fmt.Sprintf("RSA-%d", bits)
		}
	}
	return ""
}

// logWeakTLSKeys logs a single warning naming every below-CNSA key in the
// user-supplied TLS material. It never fails client construction.
func logWeakTLSKeys(l *diag.Logger, t TLSConfig) {
	ws := weakTLSKeyWarnings(t)
	if len(ws) == 0 {
		return
	}
	l.Warn("TLS material below CNSA 1.0 strength (connection still allowed); use ECDSA P-384 or RSA-3072+ for client keys and private CAs, Chrome distrusts P-256 CAs from 2027-03-15",
		"keys", strings.Join(ws, "; "))
}
