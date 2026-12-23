package shim

import (
	"crypto/x509"
	_ "embed"
	"encoding/pem"
	"fmt"
)

// registryRootsPEM is every authority the proxy trusts. The system's roots
// are the container image's, and the image may be the workload's own.
//
//go:embed registry_roots.pem
var registryRootsPEM []byte

const registryRootCount = 5

func registryRoots(bundle []byte) (*x509.CertPool, error) {
	pool, n := x509.NewCertPool(), 0
	for {
		var block *pem.Block
		if block, bundle = pem.Decode(bundle); block == nil {
			break
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("registry roots: certificate %d: %w", n+1, err)
		}
		pool.AddCert(cert)
		n++
	}
	if n < registryRootCount {
		return nil, fmt.Errorf("registry roots: %d certificates, want %d", n, registryRootCount)
	}
	return pool, nil
}
