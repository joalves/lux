package shim

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
)

func TestRegistryRoots(t *testing.T) {
	var subjects []string
	var last *pem.Block
	for rest := registryRootsPEM; ; {
		var block *pem.Block
		if block, rest = pem.Decode(rest); block == nil {
			break
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		subjects, last = append(subjects, cert.Subject.String()), block
	}
	if want := []string{
		"CN=Amazon Root CA 1,O=Amazon,C=US",
		"CN=Amazon Root CA 2,O=Amazon,C=US",
		"CN=Amazon Root CA 3,O=Amazon,C=US",
		"CN=Amazon Root CA 4,O=Amazon,C=US",
		"CN=Starfield Services Root Certificate Authority - G2,O=Starfield Technologies\\, Inc.,L=Scottsdale,ST=Arizona,C=US",
	}; !slices.Equal(subjects, want) {
		t.Errorf("subjects %q", subjects)
	}
	if _, err := registryRoots(registryRootsPEM); err != nil {
		t.Error(err)
	}
	tail := bytes.LastIndex(registryRootsPEM, []byte("-----BEGIN"))
	broken := pem.EncodeToMemory(&pem.Block{Type: last.Type, Bytes: last.Bytes[1:]})
	for what, bundle := range map[string][]byte{
		"empty": nil, "not PEM": []byte("x"), "four": registryRootsPEM[:tail], "truncated": registryRootsPEM[:tail+200],
		"a broken certificate": slices.Concat(registryRootsPEM, broken),
	} {
		if pool, err := registryRoots(bundle); err == nil || pool != nil {
			t.Errorf("%s: accepted", what)
		}
	}
}

func TestRegistryProxyNeedsItsRoots(t *testing.T) {
	defer func(pem []byte) {
		registryRootsPEM = pem
		if recover() == nil {
			t.Error("a proxy without its own roots")
		}
	}(registryRootsPEM)
	registryRootsPEM = nil
	newRegistryProxy(NewRedactor(nil))
}

// The test runs in a child process: the system roots are loaded once.
func TestRegistryProxyIgnoresImageRoots(t *testing.T) {
	const child = "LUX_TEST_REGISTRY_ROOTS_CHILD"
	if os.Getenv(child) == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$", "-test.v")
		cmd.Env = append(os.Environ(), child+"=1", "SSL_CERT_FILE="+filepath.Join(t.TempDir(), "ca.pem"))
		if out, err := cmd.CombinedOutput(); err != nil || !bytes.Contains(out, []byte("--- PASS: "+t.Name())) {
			t.Fatalf("%v\n%s", err, out)
		}
		return
	}
	own := newRegistryProxy(NewRedactor(nil))
	registry, storage := newRegistryFakes(t), newRegistryFakes(t)
	registry.proxy.ecr.TLSClientConfig.RootCAs = own.ecr.TLSClientConfig.RootCAs
	storage.proxy.s3.TLSClientConfig.RootCAs = own.s3.TLSClientConfig.RootCAs
	var image []byte
	for _, f := range []*registryFakes{registry, storage} {
		image = append(image, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: f.cert.Certificate[0]})...)
	}
	if err := os.WriteFile(os.Getenv("SSL_CERT_FILE"), image, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, f := range map[string]*registryFakes{"registry": registry, "storage": storage} {
		// Without roots of its own, a client does trust the impostor.
		conn, err := f.proxy.ecr.DialContext(t.Context(), "tcp", testRegistryHost+":443")
		if err != nil {
			t.Fatal(err)
		}
		if err := tls.Client(conn, &tls.Config{ServerName: testRegistryHost}).Handshake(); err != nil {
			t.Fatalf("%s: the image's roots are not in use: %v", name, err)
		}
		conn.Close()

		a := f.do("GET", "/v2/team/app/blobs/"+testDigest, "")
		ecr, s3 := f.seen()
		if a.status != 502 || a.ociError() != ociUnavailable || len(s3) != 0 || (name == "registry" && len(ecr) != 0) {
			t.Errorf("%s impostor: %v, %d requests to the registry and %d to storage", name, a, len(ecr), len(s3))
		}
	}
}
