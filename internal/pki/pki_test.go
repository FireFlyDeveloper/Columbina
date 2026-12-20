package pki

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestInitCAAndMTLSHandshake(t *testing.T) {
	dir := t.TempDir()
	ca, err := InitOrLoadCA(dir, []string{"columbina.lan"})
	if err != nil {
		t.Fatalf("InitOrLoadCA: %v", err)
	}
	if ca.Fingerprint == "" {
		t.Fatal("expected non-empty CA fingerprint")
	}

	// Reload should produce identical CA fingerprint.
	ca2, err := InitOrLoadCA(dir, nil)
	if err != nil {
		t.Fatalf("reload CA: %v", err)
	}
	if ca2.Fingerprint != ca.Fingerprint {
		t.Fatalf("fingerprint changed across reload: %s != %s", ca2.Fingerprint, ca.Fingerprint)
	}

	csrPEM, keyPEM, err := GenerateWorkerCSR("worker-alpha")
	if err != nil {
		t.Fatalf("GenerateWorkerCSR: %v", err)
	}
	certPEM, serialHex, err := SignWorkerCSR(ca.Cert, ca.Key, csrPEM, "wrk_123", 24*time.Hour)
	if err != nil {
		t.Fatalf("SignWorkerCSR: %v", err)
	}
	if len(serialHex) != 32 {
		t.Fatalf("unexpected serial length: %d (%s)", len(serialHex), serialHex)
	}

	srvTLS, err := ServerTLSConfig(ca.CertPEM, ca.ServerCertPEM, ca.ServerKeyPEM)
	if err != nil {
		t.Fatalf("ServerTLSConfig: %v", err)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
			http.Error(w, "no verified client cert", http.StatusUnauthorized)
			return
		}
		leaf := r.TLS.VerifiedChains[0][0]
		if leaf.Subject.CommonName != "wrk_123" {
			http.Error(w, "wrong cn", http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = srvTLS
	srv.StartTLS()
	defer srv.Close()

	// Verified worker succeeds.
	workerTLS, err := WorkerMTLSConfig(ca.CertPEM, certPEM, keyPEM)
	if err != nil {
		t.Fatalf("WorkerMTLSConfig: %v", err)
	}
	cli := &http.Client{Transport: &http.Transport{TLSClientConfig: workerTLS}}
	resp, err := cli.Get(srv.URL)
	if err != nil {
		t.Fatalf("mTLS GET failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	// Client without cert fails middleware check.
	bootTLS, err := BootstrapTLSConfig(ca.CertPEM, "")
	if err != nil {
		t.Fatalf("BootstrapTLSConfig: %v", err)
	}
	bootCli := &http.Client{Transport: &http.Transport{TLSClientConfig: bootTLS}}
	resp2, err := bootCli.Get(srv.URL)
	if err != nil {
		t.Fatalf("bootstrap GET failed: %v", err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status without client cert = %d, want 401", resp2.StatusCode)
	}

	// Untrusted CA cert is rejected by server.
	rogueDir := t.TempDir()
	rogueCA, err := InitOrLoadCA(rogueDir, nil)
	if err != nil {
		t.Fatalf("rogue CA: %v", err)
	}
	rogueCSR, rogueKey, err := GenerateWorkerCSR("rogue")
	if err != nil {
		t.Fatalf("rogue CSR: %v", err)
	}
	rogueCert, _, err := SignWorkerCSR(rogueCA.Cert, rogueCA.Key, rogueCSR, "wrk_rogue", time.Hour)
	if err != nil {
		t.Fatalf("rogue sign: %v", err)
	}
	rogueTLS, err := WorkerMTLSConfig(ca.CertPEM, rogueCert, rogueKey)
	if err != nil {
		t.Fatalf("rogue WorkerMTLSConfig: %v", err)
	}
	rogueCli := &http.Client{Transport: &http.Transport{TLSClientConfig: rogueTLS}}
	if _, err := rogueCli.Get(srv.URL); err == nil {
		t.Fatal("expected rogue client certificate to fail TLS handshake")
	}

	// Ensure cert parses with ClientAuth EKU and TLS 1.3.
	parsed, err := ParseCertPEM(certPEM)
	if err != nil {
		t.Fatalf("ParseCertPEM: %v", err)
	}
	if len(parsed.ExtKeyUsage) != 1 || parsed.ExtKeyUsage[0] != x509.ExtKeyUsageClientAuth {
		t.Fatalf("unexpected ExtKeyUsage: %v", parsed.ExtKeyUsage)
	}
	if workerTLS.MinVersion != tls.VersionTLS13 {
		t.Fatalf("expected TLS 1.3 minimum")
	}
}
