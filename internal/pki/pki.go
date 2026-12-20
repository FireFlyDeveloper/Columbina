package pki

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	caCertFilename     = "ca.crt"
	caKeyFilename      = "ca.key"
	serverCertFilename = "server.crt"
	serverKeyFilename  = "server.key"
)

// LocalCA holds the coordinator's local Certificate Authority and TLS server identity.
type LocalCA struct {
	Cert          *x509.Certificate
	Key           crypto.Signer
	CertPEM       []byte
	KeyPEM        []byte
	ServerCertPEM []byte
	ServerKeyPEM  []byte
	Fingerprint   string
}

// InitOrLoadCA initializes a new ECDSA P-256 local CA and server certificate in dataDir
// if missing, or loads existing material from disk.
func InitOrLoadCA(dataDir string, extraSANs []string) (*LocalCA, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create pki dir: %w", err)
	}
	caCertPath := filepath.Join(dataDir, caCertFilename)
	caKeyPath := filepath.Join(dataDir, caKeyFilename)
	srvCertPath := filepath.Join(dataDir, serverCertFilename)
	srvKeyPath := filepath.Join(dataDir, serverKeyFilename)

	var caCertPEM, caKeyPEM []byte
	var caCert *x509.Certificate
	var caKey *ecdsa.PrivateKey
	var err error

	if fileExists(caCertPath) && fileExists(caKeyPath) {
		caCertPEM, err = os.ReadFile(caCertPath)
		if err != nil {
			return nil, fmt.Errorf("read ca cert: %w", err)
		}
		caKeyPEM, err = os.ReadFile(caKeyPath)
		if err != nil {
			return nil, fmt.Errorf("read ca key: %w", err)
		}
		caCert, err = ParseCertPEM(caCertPEM)
		if err != nil {
			return nil, fmt.Errorf("parse ca cert: %w", err)
		}
		caKey, err = parseECKeyPEM(caKeyPEM)
		if err != nil {
			return nil, fmt.Errorf("parse ca key: %w", err)
		}
	} else {
		caCert, caKey, caCertPEM, caKeyPEM, err = generateCA()
		if err != nil {
			return nil, err
		}
		if err := os.WriteFile(caCertPath, caCertPEM, 0o644); err != nil {
			return nil, fmt.Errorf("write ca cert: %w", err)
		}
		if err := os.WriteFile(caKeyPath, caKeyPEM, 0o600); err != nil {
			return nil, fmt.Errorf("write ca key: %w", err)
		}
	}

	var srvCertPEM, srvKeyPEM []byte
	if fileExists(srvCertPath) && fileExists(srvKeyPath) {
		srvCertPEM, err = os.ReadFile(srvCertPath)
		if err != nil {
			return nil, fmt.Errorf("read server cert: %w", err)
		}
		srvKeyPEM, err = os.ReadFile(srvKeyPath)
		if err != nil {
			return nil, fmt.Errorf("read server key: %w", err)
		}
	} else {
		srvCertPEM, srvKeyPEM, err = generateServerCert(caCert, caKey, extraSANs)
		if err != nil {
			return nil, err
		}
		if err := os.WriteFile(srvCertPath, srvCertPEM, 0o644); err != nil {
			return nil, fmt.Errorf("write server cert: %w", err)
		}
		if err := os.WriteFile(srvKeyPath, srvKeyPEM, 0o600); err != nil {
			return nil, fmt.Errorf("write server key: %w", err)
		}
	}

	fp, err := CAFingerprint(caCertPEM)
	if err != nil {
		return nil, err
	}

	return &LocalCA{
		Cert:          caCert,
		Key:           caKey,
		CertPEM:       caCertPEM,
		KeyPEM:        caKeyPEM,
		ServerCertPEM: srvCertPEM,
		ServerKeyPEM:  srvKeyPEM,
		Fingerprint:   fp,
	}, nil
}

func generateCA() (*x509.Certificate, *ecdsa.PrivateKey, []byte, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("generate ca key: %w", err)
	}
	serial, err := randomSerial()
	if err != nil {
		return nil, nil, nil, nil, err
	}
	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   "Columbina Local CA",
			Organization: []string{"Columbina"},
		},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(10 * 365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            1,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("create ca cert: %w", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return cert, key, certPEM, keyPEM, nil
}

func generateServerCert(caCert *x509.Certificate, caKey crypto.Signer, extraSANs []string) ([]byte, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("generate server key: %w", err)
	}
	serial, err := randomSerial()
	if err != nil {
		return nil, nil, err
	}

	dnsNames := map[string]struct{}{
		"localhost": {},
	}
	ipAddrs := map[string]net.IP{
		"127.0.0.1": net.ParseIP("127.0.0.1"),
		"::1":       net.ParseIP("::1"),
	}
	if hn, err := os.Hostname(); err == nil && hn != "" {
		dnsNames[hn] = struct{}{}
	}
	if ifaces, err := net.InterfaceAddrs(); err == nil {
		for _, addr := range ifaces {
			var ip net.IP
			switch v := addr.(type) {
			case *net.IPNet:
				ip = v.IP
			case *net.IPAddr:
				ip = v.IP
			}
			if ip != nil && !ip.IsLoopback() {
				ipAddrs[ip.String()] = ip
			}
		}
	}
	for _, san := range extraSANs {
		san = strings.TrimSpace(san)
		if san == "" {
			continue
		}
		if ip := net.ParseIP(san); ip != nil {
			ipAddrs[ip.String()] = ip
		} else {
			dnsNames[san] = struct{}{}
		}
	}

	dnsList := make([]string, 0, len(dnsNames))
	for d := range dnsNames {
		dnsList = append(dnsList, d)
	}
	ipList := make([]net.IP, 0, len(ipAddrs))
	for _, ip := range ipAddrs {
		ipList = append(ipList, ip)
	}

	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   "columbina-coordinator",
			Organization: []string{"Columbina"},
		},
		NotBefore:   now.Add(-5 * time.Minute),
		NotAfter:    now.Add(3 * 365 * 24 * time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:    dnsList,
		IPAddresses: ipList,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
	if err != nil {
		return nil, nil, fmt.Errorf("create server cert: %w", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, err
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM, nil
}

// GenerateWorkerCSR creates a new ECDSA P-256 private key and CSR for worker pairing.
func GenerateWorkerCSR(workerName string) (csrPEM, keyPEM []byte, err error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("generate worker key: %w", err)
	}
	tmpl := &x509.CertificateRequest{
		Subject: pkix.Name{
			CommonName:   workerName,
			Organization: []string{"Columbina Worker"},
		},
	}
	csrDER, err := x509.CreateCertificateRequest(rand.Reader, tmpl, key)
	if err != nil {
		return nil, nil, fmt.Errorf("create csr: %w", err)
	}
	csrPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csrDER})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, err
	}
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return csrPEM, keyPEM, nil
}

// SignWorkerCSR signs a worker CSR using the local CA, returning the client cert PEM and hex serial.
func SignWorkerCSR(caCert *x509.Certificate, caKey crypto.Signer, csrPEM []byte, workerID string, validity time.Duration) (certPEM []byte, serialHex string, err error) {
	block, _ := pem.Decode(csrPEM)
	if block == nil {
		return nil, "", errors.New("invalid CSR PEM")
	}
	csr, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil {
		return nil, "", fmt.Errorf("parse csr: %w", err)
	}
	if err := csr.CheckSignature(); err != nil {
		return nil, "", fmt.Errorf("invalid csr signature: %w", err)
	}
	serial, err := randomSerial()
	if err != nil {
		return nil, "", err
	}
	if validity <= 0 {
		validity = 365 * 24 * time.Hour
	}
	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   workerID,
			Organization: []string{"Columbina Worker"},
		},
		NotBefore:   now.Add(-5 * time.Minute),
		NotAfter:    now.Add(validity),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, csr.PublicKey, caKey)
	if err != nil {
		return nil, "", fmt.Errorf("sign worker cert: %w", err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return certPEM, FormatSerial(serial), nil
}

// FormatSerial formats a certificate serial number as lowercase hex.
func FormatSerial(serial *big.Int) string {
	return fmt.Sprintf("%032x", serial)
}

// CAFingerprint computes the colon-separated SHA-256 fingerprint of a PEM certificate.
func CAFingerprint(certPEM []byte) (string, error) {
	block, _ := pem.Decode(certPEM)
	if block == nil {
		return "", errors.New("invalid certificate PEM")
	}
	sum := sha256.Sum256(block.Bytes)
	raw := strings.ToUpper(hex.EncodeToString(sum[:]))
	parts := make([]string, 0, len(raw)/2)
	for i := 0; i < len(raw); i += 2 {
		parts = append(parts, raw[i:i+2])
	}
	return strings.Join(parts, ":"), nil
}

// NormalizeFingerprint strips colons and uppercases a SHA-256 fingerprint string.
func NormalizeFingerprint(fp string) string {
	s := strings.ToUpper(strings.TrimSpace(fp))
	s = strings.ReplaceAll(s, ":", "")
	s = strings.ReplaceAll(s, " ", "")
	return s
}

// ParseCertPEM decodes and parses a single PEM-encoded X.509 certificate.
func ParseCertPEM(certPEM []byte) (*x509.Certificate, error) {
	block, _ := pem.Decode(certPEM)
	if block == nil {
		return nil, errors.New("invalid certificate PEM")
	}
	return x509.ParseCertificate(block.Bytes)
}

func parseECKeyPEM(keyPEM []byte) (*ecdsa.PrivateKey, error) {
	block, _ := pem.Decode(keyPEM)
	if block == nil {
		return nil, errors.New("invalid key PEM")
	}
	if k, err := x509.ParseECPrivateKey(block.Bytes); err == nil {
		return k, nil
	}
	pk, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	eck, ok := pk.(*ecdsa.PrivateKey)
	if !ok {
		return nil, errors.New("private key is not ECDSA")
	}
	return eck, nil
}

// ServerTLSConfig returns a TLS 1.3 server config verifying client certs against the local CA when presented.
// Protected endpoints enforce mTLS via middleware so pairing endpoints remain reachable before a cert is issued.
func ServerTLSConfig(caCertPEM, serverCertPEM, serverKeyPEM []byte) (*tls.Config, error) {
	cert, err := tls.X509KeyPair(serverCertPEM, serverKeyPEM)
	if err != nil {
		return nil, fmt.Errorf("load server keypair: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caCertPEM) {
		return nil, errors.New("failed to append CA certificate")
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		ClientAuth:   tls.VerifyClientCertIfGiven,
		ClientCAs:    pool,
	}, nil
}

// WorkerMTLSConfig builds a TLS 1.3 client config pinning the local CA and presenting the worker's cert.
func WorkerMTLSConfig(caCertPEM, clientCertPEM, clientKeyPEM []byte) (*tls.Config, error) {
	cert, err := tls.X509KeyPair(clientCertPEM, clientKeyPEM)
	if err != nil {
		return nil, fmt.Errorf("load worker keypair: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caCertPEM) {
		return nil, errors.New("failed to append CA certificate")
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		RootCAs:      pool,
		Certificates: []tls.Certificate{cert},
	}, nil
}

// BootstrapTLSConfig builds a TLS 1.3 client config for initial pairing before the worker holds a client cert.
// If caCertPEM is supplied, the server certificate must chain to it. Otherwise if expectedFingerprint is supplied,
// the server's issuer/self-signed chain is checked via VerifyPeerCertificate against that SHA-256 fingerprint.
func BootstrapTLSConfig(caCertPEM []byte, expectedFingerprint string) (*tls.Config, error) {
	if len(caCertPEM) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caCertPEM) {
			return nil, errors.New("failed to append CA certificate")
		}
		return &tls.Config{
			MinVersion: tls.VersionTLS13,
			RootCAs:    pool,
		}, nil
	}
	expected := NormalizeFingerprint(expectedFingerprint)
	if expected == "" {
		// Initial LAN CA fetch before pinning; caller verifies returned CA fingerprint immediately.
		return &tls.Config{
			MinVersion:         tls.VersionTLS13,
			InsecureSkipVerify: true, //nolint:gosec // bootstrap-only before CA cert pinning
		}, nil
	}
	return &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true, //nolint:gosec // manually verified against expectedFingerprint below
		VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			for _, raw := range rawCerts {
				sum := sha256.Sum256(raw)
				if strings.ToUpper(hex.EncodeToString(sum[:])) == expected {
					return nil
				}
			}
			return errors.New("coordinator TLS certificate does not match pinned CA fingerprint")
		},
	}, nil
}

func randomSerial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 127)
	n, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, fmt.Errorf("generate serial: %w", err)
	}
	if n.Sign() <= 0 {
		n.SetInt64(1)
	}
	return n, nil
}

func fileExists(path string) bool {
	st, err := os.Stat(path)
	return err == nil && !st.IsDir()
}
