package publicmgmt

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"math/big"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

func selfSignedCert(t *testing.T, cn string) (tls.Certificate, []byte, string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(der)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}, der, hex.EncodeToString(sum[:])
}

type plainConn struct{ net.Conn }

type wrappedTLSListener struct{ net.Listener }

func (l wrappedTLSListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if tc, ok := c.(*tls.Conn); ok {
			if err := tc.Handshake(); err != nil {
				_ = tc.Close()
				continue
			}
		}
		return plainConn{c}, nil
	}
}

func startFakeMgmtServer(t *testing.T, serverCert tls.Certificate, handler http.Handler) string {
	t.Helper()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{ALPN},
		ClientAuth:   tls.RequireAnyClientCert,
		Certificates: []tls.Certificate{serverCert},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{
		Handler:      handler,
		TLSNextProto: make(map[string]func(*http.Server, *tls.Conn, http.Handler)),
	}
	go func() { _ = srv.Serve(wrappedTLSListener{ln}) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = ln.Close()
	})
	return ln.Addr().String()
}

func TestClientEnrollAndPinnedOperations(t *testing.T) {
	srvCert, srvDER, srvFP := selfSignedCert(t, "mgmt-host")
	cliCert, _, _ := selfSignedCert(t, "application:qits-deployments-goservice")

	tokenHash := sha256.Sum256([]byte("qits_pe_secret"))
	mac := hmac.New(sha256.New, tokenHash[:])
	mac.Write(srvDER)
	wantHMAC := hex.EncodeToString(mac.Sum(nil))

	var confirmCalled bool
	var gotCert, gotKey, gotAnchors string
	var gotBinVer, gotBinArch, gotBinSig string
	var gotBinBytes []byte

	mux := http.NewServeMux()
	mux.HandleFunc("POST /mgmt/enroll", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(EnrollResponse{
			CertDER:         base64.StdEncoding.EncodeToString(srvDER),
			CertFingerprint: srvFP,
			HMAC:            wantHMAC,
			Version:         "2026.1230.180000",
		})
	})
	mux.HandleFunc("DELETE /mgmt/enroll", func(w http.ResponseWriter, r *http.Request) {
		confirmCalled = true
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /mgmt/status", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(StatusResponse{
			Version:      "2026.1230.180000",
			Arch:         "amd64",
			EgressLocked: true,
			Enrolled:     true,
			Certificate:  CertSummary{Present: true, Serial: "abc"},
			TrustAnchors: TrustAnchorsSummary{Present: true, SHA256: "deadbeef"},
		})
	})
	mux.HandleFunc("PUT /mgmt/certificate", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			CertPem string `json:"certPem"`
			KeyPem  string `json:"keyPem"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		gotCert, gotKey = body.CertPem, body.KeyPem
		_ = json.NewEncoder(w).Encode(CertSummary{Present: true, Serial: "1234"})
	})
	mux.HandleFunc("PUT /mgmt/trust-anchors", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			AnchorsPem string `json:"anchorsPem"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		gotAnchors = body.AnchorsPem
		_ = json.NewEncoder(w).Encode(map[string]string{"sha256": "cafebabe"})
	})
	mux.HandleFunc("PUT /mgmt/binary", func(w http.ResponseWriter, r *http.Request) {
		gotBinVer = r.Header.Get("X-Qits-Version")
		gotBinArch = r.Header.Get("X-Qits-Arch")
		gotBinSig = r.Header.Get("X-Qits-Signature")
		gotBinBytes, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(BinaryResponse{Version: gotBinVer, Arch: gotBinArch, SHA256: "0123"})
	})

	addr := startFakeMgmtServer(t, srvCert, mux)
	c := &Client{
		Certificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &cliCert, nil },
	}
	ctx := context.Background()

	// 1. Enroll verifies certDer & certFingerprint against TLS leaf.
	enr, err := c.Enroll(ctx, addr)
	if err != nil {
		t.Fatalf("Enroll failed: %v", err)
	}
	if enr.CertFingerprint != srvFP || enr.HMAC != wantHMAC {
		t.Fatalf("unexpected enroll response: %+v", enr)
	}

	// 2. ConfirmEnroll over pinned connection.
	if err := c.ConfirmEnroll(ctx, addr, srvFP); err != nil {
		t.Fatalf("ConfirmEnroll failed: %v", err)
	}
	if !confirmCalled {
		t.Fatal("DELETE /mgmt/enroll was not called")
	}

	// 3. Wrong fingerprint is rejected on dial.
	wrongFP := strings.Repeat("0", 64)
	if _, err := c.Status(ctx, addr, wrongFP); err == nil || !strings.Contains(err.Error(), "does not match pinned") {
		t.Fatalf("expected fingerprint mismatch error, got: %v", err)
	}

	// 4. Status, PutCertificate, PutTrustAnchors, PutBinary succeed with pinned fingerprint.
	st, err := c.Status(ctx, addr, srvFP)
	if err != nil || st.Version != "2026.1230.180000" || st.Arch != "amd64" || !st.EgressLocked {
		t.Fatalf("Status: %+v, err=%v", st, err)
	}

	cs, err := c.PutCertificate(ctx, addr, srvFP, "CERT-PEM", "KEY-PEM")
	if err != nil || !cs.Present || cs.Serial != "1234" || gotCert != "CERT-PEM" || gotKey != "KEY-PEM" {
		t.Fatalf("PutCertificate: %+v, err=%v", cs, err)
	}

	sum, err := c.PutTrustAnchors(ctx, addr, srvFP, "ANCHORS-PEM")
	if err != nil || sum != "cafebabe" || gotAnchors != "ANCHORS-PEM" {
		t.Fatalf("PutTrustAnchors: %q, err=%v", sum, err)
	}

	binPayload := []byte("fake-elf-binary")
	br, err := c.PutBinary(ctx, addr, srvFP, "2026.1230.190000", "amd64", "c2ln", bytes.NewReader(binPayload), int64(len(binPayload)))
	if err != nil || br.Version != "2026.1230.190000" || gotBinVer != "2026.1230.190000" || gotBinArch != "amd64" || gotBinSig != "c2ln" || !bytes.Equal(gotBinBytes, binPayload) {
		t.Fatalf("PutBinary: %+v, err=%v", br, err)
	}
}

func TestClientEnrollRejectsMITMCertMismatch(t *testing.T) {
	srvCert, _, _ := selfSignedCert(t, "mgmt-host-real")
	_, otherDER, otherFP := selfSignedCert(t, "mgmt-host-spoofed")
	cliCert, _, _ := selfSignedCert(t, "application:qits-deployments-goservice")

	mux := http.NewServeMux()
	mux.HandleFunc("POST /mgmt/enroll", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(EnrollResponse{
			CertDER:         base64.StdEncoding.EncodeToString(otherDER),
			CertFingerprint: otherFP,
			HMAC:            strings.Repeat("a", 64),
			Version:         "2026.1230.180000",
		})
	})

	addr := startFakeMgmtServer(t, srvCert, mux)
	c := &Client{
		Certificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &cliCert, nil },
	}
	if _, err := c.Enroll(context.Background(), addr); err == nil || !strings.Contains(err.Error(), "does not match TLS server certificate") {
		t.Fatalf("expected MITM cert mismatch error, got: %v", err)
	}
}

func TestAddressDefaultPort(t *testing.T) {
	if got := Address("185.194.142.86", 0); got != "185.194.142.86:8443" {
		t.Fatalf("got %q", got)
	}
	if got := Address("185.194.142.86", 9443); got != "185.194.142.86:9443" {
		t.Fatalf("got %q", got)
	}
	if _, port, err := net.SplitHostPort(Address("203.0.113.10", 8443)); err != nil || port != "8443" {
		t.Fatalf("unexpected split: port=%q err=%v", port, err)
	}
}
