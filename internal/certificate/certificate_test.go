package certificate

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
)

type token struct{}

func (token) Token(context.Context) (string, error) { return "t", nil }

func options() tlscert.Options {
	return tlscert.Options{
		URL: "https://certificates.qits.example.test/certificates/api/public-certificate", Tokens: token{},
		ServedHosts: []string{"x.qits.example.test"},
	}
}

func clearFiles(t *testing.T) {
	t.Helper()
	t.Setenv(tlscert.EnvCertFile, "")
	t.Setenv(tlscert.EnvKeyFile, "")
}

// writePair writes a self-signed certificate (serial 0x2a) and its key, and names them in the environment.
func writePair(t *testing.T) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(0x2a), Subject: pkix.Name{CommonName: "*.qits.example.test"},
		DNSNames:  []string{"*.qits.example.test"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(48 * time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(tlscert.EnvCertFile, certFile)
	t.Setenv(tlscert.EnvKeyFile, keyFile)
}

func TestFromEnvIsNilWhenNoFileIsNamed(t *testing.T) {
	clearFiles(t)
	h, err := FromEnv(options())
	if err != nil || h != nil {
		t.Fatalf("holder %v, err %v", h, err)
	}
	t.Setenv(tlscert.EnvCertFile, "  ")
	if h, err := FromEnv(options()); err != nil || h != nil {
		t.Fatalf("blank names count as none: %v %v", h, err)
	}
}

func TestFromEnvLoadsTheDeployersFiles(t *testing.T) {
	writePair(t)
	h, err := FromEnv(options())
	if err != nil {
		t.Fatal(err)
	}
	if h == nil || !h.Ready() || h.Serial() != "2a" {
		t.Fatalf("holder %v", h)
	}
}

func TestFromEnvRefusesAHalfPair(t *testing.T) {
	clearFiles(t)
	t.Setenv(tlscert.EnvCertFile, filepath.Join(t.TempDir(), "gone.crt"))
	if h, err := FromEnv(options()); err == nil {
		t.Fatalf("started with %v", h)
	}
}

func TestListenerDelegatesToTheHolder(t *testing.T) {
	writePair(t)
	h, err := FromEnv(options())
	if err != nil {
		t.Fatal(err)
	}
	l := Listener(h)
	if l.ConsumerID != ListenerID || len(l.Names) != 2 || l.Names[0] != tlscert.EventIssued || l.Names[1] != tlscert.EventExpiring {
		t.Fatalf("listener %+v", l)
	}
	// An event that does not decode is the holder's error, returned as it is.
	if err := l.Handle(context.Background(), nil, eventstream.Frame{Name: tlscert.EventIssued, Payload: "{"}); err == nil {
		t.Fatal("a broken payload was accepted")
	}
	// A valid event for a certificate the holder already holds asks for no fetch and is accepted.
	payload := `{"kind":"public","serial":"2a","names":["*.qits.example.test"]}`
	if err := l.Handle(context.Background(), nil, eventstream.Frame{Name: tlscert.EventIssued, Payload: payload}); err != nil {
		t.Fatal(err)
	}
	// Other names are ignored.
	if err := l.Handle(context.Background(), nil, eventstream.Frame{Name: "SomethingElse", Payload: "{"}); err != nil {
		t.Fatal(err)
	}
}
