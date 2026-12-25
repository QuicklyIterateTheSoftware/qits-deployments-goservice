package publicedge

import (
	"bufio"
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math/big"
	"net"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/yamux"
)

const (
	edgeHost  = "nodes.public.example.org"
	principal = "urn:qits:principal:application:qits-deployments-goservice"
)

// fakeEdge is the ingress' side of the protocol. serve has the control stream and its first line.
type fakeEdge struct {
	asker asker
	asked chan string // the principal and the first line of each session
}

func newFakeEdge(t *testing.T, alpn string, serve func(control net.Conn)) *fakeEdge {
	t.Helper()
	server, client, roots := certificates(t)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{server}, NextProtos: []string{alpn},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	f := &fakeEdge{asked: make(chan string, 8)}
	f.asker = asker{
		certificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &client, nil },
		roots:       roots, address: ln.Addr().String(), wait: 300 * time.Millisecond,
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go f.session(conn.(*tls.Conn), serve)
		}
	}()
	return f
}

func (f *fakeEdge) session(conn *tls.Conn, serve func(net.Conn)) {
	defer conn.Close()
	if conn.Handshake() != nil {
		return
	}
	cfg := yamux.DefaultConfig()
	cfg.LogOutput = io.Discard
	session, err := yamux.Server(conn, cfg)
	if err != nil {
		return
	}
	defer session.Close()
	control, err := session.AcceptStream()
	if err != nil {
		return
	}
	line, err := bufio.NewReader(control).ReadString('\n')
	if err != nil {
		return
	}
	f.asked <- conn.ConnectionState().PeerCertificates[0].URIs[0].String() + " " + strings.TrimSpace(line)
	serve(control)
}

func untilClosed(c net.Conn) { _, _ = io.Copy(io.Discard, c) }

func TestTheIngressIsAskedWithTheWorkloadCertificate(t *testing.T) {
	f := newFakeEdge(t, "public-ingress/1", func(c net.Conn) {
		_, _ = io.WriteString(c, `{"op":"goaway"}`+"\n"+
			`{"op":"status","status":{"startedAt":"2026-12-25T08:00:00Z","now":"2026-12-25T09:00:00Z","new":1,"paths":[`+
			`{"host":"nodes.public.example.org","path":"/join","principal":"application:nodes-control","live":true,"liveSince":"2026-12-25T08:00:05Z","sessions":2,"requests":123},`+
			`{"host":"nodes.public.example.org","path":"/other","principal":"application:other","live":false,"sessions":0,"requests":0}]}}`+"\n")
		untilClosed(c)
	})
	got, err := f.asker.ask(t.Context(), edgeHost)
	if err != nil {
		t.Fatal(err)
	}
	if asked := <-f.asked; asked != principal+` {"op":"status"}` {
		t.Errorf("asked %s", asked)
	}
	if len(got.Paths) != 2 || got.StartedAt.Hour() != 8 || got.Paths[0].Requests != 123 || !got.Paths[0].Live || got.Paths[0].LiveSince.Second() != 5 ||
		got.Paths[0].LastRequestAt != nil || got.Paths[1].Live || got.Paths[1].LiveSince != nil {
		t.Errorf("%+v", got)
	}
}

func TestAnIngressThatIgnoresTheQuestionIsUnsupported(t *testing.T) {
	f := newFakeEdge(t, "public-ingress/1", untilClosed)
	if _, err := f.asker.ask(t.Context(), edgeHost); !errors.Is(err, errUnsupported) {
		t.Fatal(err)
	}
}

func TestWhatIsNoAnswerIsAnError(t *testing.T) {
	sends := func(s string) func(net.Conn) {
		return func(c net.Conn) { _, _ = io.WriteString(c, s); untilClosed(c) }
	}
	for name, c := range map[string]struct {
		serve func(net.Conn)
		why   string
	}{
		"the session ends": {func(net.Conn) {}, ""},
		"no JSON":          {sends("no\n"), "cannot be read"},
		"no status":        {sends(`{"op":"status"}` + "\n"), "no status"},
		"without end":      {func(c net.Conn) { _, _ = c.Write(bytes.Repeat([]byte("x"), 2*maxAnswer)) }, "more than"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeEdge(t, "public-ingress/1", c.serve)
			f.asker.wait = 5 * time.Second
			if _, err := f.asker.ask(t.Context(), edgeHost); err == nil || errors.Is(err, errUnsupported) || !strings.Contains(err.Error(), c.why) {
				t.Fatal(err)
			}
		})
	}

	f := newFakeEdge(t, "h2", untilClosed)
	if _, err := f.asker.ask(t.Context(), edgeHost); err == nil || errors.Is(err, errUnsupported) {
		t.Errorf("another protocol: %v", err)
	}
	f = newFakeEdge(t, "public-ingress/1", untilClosed)
	if _, err := f.asker.ask(t.Context(), "elsewhere.example.org"); err == nil || errors.Is(err, errUnsupported) {
		t.Errorf("another host's certificate: %v", err)
	}
	f.asker.certificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &tls.Certificate{}, nil }
	if _, err := f.asker.ask(t.Context(), edgeHost); err == nil || errors.Is(err, errUnsupported) {
		t.Errorf("no certificate: %v", err)
	}
}

// Something that takes the connection and then says nothing at all is not an older ingress.
func TestAHangingIngressIsUnreachable(t *testing.T) {
	server, client, roots := certificates(t)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{server}, NextProtos: []string{"public-ingress/1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go untilClosed(conn)
		}
	}()
	a := asker{certificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &client, nil },
		roots: roots, address: ln.Addr().String(), wait: 100 * time.Millisecond}
	began := time.Now()
	if _, err := a.ask(t.Context(), edgeHost); err == nil || errors.Is(err, errUnsupported) {
		t.Fatal(err)
	}
	if took := time.Since(began); took > askWithin {
		t.Fatalf("it took %s", took)
	}
}

// certificates are those of the ingress and of this service, and the authority of both.
func certificates(t *testing.T) (server, client tls.Certificate, roots *x509.CertPool) {
	t.Helper()
	issue := func(leaf, parent *x509.Certificate, by *ecdsa.PrivateKey) tls.Certificate {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if by == nil {
			parent, by = leaf, key
		}
		leaf.NotBefore, leaf.NotAfter = time.Now().Add(-time.Minute), time.Now().Add(time.Hour)
		der, err := x509.CreateCertificate(rand.Reader, leaf, parent, &key.PublicKey, by)
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: parsed}
	}
	ca := issue(&x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}, nil, nil)
	by := ca.PrivateKey.(*ecdsa.PrivateKey)
	uri, err := url.Parse(principal)
	if err != nil {
		t.Fatal(err)
	}
	server = issue(&x509.Certificate{SerialNumber: big.NewInt(2), DNSNames: []string{edgeHost}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, ca.Leaf, by)
	client = issue(&x509.Certificate{SerialNumber: big.NewInt(3), URIs: []*url.URL{uri}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, ca.Leaf, by)
	roots = x509.NewCertPool()
	roots.AddCert(ca.Leaf)
	return server, client, roots
}
