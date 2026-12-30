package publicingress

import (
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
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicmgmt"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

type staticToken string

func (s staticToken) Token(context.Context) (string, error) { return string(s), nil }

func migratedTestPool(t *testing.T) *db.Pool {
	t.Helper()
	ctx := t.Context()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := db.Migrate(ctx, pool, migrations.FS, db.MigrateOptions{}); err != nil {
		t.Fatal(err)
	}
	return pool
}

func TestSessionAddressesDuringMoveSteps(t *testing.T) {
	base := store.PdMove{FromAddress: "203.0.113.10", ToAddress: "185.194.142.86"}
	cases := []struct {
		step string
		want []string
	}{
		{"checking", []string{"203.0.113.10"}},
		{"starting", []string{"203.0.113.10"}},
		{"testing", []string{"203.0.113.10"}},
		{"registering", []string{"203.0.113.10", "185.194.142.86"}},
		{"switching", []string{"203.0.113.10", "185.194.142.86"}},
		{"draining", []string{"203.0.113.10", "185.194.142.86"}},
		{"switching-back", []string{"203.0.113.10", "185.194.142.86"}},
		{"draining-back", []string{"203.0.113.10", "185.194.142.86"}},
		{"ending", []string{"185.194.142.86"}},
		{"removing", []string{"203.0.113.10"}},
	}
	for _, tc := range cases {
		m := base
		m.Step = tc.step
		got := moveSessionAddresses(m)
		if !slices.Equal(got, tc.want) {
			t.Errorf("step %s: got %v, want %v", tc.step, got, tc.want)
		}
	}
}

func TestListEmitsSessionsIngress(t *testing.T) {
	pool := migratedTestPool(t)
	ctx := t.Context()
	if _, err := pool.Exec(ctx, `INSERT INTO pd_project (slug, project_id, present, supports_environments, event_id, occurred_at) VALUES ('public', 'p-pub', true, false, 'ev-1', now())`); err != nil {
		t.Fatal(err)
	}
	svc := &Service{
		Pool:     pool,
		Projects: &projects.Directory{Pool: pool},
		Domain:   "wohlben.eu",
		Served:   func(context.Context) ([]endpoints.Shown, error) { return nil, nil },
		SessionAddresses: func(context.Context, string) ([]string, error) {
			return []string{"203.0.113.10"}, nil
		},
	}

	// Normal state: single IPv4 under sessions.ingress.
	list, err := svc.List(ctx, Project)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list.Names) != 1 || list.Names[0].Name != SessionLabel || !slices.Equal(list.Names[0].Target.Addresses, []string{"203.0.113.10"}) {
		t.Fatalf("unexpected names: %+v", list.Names)
	}

	// During an open public-ingress move in registering: both old and new IPv4s appear.
	now := time.Now().UTC()
	if err := store.New(pool).InsertMove(ctx, store.InsertMoveParams{
		ID: "00000000-0000-4000-8000-000000000099", ApplicationName: "public-ingress",
		EnvironmentID: "env-1", EnvironmentName: "dev", Service: "dev-public-ingress",
		Node: "pe-1", FromNode: "platform", FromSwarm: "own", FromID: "svc-1",
		FromAddress: "203.0.113.10", ToNode: "edge-eu", ToSwarm: "", ToID: "to-1",
		OwnSwarm: "own", WordStart: "w1", WordName: "w2", WordBack: "w3",
		Step: "registering", StepSince: now, CreatedAt: now, CreatedBy: "admin",
		Kind: "public-ingress", FromKind: "node", ToKind: "public-endpoint",
		FromPublicNode: "", ToPublicNode: "edge-eu",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.New(pool).UpdateMove(ctx, store.UpdateMoveParams{
		ID: "00000000-0000-4000-8000-000000000099", Step: "registering", StepSince: now, ToAddress: "185.194.142.86",
	}); err != nil {
		t.Fatal(err)
	}

	list, err = svc.List(ctx, Project)
	if err != nil {
		t.Fatalf("List during registering: %v", err)
	}
	if len(list.Names) != 1 || list.Names[0].Name != SessionLabel || !slices.Equal(list.Names[0].Target.Addresses, []string{"203.0.113.10", "185.194.142.86"}) {
		t.Fatalf("unexpected names during registering: %+v", list.Names)
	}

	// During ending: only new IPv4 remains.
	if _, err := store.New(pool).UpdateMove(ctx, store.UpdateMoveParams{
		ID: "00000000-0000-4000-8000-000000000099", Step: "ending", StepSince: now, ToAddress: "185.194.142.86",
	}); err != nil {
		t.Fatal(err)
	}
	list, err = svc.List(ctx, Project)
	if err != nil {
		t.Fatalf("List during ending: %v", err)
	}
	if len(list.Names) != 1 || !slices.Equal(list.Names[0].Target.Addresses, []string{"185.194.142.86"}) {
		t.Fatalf("unexpected names during ending: %+v", list.Names)
	}
}

func TestCheckPathsRegistered(t *testing.T) {
	old := publicmgmt.RegisterStatus{
		Paths: []publicmgmt.PathStatus{
			{Host: "qits.public.wohlben.eu", Path: "/idp", Principal: "application:qits-idp", Live: true},
			{Host: "qits.public.wohlben.eu", Path: "/join", Principal: "application:nodes-control", Live: true},
			{Host: "qits.public.wohlben.eu", Path: "/dead", Principal: "application:old", Live: false},
		},
	}
	partial := publicmgmt.RegisterStatus{
		Paths: []publicmgmt.PathStatus{
			{Host: "qits.public.wohlben.eu", Path: "/idp", Principal: "application:qits-idp", Live: true},
		},
	}
	if ok, missing := CheckPathsRegistered(old, partial); ok || len(missing) != 1 || !strings.Contains(missing[0], "/join") {
		t.Fatalf("partial: ok=%v missing=%v", ok, missing)
	}
	full := publicmgmt.RegisterStatus{
		Paths: []publicmgmt.PathStatus{
			{Host: "qits.public.wohlben.eu", Path: "/idp", Principal: "application:qits-idp", Live: true},
			{Host: "qits.public.wohlben.eu", Path: "/join", Principal: "application:nodes-control", Live: true},
		},
	}
	if ok, missing := CheckPathsRegistered(old, full); !ok || len(missing) != 0 {
		t.Fatalf("full: ok=%v missing=%v", ok, missing)
	}
}

func testSelfSigned(t *testing.T, cn string) (tls.Certificate, []byte, string) {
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
type tlsAcceptListener struct{ net.Listener }

func (l tlsAcceptListener) Accept() (net.Conn, error) {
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

func TestEnsureEnrolledAndSyncPublicEndpoint(t *testing.T) {
	srvCert, srvDER, srvFP := testSelfSigned(t, "mgmt-host")
	cliCert, _, _ := testSelfSigned(t, "application:qits-deployments-goservice")

	tokenHash := sha256.Sum256([]byte("qits_pe_tok"))
	mac := hmac.New(sha256.New, tokenHash[:])
	mac.Write(srvDER)
	wantHMAC := hex.EncodeToString(mac.Sum(nil))

	var certPushed, anchorsPushed, binaryPushed, enrollConfirmed bool
	curVersion := "2026.1230.180000"

	mgmtMux := http.NewServeMux()
	mgmtMux.HandleFunc("POST /mgmt/enroll", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(publicmgmt.EnrollResponse{
			CertDER: base64.StdEncoding.EncodeToString(srvDER), CertFingerprint: srvFP, HMAC: wantHMAC, Version: curVersion,
		})
	})
	mgmtMux.HandleFunc("DELETE /mgmt/enroll", func(w http.ResponseWriter, r *http.Request) {
		enrollConfirmed = true
		w.WriteHeader(http.StatusNoContent)
	})
	mgmtMux.HandleFunc("GET /mgmt/status", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(publicmgmt.StatusResponse{
			Version: curVersion, Arch: "amd64", EgressLocked: true, Enrolled: enrollConfirmed,
			Certificate:  publicmgmt.CertSummary{Present: certPushed, Serial: "aa11"},
			TrustAnchors: publicmgmt.TrustAnchorsSummary{Present: anchorsPushed},
		})
	})
	mgmtMux.HandleFunc("PUT /mgmt/certificate", func(w http.ResponseWriter, r *http.Request) {
		certPushed = true
		_ = json.NewEncoder(w).Encode(publicmgmt.CertSummary{Present: true, Serial: "aa11"})
	})
	mgmtMux.HandleFunc("PUT /mgmt/trust-anchors", func(w http.ResponseWriter, r *http.Request) {
		anchorsPushed = true
		_ = json.NewEncoder(w).Encode(map[string]string{"sha256": "abc"})
	})
	mgmtMux.HandleFunc("PUT /mgmt/binary", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		binaryPushed = true
		curVersion = r.Header.Get("X-Qits-Version")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(publicmgmt.BinaryResponse{Version: curVersion, Arch: "amd64", SHA256: "deadbeef"})
	})

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion: tls.VersionTLS13, NextProtos: []string{publicmgmt.ALPN},
		ClientAuth: tls.RequireAnyClientCert, Certificates: []tls.Certificate{srvCert},
	})
	if err != nil {
		t.Fatal(err)
	}
	mgmtSrv := &http.Server{Handler: mgmtMux, TLSNextProto: make(map[string]func(*http.Server, *tls.Conn, http.Handler))}
	go func() { _ = mgmtSrv.Serve(tlsAcceptListener{ln}) }()
	defer mgmtSrv.Close()

	_, portStr, _ := net.SplitHostPort(ln.Addr().String())
	var port int
	_, _ = json.Marshal(portStr)
	for _, ch := range portStr {
		port = port*10 + int(ch-'0')
	}

	var pinnedCalled bool
	ncSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && r.URL.Path == "/nodes/api/public-endpoints/pe-1/pin" {
			pinnedCalled = true
			fp := srvFP
			_ = json.NewEncoder(w).Encode(nodescontrol.Node{
				ID: "pe-1", Kind: nodescontrol.NodeKindPublicEndpoint, Target: "edge-eu", Name: "edge-eu",
				PublicAddresses: []nodescontrol.PublicAddress{{Address: "127.0.0.1"}},
				PublicEndpoint:  &nodescontrol.PublicEndpointStatus{ManagementPort: port, CertFingerprint: &fp},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer ncSrv.Close()

	certsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"serial": "aa11", "names": []string{"*.public.wohlben.eu"}, "chain": "CERT", "key": "KEY", "temporary": false,
		})
	}))
	defer certsSrv.Close()

	artSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/artifacts/daemons/public-ingress-linux-amd64.sig/2026.1230.190000":
			_, _ = w.Write([]byte("c2lnbmF0dXJl\n"))
		case "/artifacts/daemons/public-ingress-linux-amd64/2026.1230.190000":
			_, _ = w.Write([]byte("signed-binary-bytes"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer artSrv.Close()

	driver := swarm.NewDriver(swarm.DefaultConfig())
	driver.UseNodes(&swarm.NodesHome{Client: nodescontrol.New(ncSrv.URL, "", staticToken("tok"))})

	exp := time.Now().Add(time.Hour)
	unpinnedNode := nodescontrol.Node{
		ID: "pe-1", Kind: nodescontrol.NodeKindPublicEndpoint, Target: "edge-eu", Name: "edge-eu",
		PublicAddresses: []nodescontrol.PublicAddress{{Address: "127.0.0.1"}},
		PublicEndpoint:  &nodescontrol.PublicEndpointStatus{ManagementPort: port, EnrollExpiresAt: &exp},
	}

	svc := &Service{
		Domain:       "wohlben.eu",
		Driver:       driver,
		Certs:        &certs.Manager{Client: &peers.CertificatesClient{PublicCertURL: certsSrv.URL, Tokens: staticToken("tok")}},
		Artifacts:    &peers.ArtifactsClient{BaseURL: artSrv.URL, Tokens: staticToken("tok")},
		Mgmt:         &publicmgmt.Client{Certificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &cliCert, nil }},
		TrustAnchors: func() string { return "TRUST-ANCHORS-PEM" },
	}

	st, pinned, err := svc.SyncPublicEndpoint(t.Context(), unpinnedNode, "2026.1230.190000")
	if err != nil {
		t.Fatalf("SyncPublicEndpoint: %v", err)
	}
	if !pinnedCalled || !enrollConfirmed || pinned.PinnedFingerprint() != srvFP {
		t.Fatalf("enrollment/pin failed: pinnedCalled=%v confirm=%v fp=%s", pinnedCalled, enrollConfirmed, pinned.PinnedFingerprint())
	}
	if !certPushed || !anchorsPushed || !binaryPushed || st.Version != "2026.1230.190000" {
		t.Fatalf("sync incomplete: cert=%v anchors=%v bin=%v version=%s", certPushed, anchorsPushed, binaryPushed, st.Version)
	}
}
