package deploy

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/big"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicmgmt"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

func TestPublicSessionHostInjectedForPublicEndpoints(t *testing.T) {
	h := newIngressHarness(t)
	h.ships("one", "1.0.0", "proj-1", "", joinPath)
	if got := h.handed("dev-one", domain.EnvPublicSessionHost); got != "sessions.ingress.public.wohlben.eu" {
		t.Fatalf("expected QITS_PUBLIC_SESSION_HOST=sessions.ingress.public.wohlben.eu, got %q", got)
	}
	h.ships("one", "1.0.1", "proj-1", "", "")
	if got := h.handed("dev-one", domain.EnvPublicSessionHost); got != "" {
		t.Fatalf("expected no QITS_PUBLIC_SESSION_HOST without public paths, got %q", got)
	}
}

type fakeMgmtEndpoint struct {
	addr         string
	port         int
	fp           string
	mu           sync.Mutex
	status       publicmgmt.StatusResponse
	certPushed   bool
	anchorPushed bool
	binaryPushed string
	close        func()
}

type plainNetConn struct{ net.Conn }
type tlsHandshakeListener struct{ net.Listener }

func (l tlsHandshakeListener) Accept() (net.Conn, error) {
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
		return plainNetConn{c}, nil
	}
}

func startTestMgmtEndpoint(t *testing.T) (*fakeMgmtEndpoint, tls.Certificate) {
	t.Helper()
	makeCert := func(cn string) (tls.Certificate, string) {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: cn},
			NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(der)
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}, hex.EncodeToString(sum[:])
	}
	srvCert, fp := makeCert("mgmt-host")
	cliCert, _ := makeCert("application:qits-deployments-goservice")

	ep := &fakeMgmtEndpoint{
		fp: fp,
		status: publicmgmt.StatusResponse{
			Version: "2026.1230.180000", Arch: "amd64", EgressLocked: true, Enrolled: true,
		},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /mgmt/status", func(w http.ResponseWriter, r *http.Request) {
		ep.mu.Lock()
		st := ep.status
		ep.mu.Unlock()
		_ = json.NewEncoder(w).Encode(st)
	})
	mux.HandleFunc("PUT /mgmt/certificate", func(w http.ResponseWriter, r *http.Request) {
		ep.mu.Lock()
		ep.certPushed = true
		ep.status.Certificate = publicmgmt.CertSummary{Present: true, Serial: "1"}
		ep.mu.Unlock()
		_ = json.NewEncoder(w).Encode(publicmgmt.CertSummary{Present: true, Serial: "1"})
	})
	mux.HandleFunc("PUT /mgmt/trust-anchors", func(w http.ResponseWriter, r *http.Request) {
		ep.mu.Lock()
		ep.anchorPushed = true
		ep.status.TrustAnchors = publicmgmt.TrustAnchorsSummary{Present: true, SHA256: "abc"}
		ep.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]string{"sha256": "abc"})
	})
	mux.HandleFunc("PUT /mgmt/binary", func(w http.ResponseWriter, r *http.Request) {
		ver := r.Header.Get("X-Qits-Version")
		ep.mu.Lock()
		ep.binaryPushed = ver
		ep.status.Version = ver
		ep.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(publicmgmt.BinaryResponse{Version: ver, Arch: "amd64", SHA256: "deadbeef"})
	})

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion: tls.VersionTLS13, NextProtos: []string{publicmgmt.ALPN},
		ClientAuth: tls.RequireAnyClientCert, Certificates: []tls.Certificate{srvCert},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: mux, TLSNextProto: make(map[string]func(*http.Server, *tls.Conn, http.Handler))}
	go func() { _ = srv.Serve(tlsHandshakeListener{ln}) }()
	t.Cleanup(func() { _ = srv.Close(); _ = ln.Close() })

	_, portStr, _ := net.SplitHostPort(ln.Addr().String())
	ep.port, _ = strconv.Atoi(portStr)
	ep.addr = ln.Addr().String()
	ep.close = func() { _ = srv.Close() }
	return ep, cliCert
}

func TestMovePublicIngressSwarmToPublicEndpointAndRollback(t *testing.T) {
	ep, cliCert := startTestMgmtEndpoint(t)
	h := newIngressHarness(t)
	h.atNodes("platform")
	h.certificates()

	// Deploy public-ingress and an ordinary service b on the platform Swarm node.
	h.spec("1.0.0", ingressFile)
	h.announce(rel{app: ingressApp, version: "1.0.0", project: "public", repoName: "public-ingress-goservice"})
	h.isNow("public-ingress", "1.0.0 ACTIVE")
	h.spec("1.0.0", movable)
	h.announce(rel{app: "b", version: "1.0.0"})
	h.isNow("b", "1.0.0 ACTIVE")

	// Add a public-endpoint node and public IPv4 on the platform node in fake nodes-control.
	nodesSrv := newPeerServer(t)
	fp := ep.fp
	now := time.Now().UTC()
	var nodesMu sync.Mutex
	ownSwarmID := h.homeOf("public-ingress").Swarm
	if ownSwarmID == "" {
		ownSwarmID = "swarm-1"
	}
	ownSvcID := h.homeOf("public-ingress").ID
	oldRemoved := false

	nodesSrv.handle(func(w http.ResponseWriter, r *http.Request) {
		nodesMu.Lock()
		defer nodesMu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/nodes/api/nodes":
			_ = json.NewEncoder(w).Encode([]nodescontrol.Node{
				{
					ID: "n-platform", Kind: nodescontrol.NodeKindNode, Target: "platform", Name: "platform",
					JoinedAt: &now, LastContactAt: &now,
					PublicAddresses: []nodescontrol.PublicAddress{{Address: "203.0.113.10"}},
				},
				{
					ID: "pe-edge", Kind: nodescontrol.NodeKindPublicEndpoint, Target: "edge-eu", Name: "edge-eu",
					PublicAddresses: []nodescontrol.PublicAddress{{Address: "127.0.0.1"}},
					PublicEndpoint:  &nodescontrol.PublicEndpointStatus{ManagementPort: ep.port, CertFingerprint: &fp},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/nodes/api/swarms":
			_ = json.NewEncoder(w).Encode([]nodescontrol.Swarm{
				{
					ID: ownSwarmID, LiveAt: &now, Abilities: []string{nodescontrol.AbilityLive},
					Nodes: []nodescontrol.SwarmNode{{ID: "sn-platform", Hostname: "platform", State: "ready", Node: &struct {
						ID string `json:"id"`
					}{ID: "n-platform"}}},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/nodes/api/shares":
			_ = json.NewEncoder(w).Encode(map[string]any{"shares": []any{}})
		case r.Method == http.MethodGet && r.URL.Path == "/nodes/api/services/"+ownSvcID:
			if oldRemoved {
				w.WriteHeader(http.StatusNotFound)
				_ = json.NewEncoder(w).Encode(map[string]string{"code": nodescontrol.CodeUnknownService})
				return
			}
			svcName, one := "dev-public-ingress", 1
			_ = json.NewEncoder(w).Encode(nodescontrol.Service{
				ID: ownSvcID, Swarm: ownSwarmID, Name: &svcName, State: "running", Running: &one, Live: &nodescontrol.Live{},
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/nodes/api/services/"+ownSvcID:
			oldRemoved = true
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	})

	h.e.Driver.Nodes.Client = nodescontrol.New(nodesSrv.URL, "", staticTokens{})
	h.e.PublicIngress.Certs = h.e.Certs
	h.e.PublicIngress.Mgmt = &publicmgmt.Client{Certificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &cliCert, nil }}
	h.e.PublicIngress.TrustAnchors = func() string { return "TRUST-ANCHORS" }

	// Fake qits-dns that follows pd_public_ingress_node.
	dnsSrv := newPeerServer(t)
	dnsSrv.handle(func(w http.ResponseWriter, r *http.Request) {
		node, _ := store.New(h.pool).GetPublicIngressNode(r.Context())
		target := h.e.PublicIngress.Target(node)
		_ = json.NewEncoder(w).Encode([]map[string]any{
			{
				"fqdn": "qits.public.wohlben.eu", "target": "cname",
				"answers": map[string]string{"zone": "CNAME " + target, "tunnel": "CNAME " + target, "overlay": "CNAME " + target},
			},
		})
	})
	h.e.DNS = &peers.DNSClient{BaseURL: dnsSrv.URL + "/dns/api", Tokens: staticTokens{}}
	h.e.MoveTimes = MoveTimes{
		Every: time.Millisecond, Silent: 5 * time.Second, Gap: 5 * time.Second, Tell: 5 * time.Second,
		Testing: 5 * time.Second, Registering: 5 * time.Second, Switching: 5 * time.Second,
		Draining: 10 * time.Millisecond, PublicDraining: 10 * time.Millisecond, Removing: 5 * time.Second,
	}

	var testedPorts []int
	h.e.PublicReach = func(_ context.Context, host, address string, port int) error {
		testedPorts = append(testedPorts, port)
		return nil
	}
	h.e.AskPublicStatus = func(_ context.Context, address, serverName string) (publicmgmt.RegisterStatus, error) {
		return publicmgmt.RegisterStatus{
			Paths: []publicmgmt.PathStatus{
				{Host: "qits.public.wohlben.eu", Path: "/idp", Principal: "application:qits-idp", Live: true},
			},
		}, nil
	}

	// Ordinary service cannot move to a public-endpoint node.
	if _, _, err := h.e.Move(h.ctx, h.env.ID+":b", "edge-eu", false, "admin"); err == nil || !strings.Contains(err.Error(), "public-endpoint") {
		t.Fatalf("expected refusal moving ordinary service to public-endpoint, got: %v", err)
	}

	// Start the public-ingress move to edge-eu.
	dto, began, err := h.e.Move(h.ctx, h.env.ID+":public-ingress", "edge-eu", false, "admin")
	if err != nil || !began || dto.Step != apigen.MoveStepChecking {
		t.Fatalf("Move start: dto=%+v began=%v err=%v", dto, began, err)
	}

	// Step through checking -> starting -> testing -> registering.
	waitStep := func(want string) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			h.e.StepMove(h.ctx)
			h.drain()
			m, err := h.e.openMove(h.ctx)
			if err == nil && m != nil && m.Step == want {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		m, _ := h.e.openMove(h.ctx)
		t.Fatalf("did not reach step %s; current=%+v", want, m)
	}

	// checking -> starting (via worker) -> testing -> registering.
	waitStep(stepRegistering)

	// Verify 443 and 8443 were tested and cert+anchors were pushed.
	if !slices.Contains(testedPorts, 443) || !slices.Contains(testedPorts, 8443) {
		t.Fatalf("expected ports 443 and 8443 tested, got %v", testedPorts)
	}
	if !ep.certPushed || !ep.anchorPushed {
		t.Fatalf("expected cert & trust anchors pushed: cert=%v anchors=%v", ep.certPushed, ep.anchorPushed)
	}

	// While in registering, new ingress doesn't have /idp yet -> move stays in registering.
	h.e.StepMove(h.ctx)
	if m, _ := h.e.openMove(h.ctx); m == nil || m.Step != stepRegistering {
		t.Fatalf("expected to stay in registering before paths appear, got %+v", m)
	}

	// Now /idp registers at the new public-endpoint -> move advances through switching -> draining -> ending -> done!
	ep.mu.Lock()
	ep.status.Status.Paths = []publicmgmt.PathStatus{
		{Host: "qits.public.wohlben.eu", Path: "/idp", Principal: "application:qits-idp", Live: true},
	}
	ep.mu.Unlock()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if !h.e.StepMove(h.ctx) {
			break
		}
		h.drain()
		time.Sleep(5 * time.Millisecond)
	}

	moves, err := h.e.Moves(h.ctx)
	if err != nil || len(moves) == 0 || moves[0].Step != apigen.MoveStepDone || moves[0].Result == nil || *moves[0].Result != apigen.MoveResultMoved {
		t.Fatalf("expected move done/moved, got %+v err=%v", moves, err)
	}
	if !oldRemoved {
		t.Fatal("expected old Swarm public-ingress copy to be removed in ending")
	}
	if curNode, err := store.New(h.pool).GetPublicIngressNode(h.ctx); err != nil || curNode != "edge-eu" {
		t.Fatalf("expected pd_public_ingress_node=edge-eu, got %q err=%v", curNode, err)
	}

	// Test rollback: move to another public-endpoint whose port 443 probe fails -> rolls back cleanly!
	ep2, _ := startTestMgmtEndpoint(t)
	fp2 := ep2.fp
	nodesSrv.handle(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/nodes/api/nodes" {
			_ = json.NewEncoder(w).Encode([]nodescontrol.Node{
				{
					ID: "pe-edge", Kind: nodescontrol.NodeKindPublicEndpoint, Target: "edge-eu", Name: "edge-eu",
					PublicAddresses: []nodescontrol.PublicAddress{{Address: "127.0.0.1"}},
					PublicEndpoint:  &nodescontrol.PublicEndpointStatus{ManagementPort: ep.port, CertFingerprint: &fp},
				},
				{
					ID: "pe-edge2", Kind: nodescontrol.NodeKindPublicEndpoint, Target: "edge-us", Name: "edge-us",
					PublicAddresses: []nodescontrol.PublicAddress{{Address: "127.0.0.1"}},
					PublicEndpoint:  &nodescontrol.PublicEndpointStatus{ManagementPort: ep2.port, CertFingerprint: &fp2},
				},
			})
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/nodes/api/swarms" {
			_ = json.NewEncoder(w).Encode([]nodescontrol.Swarm{
				{ID: ownSwarmID, LiveAt: &now, Abilities: []string{nodescontrol.AbilityLive}},
			})
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/nodes/api/shares" {
			_ = json.NewEncoder(w).Encode(map[string]any{"shares": []any{}})
			return
		}
		http.NotFound(w, r)
	})
	h.e.MoveTimes.Testing = 20 * time.Millisecond
	h.e.PublicReach = func(_ context.Context, host, address string, port int) error {
		return errors.New("connection refused")
	}

	if _, began, err := h.e.Move(h.ctx, h.env.ID+":public-ingress", "edge-us", false, "admin"); err != nil || !began {
		t.Fatalf("second Move start: began=%v err=%v", began, err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if !h.e.StepMove(h.ctx) {
			break
		}
		h.drain()
		time.Sleep(5 * time.Millisecond)
	}
	moves, err = h.e.Moves(h.ctx)
	if err != nil || len(moves) < 2 || moves[0].Step != apigen.MoveStepDone || moves[0].Result == nil || *moves[0].Result != apigen.MoveResultFailed {
		t.Fatalf("expected rollback move done/failed, got %+v err=%v", moves[0], err)
	}
	if curNode, err := store.New(h.pool).GetPublicIngressNode(h.ctx); err != nil || curNode != "edge-eu" {
		t.Fatalf("expected pd_public_ingress_node to remain edge-eu after rollback, got %q err=%v", curNode, err)
	}
}

func TestDeployPublicIngressOnActivePublicEndpointPushesSignedBinary(t *testing.T) {
	ep, cliCert := startTestMgmtEndpoint(t)
	h := newIngressHarness(t)
	h.atNodes("platform")
	h.certificates()

	// Seed active public-ingress on edge-eu (a standalone public-endpoint).
	h.spec("1.0.0", ingressFile)
	h.announce(rel{app: ingressApp, version: "1.0.0", project: "public", repoName: "public-ingress-goservice"})
	h.isNow("public-ingress", "1.0.0 ACTIVE")
	if err := store.New(h.pool).SetPublicIngressNode(h.ctx, "edge-eu"); err != nil {
		t.Fatal(err)
	}

	fp := ep.fp
	nodesSrv := newPeerServer(t)
	swarmDeployCalled := false
	nodesSrv.handle(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/nodes/api/nodes":
			_ = json.NewEncoder(w).Encode([]nodescontrol.Node{
				{
					ID: "pe-edge", Kind: nodescontrol.NodeKindPublicEndpoint, Target: "edge-eu", Name: "edge-eu",
					PublicAddresses: []nodescontrol.PublicAddress{{Address: "127.0.0.1"}},
					PublicEndpoint:  &nodescontrol.PublicEndpointStatus{ManagementPort: ep.port, CertFingerprint: &fp},
				},
			})
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/nodes/api/services/"):
			swarmDeployCalled = true
			http.Error(w, "unexpected swarm service deploy for public-endpoint", http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	})

	artifactsSrv := newPeerServer(t)
	artifactsSrv.handle(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, ".sig"):
			_, _ = w.Write([]byte("ZmFrZS1zaWc="))
		default:
			_, _ = w.Write([]byte("fake-public-ingress-binary"))
		}
	})

	h.e.Driver.Nodes.Client = nodescontrol.New(nodesSrv.URL, "", staticTokens{})
	h.e.PublicIngress.Certs = h.e.Certs
	h.e.PublicIngress.Mgmt = &publicmgmt.Client{Certificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &cliCert, nil }}
	h.e.PublicIngress.TrustAnchors = func() string { return "TRUST-ANCHORS" }
	h.e.PublicIngress.Artifacts = &peers.ArtifactsClient{BaseURL: artifactsSrv.URL + "/artifacts/api", Tokens: staticTokens{}}

	h.spec("2.0.0", ingressFile)
	h.announce(rel{app: ingressApp, version: "2.0.0", project: "public", repoName: "public-ingress-goservice"})
	h.isNow("public-ingress", "2.0.0 ACTIVE")

	if swarmDeployCalled {
		t.Fatal("expected public-ingress deploy on active public-endpoint not to touch Swarm")
	}
	ep.mu.Lock()
	pushed := ep.binaryPushed
	ep.mu.Unlock()
	if pushed != "2.0.0" {
		t.Fatalf("expected PUT /mgmt/binary for 2.0.0 on public-endpoint, got %q", pushed)
	}

	// Observer must NOT demote public-ingress to GONE while it is hosted on a public-endpoint
	// (no Swarm service exists), and must recover a GONE row back to ACTIVE.
	obs := &Observer{Engine: h.e}
	for range strikesToDemote + 1 {
		obs.ObserveOnce(h.ctx)
	}
	h.isNow("public-ingress", "2.0.0 ACTIVE")

	// Simulate an earlier GONE demotion and confirm Observer recovers it to ACTIVE.
	depRow, err := h.e.lastActive(h.ctx, ingressApp, h.env.ID, "")
	if err != nil || depRow == nil {
		t.Fatalf("lastActive: %v %v", depRow, err)
	}
	goneDetail := "[gone by observation]"
	nowGone := time.Now().UTC()
	if err := store.New(h.pool).UpdateDeploymentStatus(h.ctx, store.UpdateDeploymentStatusParams{
		ID: depRow.ID, Status: "GONE", Detail: &goneDetail, FinishedAt: &nowGone,
	}); err != nil {
		t.Fatal(err)
	}
	obs.ObserveOnce(h.ctx)
	h.isNow("public-ingress", "2.0.0 ACTIVE")
}
