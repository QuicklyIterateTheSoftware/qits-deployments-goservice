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
	"net/http/httputil"
	"net/url"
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

func TestMovePublicIngressBetweenPublicEndpointsAndRollback(t *testing.T) {
	h := newIngressHarness(t)
	epOld := h.ep
	epOld.mu.Lock()
	epOld.status.Status.Paths = []publicmgmt.PathStatus{
		{Host: "qits.public.wohlben.eu", Path: "/idp", Principal: "application:qits-idp", Live: true},
	}
	epOld.mu.Unlock()

	epNew, _ := startTestMgmtEndpoint(t)
	epFail, _ := startTestMgmtEndpoint(t)

	// Deploy public-ingress on edge-eu (standalone public-endpoint) and an ordinary service b on platform Swarm.
	h.runsIngress("1.0.0")
	h.spec("1.0.0", movable)
	h.announce(rel{app: "b", version: "1.0.0"})
	h.isNow("b", "1.0.0 ACTIVE")

	origURL, err := url.Parse(h.docker.Serve(t))
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(origURL)

	now := time.Now().UTC()
	fpOld, fpNew, fpFail := epOld.fp, epNew.fp, epFail.fp
	h.nodesSrv.handle(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/nodes/api/nodes":
			_ = json.NewEncoder(w).Encode([]nodescontrol.Node{
				{
					ID: "n-platform", Kind: nodescontrol.NodeKindNode, Target: "platform", Name: "platform",
					JoinedAt: &now, LastContactAt: &now,
					PublicAddresses: []nodescontrol.PublicAddress{{Address: "203.0.113.10"}},
				},
				{
					ID: "pe-edge-eu", Kind: nodescontrol.NodeKindPublicEndpoint, Target: "edge-eu", Name: "edge-eu",
					PublicAddresses: []nodescontrol.PublicAddress{{Address: "127.0.0.1"}},
					PublicEndpoint:  &nodescontrol.PublicEndpointStatus{ManagementPort: epOld.port, CertFingerprint: &fpOld},
				},
				{
					ID: "pe-edge-us", Kind: nodescontrol.NodeKindPublicEndpoint, Target: "edge-us", Name: "edge-us",
					PublicAddresses: []nodescontrol.PublicAddress{{Address: "127.0.0.1"}},
					PublicEndpoint:  &nodescontrol.PublicEndpointStatus{ManagementPort: epNew.port, CertFingerprint: &fpNew},
				},
				{
					ID: "pe-edge-fail", Kind: nodescontrol.NodeKindPublicEndpoint, Target: "edge-fail", Name: "edge-fail",
					PublicAddresses: []nodescontrol.PublicAddress{{Address: "127.0.0.1"}},
					PublicEndpoint:  &nodescontrol.PublicEndpointStatus{ManagementPort: epFail.port, CertFingerprint: &fpFail},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/nodes/api/swarms":
			_ = json.NewEncoder(w).Encode([]nodescontrol.Swarm{
				{
					ID: "swarm-1", LiveAt: &now, Abilities: []string{nodescontrol.AbilityLive},
					Nodes: []nodescontrol.SwarmNode{{ID: "sn-platform", Hostname: "platform", State: "ready", Node: &struct {
						ID string `json:"id"`
					}{ID: "n-platform"}}},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/nodes/api/shares":
			_ = json.NewEncoder(w).Encode(map[string]any{"shares": []any{}})
		default:
			proxy.ServeHTTP(w, r)
		}
	})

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

	// Ordinary service cannot move to a public-endpoint node.
	if _, _, err := h.e.Move(h.ctx, h.env.ID+":b", "edge-eu", false, "admin"); statusOf(t, err) != http.StatusConflict {
		t.Fatalf("expected 409 moving ordinary service to public-endpoint, got: %v", err)
	}

	// Moving public-ingress to a Swarm node is refused with 409 Conflict (qits-6061).
	if _, _, err := h.e.Move(h.ctx, h.env.ID+":public-ingress", "platform", false, "admin"); statusOf(t, err) != http.StatusConflict || !strings.Contains(err.Error(), "not a public-endpoint") {
		t.Fatalf("expected 409 moving public-ingress to Swarm node, got: %v", err)
	}

	// Start the public-ingress move from edge-eu to edge-us.
	dto, began, err := h.e.Move(h.ctx, h.env.ID+":public-ingress", "edge-us", false, "admin")
	if err != nil || !began || dto.Step != apigen.MoveStepChecking {
		t.Fatalf("Move start: dto=%+v began=%v err=%v", dto, began, err)
	}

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

	waitStep(stepRegistering)

	if !slices.Contains(testedPorts, 443) || !slices.Contains(testedPorts, 8443) {
		t.Fatalf("expected ports 443 and 8443 tested, got %v", testedPorts)
	}
	if !epNew.certPushed || !epNew.anchorPushed {
		t.Fatalf("expected cert & trust anchors pushed to edge-us: cert=%v anchors=%v", epNew.certPushed, epNew.anchorPushed)
	}

	// While in registering, edge-us doesn't have /idp yet -> move stays in registering.
	h.e.StepMove(h.ctx)
	if m, _ := h.e.openMove(h.ctx); m == nil || m.Step != stepRegistering {
		t.Fatalf("expected to stay in registering before paths appear, got %+v", m)
	}

	// Now /idp registers at edge-us -> move advances through switching -> draining -> ending -> done!
	epNew.mu.Lock()
	epNew.status.Status.Paths = []publicmgmt.PathStatus{
		{Host: "qits.public.wohlben.eu", Path: "/idp", Principal: "application:qits-idp", Live: true},
	}
	epNew.mu.Unlock()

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
	if curNode, err := store.New(h.pool).GetPublicIngressNode(h.ctx); err != nil || curNode != "edge-us" {
		t.Fatalf("expected pd_public_ingress_node=edge-us, got %q err=%v", curNode, err)
	}

	// Test rollback: move to edge-fail whose port 443 probe fails -> rolls back cleanly to edge-us!
	h.e.MoveTimes.Testing = 20 * time.Millisecond
	h.e.PublicReach = func(_ context.Context, host, address string, port int) error {
		return errors.New("connection refused")
	}

	if _, began, err := h.e.Move(h.ctx, h.env.ID+":public-ingress", "edge-fail", false, "admin"); err != nil || !began {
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
	if curNode, err := store.New(h.pool).GetPublicIngressNode(h.ctx); err != nil || curNode != "edge-us" {
		t.Fatalf("expected pd_public_ingress_node to remain edge-us after rollback, got %q err=%v", curNode, err)
	}

	// Refuses move if current pd_public_ingress_node does not point to an active public-endpoint.
	if err := store.New(h.pool).SetPublicIngressNode(h.ctx, ""); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.e.Move(h.ctx, h.env.ID+":public-ingress", "edge-eu", false, "admin"); statusOf(t, err) != http.StatusConflict {
		t.Fatalf("expected 409 when source is not a public-endpoint, got: %v", err)
	}
}

func TestDeployPublicIngressOnActivePublicEndpointAndObserverSkipsSwarm(t *testing.T) {
	h := newIngressHarness(t)
	h.runsIngress("1.0.0")
	h.runsIngress("2.0.0")

	h.ep.mu.Lock()
	pushed := h.ep.binaryPushed
	h.ep.mu.Unlock()
	if pushed != "2.0.0" {
		t.Fatalf("expected PUT /mgmt/binary for 2.0.0 on public-endpoint, got %q", pushed)
	}

	// Observer unconditionally skips Swarm observation for public-ingress (even with PublicIngress == nil),
	// never demoting it to GONE, and recovers a GONE row back to ACTIVE.
	h.e.PublicIngress = nil
	obs := &Observer{Engine: h.e}
	for range strikesToDemote + 1 {
		obs.ObserveOnce(h.ctx)
	}
	h.isNow("public-ingress", "2.0.0 ACTIVE")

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
