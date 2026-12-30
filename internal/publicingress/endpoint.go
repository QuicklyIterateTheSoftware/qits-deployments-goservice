package publicingress

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicmgmt"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// ActivePublicEndpoint returns the active standalone public-endpoint node if pd_public_ingress_node
// currently points to one. When nodes-control is not configured or pd_public_ingress_node points
// to a Swarm node (or ""), it returns (zero, false, nil).
func (s *Service) ActivePublicEndpoint(ctx context.Context) (nodescontrol.Node, bool, error) {
	if s.Pool == nil || s.Driver == nil || !s.Driver.HasNodes() {
		return nodescontrol.Node{}, false, nil
	}
	nodeName, err := store.New(s.Pool).GetPublicIngressNode(ctx)
	if err != nil {
		return nodescontrol.Node{}, false, err
	}
	if nodeName == "" {
		return nodescontrol.Node{}, false, nil
	}
	nodes, _, err := s.Driver.NodesClient().Nodes(ctx)
	if err != nil {
		return nodescontrol.Node{}, false, err
	}
	for _, n := range nodes {
		if n.IsPublicEndpoint() && (strings.EqualFold(n.Name, nodeName) || strings.EqualFold(n.Target, nodeName) || n.ID == nodeName) {
			return n, true, nil
		}
	}
	return nodescontrol.Node{}, false, nil
}

// nodeIPv4s resolves the public IPv4 address(es) of the active public ingress node from nodes-control.
// Returns (nil, nil) when nodes-control is not configured or no public IPv4 is recorded yet.
func (s *Service) nodeIPv4s(ctx context.Context, nodeName string) ([]string, error) {
	if s.Driver == nil || !s.Driver.HasNodes() {
		return nil, nil
	}
	nodes, _, err := s.Driver.NodesClient().Nodes(ctx)
	if err != nil {
		return nil, err
	}
	if nodeName != "" {
		for _, n := range nodes {
			if strings.EqualFold(n.Name, nodeName) || strings.EqualFold(n.Target, nodeName) || n.ID == nodeName {
				return n.IPv4Addresses(), nil
			}
		}
		return nil, nil
	}
	// Platform host (nodeName == ""): locate the node running in the platform's own swarm.
	estate, err := s.Driver.Estate(ctx)
	if err != nil {
		return nil, err
	}
	if own, ok := estate.Swarm(estate.Own); ok {
		for _, n := range estate.NodesIn(own) {
			if addrs := n.IPv4Addresses(); len(addrs) > 0 {
				return addrs, nil
			}
		}
	}
	return nil, nil
}

// PublicHosts returns all active <project>.public.<domain> FQDNs.
func (s *Service) PublicHosts(ctx context.Context) ([]string, error) {
	slugs, err := s.hostProjects(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(slugs))
	for _, slug := range slugs {
		out = append(out, Host(slug, s.Domain))
	}
	return out, nil
}

// EnsureEnrolled completes the one-time HMAC-verified enrollment and certificate fingerprint
// pinning for an unpinned public-endpoint node. If the node is already pinned, it returns it as-is.
func (s *Service) EnsureEnrolled(ctx context.Context, node nodescontrol.Node) (nodescontrol.Node, error) {
	if !node.IsPublicEndpoint() {
		return node, fmt.Errorf("%s is not a public-endpoint node", node.Name)
	}
	if node.PinnedFingerprint() != "" {
		return node, nil
	}
	if s.Mgmt == nil {
		return node, errors.New("public-endpoint management client is not configured")
	}
	nc := s.Driver.NodesClient()
	if nc == nil {
		return node, errors.New("nodes-control client is not configured")
	}
	addrs := node.IPv4Addresses()
	if len(addrs) == 0 {
		return node, fmt.Errorf("%s has no public IPv4 address", node.Name)
	}
	addr := publicmgmt.Address(addrs[0], node.ManagementPort())
	enr, err := s.Mgmt.Enroll(ctx, addr)
	if err != nil {
		return node, fmt.Errorf("enroll %s at %s: %w", node.Name, addr, err)
	}
	pinned, err := nc.PinPublicEndpoint(ctx, node.ID, enr.CertDER, enr.HMAC)
	if err != nil {
		return node, fmt.Errorf("pin %s in nodes-control: %w", node.Name, err)
	}
	if err := s.Mgmt.ConfirmEnroll(ctx, addr, pinned.PinnedFingerprint()); err != nil {
		s.log().Warn("public-endpoint was pinned in nodes-control, but DELETE /mgmt/enroll failed",
			"node", node.Name, "address", addr, "error", err)
	}
	s.log().Info("enrolled and pinned public-endpoint", "node", node.Name, "fingerprint", pinned.PinnedFingerprint())
	return pinned, nil
}

// SyncPublicEndpoint ensures node is enrolled, then pushes the current *.public.<domain> certificate,
// QITS_TRUST_ANCHORS, and (when desiredVersion is non-empty and differs) the signed public-ingress
// binary from qits-artifacts over port 8443 (public-ingress-mgmt/1).
func (s *Service) SyncPublicEndpoint(ctx context.Context, node nodescontrol.Node, desiredVersion string) (publicmgmt.StatusResponse, nodescontrol.Node, error) {
	if s.Mgmt == nil {
		return publicmgmt.StatusResponse{}, node, errors.New("public-endpoint management client is not configured")
	}
	pinned, err := s.EnsureEnrolled(ctx, node)
	if err != nil {
		return publicmgmt.StatusResponse{}, node, err
	}
	addrs := pinned.IPv4Addresses()
	if len(addrs) == 0 {
		return publicmgmt.StatusResponse{}, pinned, fmt.Errorf("%s has no public IPv4 address", pinned.Name)
	}
	addr := publicmgmt.Address(addrs[0], pinned.ManagementPort())
	fp := pinned.PinnedFingerprint()

	st, err := s.Mgmt.Status(ctx, addr, fp)
	if err != nil {
		return publicmgmt.StatusResponse{}, pinned, fmt.Errorf("status of %s at %s: %w", pinned.Name, addr, err)
	}

	changed := false

	// 1. Live certificate sync (*.public.<domain>).
	if s.Certs != nil && s.Certs.Client != nil && s.Domain != "" {
		cert, err := s.Certs.Client.PutOwn(ctx, spec.PublicIngressApplication, CertificateNames(s.Domain))
		if err != nil {
			return st, pinned, fmt.Errorf("fetch certificate for %s: %w", pinned.Name, err)
		}
		// Never overwrite an already-present certificate with a temporary one.
		if !(cert.Temporary && st.Certificate.Present) {
			if !st.Certificate.Present || swarm.CanonicalSerial(st.Certificate.Serial) != swarm.CanonicalSerial(cert.Serial) {
				if _, err := s.Mgmt.PutCertificate(ctx, addr, fp, cert.Chain, cert.Key); err != nil {
					return st, pinned, fmt.Errorf("push certificate to %s: %w", pinned.Name, err)
				}
				changed = true
				s.log().Info("pushed public TLS certificate to public-endpoint", "node", pinned.Name, "serial", cert.Serial)
			}
		}
	}

	// 2. Live trust anchors sync (QITS_TRUST_ANCHORS).
	if s.TrustAnchors != nil {
		anchors := strings.TrimSpace(s.TrustAnchors())
		if anchors != "" {
			wantSum := sha256.Sum256([]byte(anchors))
			wantHex := hex.EncodeToString(wantSum[:])
			if !st.TrustAnchors.Present || !strings.EqualFold(st.TrustAnchors.SHA256, wantHex) {
				if _, err := s.Mgmt.PutTrustAnchors(ctx, addr, fp, anchors); err != nil {
					return st, pinned, fmt.Errorf("push trust anchors to %s: %w", pinned.Name, err)
				}
				changed = true
				s.log().Info("pushed trust anchors to public-endpoint", "node", pinned.Name, "sha256", wantHex)
			}
		}
	}

	// 3. Signed binary update (when desiredVersion is requested and differs from running version).
	desiredVersion = strings.TrimSpace(desiredVersion)
	if desiredVersion != "" && st.Version != desiredVersion {
		if s.Artifacts == nil {
			return st, pinned, errors.New("qits-artifacts client is not configured for signed binary update")
		}
		arch := strings.TrimSpace(st.Arch)
		if arch == "" {
			arch = "amd64"
		}
		daemon := "public-ingress-linux-" + arch
		sigB64, err := s.Artifacts.DownloadDaemonSignature(ctx, daemon, desiredVersion)
		if err != nil {
			return st, pinned, fmt.Errorf("fetch signature for %s@%s: %w", daemon, desiredVersion, err)
		}
		rc, size, err := s.Artifacts.DownloadDaemon(ctx, daemon, desiredVersion)
		if err != nil {
			return st, pinned, fmt.Errorf("download %s@%s: %w", daemon, desiredVersion, err)
		}
		_, putErr := s.Mgmt.PutBinary(ctx, addr, fp, desiredVersion, arch, sigB64, rc, size)
		_ = rc.Close()
		if putErr != nil {
			return st, pinned, fmt.Errorf("push signed binary %s@%s to %s: %w", daemon, desiredVersion, pinned.Name, putErr)
		}
		changed = true
		s.log().Info("pushed signed public-ingress binary update to public-endpoint",
			"node", pinned.Name, "version", desiredVersion, "arch", arch)
	}

	if changed {
		if updated, err := s.Mgmt.Status(ctx, addr, fp); err == nil {
			st = updated
		}
	}
	return st, pinned, nil
}

// CheckPublicEndpoint reconciles the active public-endpoint node (if any) for live certificate
// renewals and trust-anchor updates, pausing while any move is open.
func (s *Service) CheckPublicEndpoint(ctx context.Context) {
	if s.Pool == nil || s.Mgmt == nil {
		return
	}
	if _, err := store.New(s.Pool).OpenMove(ctx); err == nil {
		return // paused during a move
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return
	}
	node, ok, err := s.ActivePublicEndpoint(ctx)
	if err != nil || !ok {
		return
	}
	if _, _, err := s.SyncPublicEndpoint(ctx, node, ""); err != nil {
		s.log().Warn("could not sync active public-endpoint", "node", node.Name, "error", err)
	}
}

// CheckPathsRegistered reports whether every live path at oldStatus is also live at newStatus.
// Returns (true, nil) when all live paths are covered, or (false, missing) listing the missing paths.
func CheckPathsRegistered(oldStatus, newStatus publicmgmt.RegisterStatus) (bool, []string) {
	liveNew := make(map[string]bool, len(newStatus.Paths))
	for _, p := range newStatus.Paths {
		if p.Live {
			liveNew[p.Host+"|"+p.Path+"|"+p.Principal] = true
		}
	}
	var missing []string
	for _, p := range oldStatus.Paths {
		if !p.Live {
			continue
		}
		k := p.Host + "|" + p.Path + "|" + p.Principal
		if !liveNew[k] {
			missing = append(missing, p.Host+p.Path+" ("+p.Principal+")")
		}
	}
	slices.Sort(missing)
	return len(missing) == 0, missing
}
