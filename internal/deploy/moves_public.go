package deploy

// Move state machine for public-ingress between Swarm and standalone public-endpoint nodes
// (and between two public-endpoint nodes), per epic qits-5995:
//
//   checking -> starting -> testing (443 & 8443) -> registering (both IPv4s in sessions.ingress,
//   poll status until all live paths at old are live at new, up to 10 min) -> switching (point
//   public hosts to new node, wait for qits-dns) -> draining (6 min) -> ending (remove old IPv4
//   from sessions.ingress, stop old ingress) -> done.
//
// Any failure before ending rolls back cleanly (switching-back -> draining-back -> removing -> done).

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicmgmt"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

func (e *Engine) checkPublicIngressMove(ctx context.Context, p movePlan, estate swarm.Estate, deps []store.PdDeployment, mine *store.PdMove) (_ movePlan, already bool, _ error) {
	p.kind = moveKindPublicIngress
	if !p.tier.Designated {
		return p, false, domain.Conflict("public-ingress only runs in the platform's designated environment")
	}
	if e.PublicIngress == nil || e.PlatformDomain == "" {
		return p, false, domain.Conflict("this deployer is not configured to manage public-ingress")
	}
	if m, err := e.openMove(ctx); err != nil {
		return p, false, err
	} else if m != nil && (mine == nil || m.ID != mine.ID) {
		return p, false, domain.Conflictf("%s is being moved; one move at a time.", m.ApplicationName)
	}
	for _, d := range deps {
		if d.Status == "QUEUED" || d.Status == "STARTING" {
			return p, false, domain.Conflictf("A deployment of %s is under way.", p.app)
		}
	}

	service := domain.WireAlias(p.tier.Name, p.app)
	curPublicNode, err := store.New(e.Pool).GetPublicIngressNode(ctx)
	if err != nil {
		return p, false, err
	}
	p.fromPublicNode = curPublicNode

	// Determine source (public-endpoint or Swarm).
	if src, ok := findPublicEndpointByName(estate.Nodes, curPublicNode); ok {
		p.fromKind = nodescontrol.NodeKindPublicEndpoint
		p.fromNode = cmp.Or(src.Name, src.Target)
		p.from = swarm.Copy{Service: service}
		addrs := src.IPv4Addresses()
		if len(addrs) == 0 {
			return p, false, domain.Conflictf("%s has no public IPv4 address.", p.fromNode)
		}
		p.address = addrs[0]
	} else {
		p.fromKind = nodescontrol.NodeKindNode
		home := e.Driver.HomeOf(service)
		p.from = swarm.Copy{Service: service, Swarm: home.Swarm, ID: home.ID}
		if p.from.Swarm == "" {
			p.from.Swarm = estate.Own
		}
		if home.State != homes.Nodes || home.Service != service {
			return p, false, domain.Conflictf("%s is %s: nodes-control has to have it under this name before it can move (`qits deployments homes list`).", home.Service, home.State)
		}
		fromSwarm, known := estate.Swarm(p.from.Swarm)
		if !known {
			return p, false, notSaid(fmt.Errorf("nodes-control does not know the swarm %s now", p.from.Swarm))
		}
		p.fromNode = fromSwarm.NodeName()
		old, err := e.Driver.Copy(ctx, p.from)
		switch {
		case err != nil:
			return p, false, notSaid(err)
		case !old.Running:
			return p, false, domain.Conflictf("%s does not run on %s now, so there would be no way back.", p.app, p.fromNode)
		}
		for _, n := range estate.NodesIn(fromSwarm) {
			if addrs := n.IPv4Addresses(); len(addrs) > 0 {
				p.address = addrs[0]
				break
			}
		}
		if p.address == "" {
			return p, false, domain.Conflictf("%s has no public IPv4 address recorded in nodes-control.", p.fromNode)
		}
	}

	// Determine target (public-endpoint or Swarm).
	if p.node.IsPublicEndpoint() {
		p.toKind = nodescontrol.NodeKindPublicEndpoint
		p.toPublicNode = strings.ToLower(cmp.Or(p.node.Name, p.node.Target))
		if p.fromKind == nodescontrol.NodeKindPublicEndpoint && strings.EqualFold(p.fromPublicNode, p.toPublicNode) {
			return p, true, nil
		}
		addrs := p.node.IPv4Addresses()
		if len(addrs) == 0 {
			return p, false, domain.Conflictf("%s has no public IPv4 address.", p.node.Name)
		}
		p.toAddress = addrs[0]
		if p.node.PinnedFingerprint() == "" && (p.node.PublicEndpoint == nil || p.node.PublicEndpoint.EnrollExpiresAt == nil) {
			return p, false, domain.Conflictf("%s is not enrolled and has no active enrollment token.", p.node.Name)
		}
		if e.PublicIngress.Mgmt == nil {
			return p, false, domain.Conflict("this deployer has no public-endpoint management client configured")
		}
		p.to = swarm.Copy{Service: service}
	} else {
		p.toKind = nodescontrol.NodeKindNode
		there, hasSwarm := estate.SwarmOf(p.node.ID)
		if !hasSwarm {
			return p, false, domain.Conflictf("%s has no swarm. Create one first: qits nodes swarms create", p.node.Name)
		}
		if p.fromKind == nodescontrol.NodeKindNode && there.ID == p.from.Swarm {
			return p, true, nil
		}
		const fresh = time.Minute
		switch said := p.node.LastContactAt; {
		case p.node.JoinedAt == nil || said == nil:
			return p, false, domain.Conflict(p.node.Name + " has never answered.")
		case estate.Now.Sub(*said) > fresh:
			return p, false, domain.Conflictf("%s has not answered since %s.", p.node.Name, said.UTC().Format(time.RFC3339))
		case p.node.Maintenance != nil:
			return p, false, domain.Conflict(p.node.Name + " is in maintenance.")
		}
		if err := estate.Silent(there); err != nil {
			if there.LiveAt == nil {
				return p, false, notSaid(err)
			}
			return p, false, domain.Conflictf("%s has not answered since %s.", p.node.Name, there.LiveAt.UTC().Format(time.RFC3339))
		}
		addrs := p.node.IPv4Addresses()
		if len(addrs) == 0 {
			return p, false, domain.Conflictf("%s has no public IPv4 address recorded in nodes-control.", p.node.Name)
		}
		p.toAddress = addrs[0]
		p.to = swarm.Copy{Service: service, Swarm: there.ID}
		if there.ID == estate.Own {
			p.toPublicNode = ""
		} else {
			p.toPublicNode = strings.ToLower(cmp.Or(p.node.Name, p.node.Target))
		}
	}

	if p.node.Name == "" {
		p.node.Name = p.node.Target
	}
	return p, false, nil
}

func findPublicEndpointByName(nodes []nodescontrol.Node, name string) (nodescontrol.Node, bool) {
	if name == "" {
		return nodescontrol.Node{}, false
	}
	for _, n := range nodes {
		if n.IsPublicEndpoint() && (strings.EqualFold(n.Name, name) || strings.EqualFold(n.Target, name) || n.ID == name) {
			return n, true
		}
	}
	return nodescontrol.Node{}, false
}

func (e *Engine) takePublicIngressStep(ctx context.Context, m *store.PdMove) (next turn, known bool) {
	switch m.Step {
	case stepStarting:
		return e.publicMoveStarting(ctx, m), true
	case stepTesting:
		return e.publicMoveTesting(ctx, m), true
	case stepRegistering:
		return e.publicMoveRegistering(ctx, m), true
	case stepSwitching:
		return e.publicMoveSwitching(ctx, m), true
	case stepDraining:
		return e.publicMoveDraining(ctx, m), true
	case stepEnding:
		return e.publicMoveEnding(ctx, m), true
	case stepSwitchingBack:
		return e.publicMoveSwitchingBack(ctx, m), true
	case stepDrainingBack:
		if overdue(m, time.Now()) {
			next.to = stepRemoving
		}
		return next, true
	case stepRemoving:
		return e.publicMoveRemoving(ctx, m), true
	}
	return next, false
}

func (e *Engine) publicMoveNode(ctx context.Context, idOrName string) (nodescontrol.Node, error) {
	nc := e.Driver.NodesClient()
	if nc == nil {
		return nodescontrol.Node{}, errors.New("nodes-control is not configured")
	}
	nodes, _, err := nc.Nodes(ctx)
	if err != nil {
		return nodescontrol.Node{}, err
	}
	for _, n := range nodes {
		if n.ID == idOrName || strings.EqualFold(n.Name, idOrName) || strings.EqualFold(n.Target, idOrName) {
			return n, nil
		}
	}
	return nodescontrol.Node{}, fmt.Errorf("node %s not found in nodes-control", idOrName)
}

func (e *Engine) publicMoveStarting(ctx context.Context, m *store.PdMove) turn {
	fail := func(why string) turn { return turn{to: stepRemoving, reason: "starting: " + why} }

	if m.ToKind == nodescontrol.NodeKindPublicEndpoint {
		targetNode, err := e.publicMoveNode(ctx, m.Node)
		if err != nil {
			return silentOr(err, fail(err.Error()))
		}
		desiredVersion := ""
		if e.Artifacts != nil {
			arch := "amd64"
			if targetNode.PinnedFingerprint() != "" && e.PublicIngress.Mgmt != nil {
				if st, err := e.PublicIngress.Mgmt.Status(ctx, publicmgmt.Address(m.ToAddress, targetNode.ManagementPort()), targetNode.PinnedFingerprint()); err == nil && st.Arch != "" {
					arch = st.Arch
				}
			}
			if v, err := e.Artifacts.LatestSignedPublicIngress(ctx, arch); err == nil {
				desiredVersion = v
			}
		}
		st, _, err := e.PublicIngress.SyncPublicEndpoint(ctx, targetNode, desiredVersion)
		if err != nil {
			if overdue(m, time.Now()) {
				return fail(err.Error())
			}
			return turn{silent: err}
		}
		if !st.Certificate.Present || !st.TrustAnchors.Present {
			if overdue(m, time.Now()) {
				return fail("public-endpoint did not load certificate and trust anchors in time")
			}
			return turn{}
		}
		if desiredVersion != "" && st.Version != desiredVersion {
			if overdue(m, time.Now()) {
				return fail(fmt.Sprintf("public-endpoint stayed on version %s, expected %s", st.Version, desiredVersion))
			}
			return turn{} // waiting for public-ingress-updater.service to finish restarting
		}
		return turn{to: stepTesting}
	}

	// Target is a Swarm node (e.g. moving back to platform host during transition).
	v, err := e.Driver.CopyVerdict(ctx, newCopy(m), swarm.ServiceSpec{ImageRef: "the new public-ingress", ServiceName: m.Service}, m.WordStart)
	switch {
	case err != nil:
		return silentOr(err, fail(err.Error()))
	case v.Healthy:
		return turn{to: stepTesting}
	case v.Asked && !v.Pending:
		return fail(v.Why)
	case overdue(m, time.Now()):
		return fail("nodes-control has no result for the new public-ingress after " + e.stepTimeFor(*m, stepStarting).String())
	case v.Asked:
		return turn{}
	}
	var (
		svc      swarm.ServiceSpec
		declared spec.Spec
	)
	if m.FromKind == nodescontrol.NodeKindPublicEndpoint {
		svc, declared, err = e.publicIngressSpecForReturn(ctx, m)
	} else {
		svc, declared, err = e.runs(ctx, m)
	}
	if err != nil {
		return unlessRefused(err, fail(err.Error()))
	}
	if err := e.withCertificate(ctx, &svc, declared); err != nil {
		return silentOr(err, fail(err.Error()))
	}
	req, err := e.Driver.DefineCopy(ctx, svc, oldCopy(m), newCopy(m), false, m.WordStart)
	if err == nil {
		err = e.Driver.PutCopy(ctx, newCopy(m), req)
	}
	if err != nil {
		return silentOr(err, fail(err.Error()))
	}
	return turn{}
}

// publicIngressSpecForReturn builds the Swarm ServiceSpec for moving public-ingress back from a
// standalone public-endpoint (where no Swarm service currently exists) onto a mesh Swarm node.
func (e *Engine) publicIngressSpecForReturn(ctx context.Context, m *store.PdMove) (swarm.ServiceSpec, spec.Spec, error) {
	appID := domain.ApplicationKeyOf(&m.EnvironmentID, m.ApplicationName)
	tier, row, _, err := e.activeOf(ctx, appID, m.ApplicationName, m.EnvironmentID, "move", "a move", false)
	if err != nil {
		return swarm.ServiceSpec{}, spec.Spec{}, err
	}
	s, req, commit, err := e.declaredBy(ctx, row)
	if err != nil {
		return swarm.ServiceSpec{}, spec.Spec{}, domain.Conflict("what " + m.ApplicationName + "@" + tagOfRow(row) + " runs with is unknown, so it is not moved: " + err.Error())
	}
	project, err := e.projectOf(ctx, deref(req.ProjectID), m.ApplicationName, tier.ID)
	if err != nil {
		return swarm.ServiceSpec{}, spec.Spec{}, domain.Conflict("what " + m.ApplicationName + "@" + tagOfRow(row) + " runs with is unknown, so it is not moved: " + err.Error())
	}
	registryHost, err := domain.RegistryHost(e.PlatformDomain)
	if err != nil {
		return swarm.ServiceSpec{}, spec.Spec{}, err
	}
	imgName := s.Image
	if imgName == "" {
		imgName = m.ApplicationName
	}
	svc := e.specToDeploy(ctx, m.ApplicationName, tier, project, s, deref(req.Variant), commit, deref(req.RepoID))
	svc.ServiceName = domain.WireAlias(tier.Name, m.ApplicationName)
	svc.DeploymentID = row.ID
	svc.ImageRef = fmt.Sprintf("%s/%s/%s:%s", registryHost, e.ImageRepository, imgName, tagOfRow(row))
	svc.Routing = routingOf(m.ApplicationName, s)
	return svc, s, nil
}

func (e *Engine) publicMoveTesting(ctx context.Context, m *store.PdMove) turn {
	notYet := func(why string) turn {
		if !overdue(m, time.Now()) {
			return turn{}
		}
		return turn{to: stepRemoving, reason: "testing: " + why}
	}
	hosts, err := e.PublicIngress.PublicHosts(ctx)
	if err != nil {
		return turn{silent: err}
	}
	probeHost := publicingress.Host(domain.PlatformProject, e.PlatformDomain)
	if len(hosts) > 0 {
		probeHost = hosts[0]
	}
	for _, port := range []int{spec.PublicHTTPSPort, spec.PublicIngressPort} {
		if err := e.reachPublicPort(ctx, probeHost, m.ToAddress, port); err != nil {
			return notYet(fmt.Sprintf("%s:%d did not answer for %s: %s", m.ToAddress, port, probeHost, err))
		}
	}
	if m.ToKind == nodescontrol.NodeKindPublicEndpoint {
		targetNode, err := e.publicMoveNode(ctx, m.Node)
		if err != nil {
			return turn{silent: err}
		}
		st, err := e.PublicIngress.Mgmt.Status(ctx, publicmgmt.Address(m.ToAddress, targetNode.ManagementPort()), targetNode.PinnedFingerprint())
		if err != nil {
			return notYet(fmt.Sprintf("management status at %s failed: %s", m.ToAddress, err))
		}
		if !st.EgressLocked {
			return notYet(fmt.Sprintf("%s reports egressLocked=false", m.ToNode))
		}
		if !st.Certificate.Present || !st.TrustAnchors.Present {
			return notYet(fmt.Sprintf("%s is missing certificate or trust anchors", m.ToNode))
		}
	}
	return turn{to: stepRegistering}
}

func (e *Engine) publicMoveRegistering(ctx context.Context, m *store.PdMove) turn {
	hosts, err := e.PublicIngress.PublicHosts(ctx)
	if err != nil {
		return turn{silent: err}
	}
	probeHost := publicingress.Host(domain.PlatformProject, e.PlatformDomain)
	if len(hosts) > 0 {
		probeHost = hosts[0]
	}
	oldStatus, err := e.queryPublicIngressStatus(ctx, m.FromKind, m.FromNode, m.FromAddress, probeHost)
	if err != nil {
		return turn{silent: fmt.Errorf("old ingress %s status: %w", m.FromNode, err)}
	}
	newStatus, err := e.queryPublicIngressStatus(ctx, m.ToKind, m.Node, m.ToAddress, probeHost)
	if err != nil {
		if overdue(m, time.Now()) {
			return turn{to: stepRemoving, reason: fmt.Sprintf("registering: new ingress %s status failed: %s", m.ToNode, err)}
		}
		return turn{silent: fmt.Errorf("new ingress %s status: %w", m.ToNode, err)}
	}
	ok, missing := publicingress.CheckPathsRegistered(oldStatus, newStatus)
	if ok {
		return turn{to: stepSwitching}
	}
	if overdue(m, time.Now()) {
		return turn{to: stepRemoving, reason: "registering: live paths not registered at " + m.ToNode + ": " + strings.Join(missing, ", ")}
	}
	return turn{}
}

func (e *Engine) queryPublicIngressStatus(ctx context.Context, kind, nodeRef, ip, serverName string) (publicmgmt.RegisterStatus, error) {
	if kind == nodescontrol.NodeKindPublicEndpoint {
		node, err := e.publicMoveNode(ctx, nodeRef)
		if err != nil {
			return publicmgmt.RegisterStatus{}, err
		}
		st, err := e.PublicIngress.Mgmt.Status(ctx, publicmgmt.Address(ip, node.ManagementPort()), node.PinnedFingerprint())
		if err != nil {
			return publicmgmt.RegisterStatus{}, err
		}
		return st.Status, nil
	}
	if e.AskPublicStatus == nil {
		return publicmgmt.RegisterStatus{}, errors.New("public-ingress status client is not configured")
	}
	return e.AskPublicStatus(ctx, net.JoinHostPort(ip, strconv.Itoa(spec.PublicIngressPort)), serverName)
}

func (e *Engine) publicMoveSwitching(ctx context.Context, m *store.PdMove) turn {
	back := func(why string) turn { return turn{to: stepSwitchingBack, reason: "switching: " + why} }
	if err := store.New(e.Pool).SetPublicIngressNode(ctx, m.ToPublicNode); err != nil {
		return turn{silent: err}
	}
	leads, answer, err := e.publicHostsLeadTo(ctx, m.ToPublicNode, m.ToAddress)
	switch {
	case err != nil:
		return turn{silent: err}
	case leads:
		return turn{to: stepDraining}
	case overdue(m, time.Now()):
		return back("public hosts did not switch in qits-dns: " + answer)
	}
	return turn{}
}

func (e *Engine) publicHostsLeadTo(ctx context.Context, publicNode, address string) (bool, string, error) {
	hosts, err := e.PublicIngress.PublicHosts(ctx)
	if err != nil {
		return false, "", err
	}
	if len(hosts) == 0 {
		return true, "", nil
	}
	records, err := e.DNS.AllRecords(ctx)
	if err != nil {
		return false, "", err
	}
	targetCNAME := e.PublicIngress.Target(publicNode)
	for _, host := range hosts {
		i := slices.IndexFunc(records, func(r peers.DNSRecord) bool { return strings.EqualFold(r.FQDN, host) })
		if i < 0 {
			return false, host + " is not in qits-dns", nil
		}
		if !records[i].PointsToPublic(targetCNAME, address) {
			return false, records[i].String() + ", want " + targetCNAME + " or " + address, nil
		}
	}
	return true, "", nil
}

func (e *Engine) publicMoveDraining(ctx context.Context, m *store.PdMove) turn {
	back := func(why string) turn { return turn{to: stepSwitchingBack, reason: "draining: " + why} }
	hosts, err := e.PublicIngress.PublicHosts(ctx)
	if err != nil {
		return turn{silent: err}
	}
	probeHost := publicingress.Host(domain.PlatformProject, e.PlatformDomain)
	if len(hosts) > 0 {
		probeHost = hosts[0]
	}
	if err := e.reachPublicPort(ctx, probeHost, m.ToAddress, spec.PublicHTTPSPort); err != nil {
		return back(fmt.Sprintf("new ingress at %s:443 stopped answering during drain: %s", m.ToAddress, err))
	}
	if !overdue(m, time.Now()) {
		return turn{}
	}
	leads, answer, err := e.publicHostsLeadTo(ctx, m.ToPublicNode, m.ToAddress)
	switch {
	case err != nil:
		return turn{silent: err}
	case leads:
		return turn{to: stepEnding}
	default:
		return back("public hosts no longer lead to the new ingress: " + answer)
	}
}

func (e *Engine) publicMoveEnding(ctx context.Context, m *store.PdMove) turn {
	if m.ToKind == nodescontrol.NodeKindNode {
		if err := e.Driver.SettleMoved(ctx, newCopy(m), m.OwnSwarm, domain.ApplicationKeyOf(&m.EnvironmentID, m.ApplicationName), m.CreatedBy); err != nil {
			return turn{silent: fmt.Errorf("the new home could not be stored: %w", err)}
		}
	}
	if m.FromKind == nodescontrol.NodeKindNode && m.FromID != "" {
		return e.endCopy(ctx, m, oldCopy(m), turn{to: stepDone, result: resultMoved}, "the old public-ingress on "+m.FromNode)
	}
	return turn{to: stepDone, result: resultMoved}
}

func (e *Engine) publicMoveSwitchingBack(ctx context.Context, m *store.PdMove) turn {
	if err := store.New(e.Pool).SetPublicIngressNode(ctx, m.FromPublicNode); err != nil {
		return turn{silent: err}
	}
	leads, _, err := e.publicHostsLeadTo(ctx, m.FromPublicNode, m.FromAddress)
	switch {
	case err != nil:
		return turn{silent: err}
	case leads, overdue(m, time.Now()):
		return turn{to: stepDrainingBack}
	}
	return turn{}
}

func (e *Engine) publicMoveRemoving(ctx context.Context, m *store.PdMove) turn {
	failed := turn{to: stepDone, result: resultFailed}
	if m.ToKind == nodescontrol.NodeKindNode && m.ToSwarm != "" {
		return e.endCopy(ctx, m, newCopy(m), failed, "the new public-ingress on "+m.ToNode)
	}
	return failed
}

func (e *Engine) reachPublicPort(ctx context.Context, host, address string, port int) error {
	if e.PublicReach != nil {
		return e.PublicReach(ctx, host, address, port)
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := (&tls.Dialer{
		NetDialer: &net.Dialer{Timeout: 5 * time.Second},
		Config:    &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12, RootCAs: reachRoots},
	}).DialContext(ctx, "tcp", net.JoinHostPort(address, strconv.Itoa(port)))
	if err != nil {
		return err
	}
	return conn.Close()
}
