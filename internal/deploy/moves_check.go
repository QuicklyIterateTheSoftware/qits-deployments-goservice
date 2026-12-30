package deploy

// What a move asks before it begins (qits-5939), and the calls for it. The words of the refusals are those of the design.

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// devicesRange is what the tunnel leads phones and laptops to.
var devicesRange = netip.MustParsePrefix("10.231.0.0/16")

// neededForRepairs are the applications without which nobody could bring a node back. qits-dns is found as the resolver.
var neededForRepairs = []string{"qits-deployments-goservice", "nodes-control", "qits-idp-goservice", "qits-egress-goservice"}

const (
	servicePort  = 443
	databasePort = 5432
)

// movePlan is a move that nothing speaks against.
type movePlan struct {
	app            string
	tier           store.PdEnvironment
	kind           string // moveKindService or moveKindPublicIngress
	fromKind       string // node or public-endpoint
	toKind         string // node or public-endpoint
	fromPublicNode string // previous pd_public_ingress_node
	toPublicNode   string // target pd_public_ingress_node
	from, to       swarm.Copy
	fromNode       string
	node           nodescontrol.Node
	own            string // the platform's own swarm
	address        string // of the old copy (IPv4)
	toAddress      string // of the new copy (IPv4 for public-ingress)
}

// notSaid is the answer while something is not known: neither yes nor no.
func notSaid(err error) error {
	var h *domain.HTTPError
	if errors.As(err, &h) {
		return err
	}
	return domain.BadGateway("it is not known whether the service can move, and nothing was changed: " + err.Error())
}

// checkMove says whether an application's service can move to a node, by name or id. It changes nothing. already is that it
// runs there. mine is the move that asks once more, nil for a new one.
func (e *Engine) checkMove(ctx context.Context, applicationID, node string, mine *store.PdMove) (p movePlan, already bool, _ error) {
	if e.Driver == nil || !e.Driver.HasNodes() {
		return p, false, domain.Conflict("this deployer has no address of nodes-control")
	}
	envID, app, err := parseApplicationID(applicationID, false)
	if err != nil {
		return p, false, err
	}
	if envID == nil {
		return p, false, domain.NotFound(applicationID + " names no environment")
	}
	p.app = app
	q := store.New(e.Pool)
	deps, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{ApplicationName: app, EnvironmentID: envID})
	if err != nil {
		return p, false, err
	}
	if len(deps) == 0 {
		return p, false, domain.NotFound("nothing has ever been deployed for " + applicationID + ", so there is nothing to move")
	}
	if p.tier, err = q.GetEnvironmentByID(ctx, *envID); errors.Is(err, pgx.ErrNoRows) {
		return p, false, domain.NotFound("No such environment: " + *envID)
	} else if err != nil {
		return p, false, err
	}

	estate, err := e.Driver.Estate(ctx)
	if err != nil {
		return p, false, notSaid(err)
	}
	i := slices.IndexFunc(estate.Nodes, func(n nodescontrol.Node) bool { return n.ID == node })
	if i < 0 {
		i = slices.IndexFunc(estate.Nodes, func(n nodescontrol.Node) bool { return n.Target == node || n.Name == node })
	}
	if i < 0 || node == "" {
		return p, false, domain.NotFoundf("No such node: %s (`qits nodes list`)", node)
	}
	p.node, p.own = estate.Nodes[i], estate.Own
	p.kind, p.fromKind, p.toKind = moveKindService, nodescontrol.NodeKindNode, nodescontrol.NodeKindNode

	if p.app == spec.PublicIngressApplication {
		return e.checkPublicIngressMove(ctx, p, estate, deps, mine)
	}
	if p.node.IsPublicEndpoint() {
		return p, false, domain.Conflictf("%s is a public-endpoint node and only runs %s.", p.node.Name, spec.PublicIngressApplication)
	}

	// The service as it runs.
	service := domain.WireAlias(p.tier.Name, app)
	home := e.Driver.HomeOf(service)
	p.from = swarm.Copy{Service: service, Swarm: home.Swarm, ID: home.ID}
	if p.from.Swarm == "" {
		p.from.Swarm = estate.Own
	}
	there, hasSwarm := estate.SwarmOf(p.node.ID)
	if home.State == homes.Nodes && hasSwarm && there.ID == p.from.Swarm {
		return p, true, nil
	}
	if m, err := e.openMove(ctx); err != nil {
		return p, false, err
	} else if m != nil && (mine == nil || m.ID != mine.ID) {
		return p, false, domain.Conflictf("%s is being moved; one move at a time.", m.ApplicationName)
	}
	for _, d := range deps {
		if d.Status == "QUEUED" || d.Status == "STARTING" {
			return p, false, domain.Conflictf("A deployment of %s is under way.", app)
		}
	}
	if home.State != homes.Nodes || home.Service != service {
		return p, false, domain.Conflictf("%s is %s: nodes-control has to have it under this name before it can move (`qits deployments homes list`).", home.Service, home.State)
	}
	from, known := estate.Swarm(p.from.Swarm)
	if !known {
		return p, false, notSaid(fmt.Errorf("nodes-control does not know the swarm %s now", p.from.Swarm))
	}
	p.fromNode = from.NodeName()
	svc, declared, _, _, err := e.runningAs(ctx, applicationID, e.resolveActiveForAction)
	if err != nil {
		return p, false, err
	}

	if why, err := e.staysWhere(ctx, p, svc, declared); err != nil {
		return p, false, err
	} else if why != "" {
		return p, false, domain.Conflict(why)
	}
	if !hasSwarm {
		return p, false, domain.Conflictf("%s has no swarm. Create one first: qits nodes swarms create", p.node.Name)
	}
	p.to = swarm.Copy{Service: service, Swarm: there.ID}
	if why, err := cannotTake(estate, p, there, from, declared); err != nil {
		return p, false, err
	} else if why != "" {
		return p, false, domain.Conflict(why)
	}
	return p, false, e.compareMove(ctx, &p, svc)
}

// staysWhere is why a service cannot leave its node at all, "" when it can.
func (e *Engine) staysWhere(ctx context.Context, p movePlan, svc swarm.ServiceSpec, declared spec.Spec) (string, error) {
	own, err := e.isOwnService(ctx, p.from.Service)
	if err != nil {
		return "", notSaid(err)
	}
	if own || slices.Contains(neededForRepairs, p.app) || e.isResolver(p.app, declared) {
		return fmt.Sprintf("The platform needs %s on %s to repair itself, so it stays there.", p.app, p.fromNode), nil
	}
	volumes, paths, err := e.Driver.MountsOf(ctx, p.from)
	switch {
	case err != nil:
		return "", notSaid(err)
	case len(volumes) == 1:
		return fmt.Sprintf("%s keeps data on %s, in the volume %s, so it stays there.", p.app, p.fromNode, volumes[0]), nil
	case len(volumes) > 1:
		return fmt.Sprintf("%s keeps data on %s, in the volumes %s, so it stays there.", p.app, p.fromNode, strings.Join(volumes, ", ")), nil
	case len(paths) > 0:
		return fmt.Sprintf("%s uses %s of %s, so it stays there.", p.app, strings.Join(paths, ", "), p.fromNode), nil
	case len(svc.Volumes) > 0 || len(svc.Binds) > 0:
		return fmt.Sprintf("The settings of %s changed since its last deployment: redeploy it first.", p.app), nil
	case e.Driver.OldFirst(svc):
		return fmt.Sprintf("Only one copy of %s may run (update_order: stop-first), so it cannot move without a break.", p.app), nil
	case len(svc.Publishes) > 0 || declared.PublicIngress:
		return fmt.Sprintf("%s has ports of %s itself, which nobody would find on another node, so it stays there.", p.app, p.fromNode), nil
	case svc.Exposure == spec.ExposureIsolated || !svc.Access.ServesTLS():
		return fmt.Sprintf("%s serves no TLS by a name of its own, so nobody could reach it on another node.", p.app), nil
	}
	return "", nil
}

// cannotTake is why the node cannot have the service, "" when it can.
func cannotTake(estate swarm.Estate, p movePlan, there, from nodescontrol.Swarm, declared spec.Spec) (string, error) {
	name := p.node.Name
	const fresh = time.Minute // a node calls every few seconds
	switch said := p.node.LastContactAt; {
	case p.node.JoinedAt == nil || said == nil:
		return name + " has never answered.", nil
	case estate.Now.Sub(*said) > fresh:
		return fmt.Sprintf("%s has not answered since %s.", name, said.UTC().Format(time.RFC3339)), nil
	case p.node.Maintenance != nil:
		return name + " is in maintenance.", nil
	}
	if err := estate.Silent(there); err != nil {
		if there.LiveAt == nil {
			return "", notSaid(err)
		}
		return fmt.Sprintf("%s has not answered since %s.", name, there.LiveAt.UTC().Format(time.RFC3339)), nil
	}
	for _, old := range estate.NodesIn(from) {
		switch was, is := old.Architecture(), p.node.Architecture(); {
		case was == "" || is == "":
			return "", notSaid(fmt.Errorf("nodes-control does not say the architecture of %s and %s", old.Name, name))
		case was != is:
			return fmt.Sprintf("%s is built for %s, and %s is %s.", p.app, was, name, is), nil
		}
	}
	if there.ID == estate.Own {
		return "", nil // everything else of the platform is there, and reaches it as before
	}
	share, err := estate.ShareOf(there)
	if err != nil {
		if len(estate.Shares) > 0 && slices.ContainsFunc(estate.Shares, func(s nodescontrol.Share) bool { return s.Node.ID == p.node.ID }) {
			return err.Error() + ".", nil // several
		}
		return fmt.Sprintf("%s shares no network, so nobody could reach %s there: qits nodes shares set", name, p.app), nil
	}
	subnet, err := netip.ParsePrefix(share.Subnet)
	switch {
	case err != nil:
		return "", notSaid(fmt.Errorf("the shared network of %s has the subnet %q, which cannot be read", name, share.Subnet))
	case !devicesRange.Contains(subnet.Addr()) || subnet.Bits() < devicesRange.Bits():
		return fmt.Sprintf("The network of %s is outside of %s, so phones and laptops could not reach %s there.", name, devicesRange, p.app), nil
	case !slices.Contains(share.Ports, servicePort):
		return fmt.Sprintf("Nobody could reach %s on %s: port %d of %s is not open there.", p.app, name, servicePort, share.Network), nil
	}
	own, _ := estate.Swarm(estate.Own)
	platform, err := estate.ShareOf(own)
	if err != nil {
		return fmt.Sprintf("%s could not reach the platform from %s: %s.", p.app, name, err), nil
	}
	if !platform.UsedBy(p.node.ID) {
		return fmt.Sprintf("%s does not use the network of %s, so %s could not reach the platform there: qits nodes shares use", name, own.NodeName(), p.app), nil
	}
	for _, other := range estate.Nodes {
		if !other.IsPublicEndpoint() && other.JoinedAt != nil && other.ID != p.node.ID && !share.UsedBy(other.ID) {
			return fmt.Sprintf("%s does not use the network of %s, so it could not reach %s there: qits nodes shares use", other.Name, name, p.app), nil
		}
	}
	if usesDatabase(declared) && !platform.PortOpenTo(databasePort, p.node.ID) {
		return fmt.Sprintf("%s uses the database, and %s may not reach it (port %d of %s is not open there): qits nodes shares set", p.app, name, databasePort, platform.Network), nil
	}
	return "", nil
}

func usesDatabase(declared spec.Spec) bool {
	return slices.ContainsFunc(declared.Resources, func(r spec.ResourceSpec) bool {
		return r.Type == spec.ResourcePostgres || r.Type == spec.ResourcePostgresMonitor
	})
}

// settingsAreLive refuses a service whose settings are not those that its deployment gave to what runs.
func (e *Engine) settingsAreLive(ctx context.Context, svc swarm.ServiceSpec, app, fromNode string) error {
	now, err := e.Driver.Compare(ctx, svc)
	switch {
	case err != nil:
		return notSaid(err)
	case now.Problem != nil && *now.Problem != "" || now.Found == nil || now.ReplacesTasks == nil:
		return notSaid(errors.New("nodes-control did not compare the settings with what runs"))
	case !*now.Found:
		return notSaid(fmt.Errorf("%s has no service %s", fromNode, svc.ServiceName))
	case *now.ReplacesTasks:
		return domain.Conflictf("The settings of %s changed since its last deployment: redeploy it first.", app)
	}
	return nil
}

// compareMove asks nodes-control and qits-dns: whether what runs is what its deployment made, and whether the node has
// room. It sets the address of the old copy.
func (e *Engine) compareMove(ctx context.Context, p *movePlan, svc swarm.ServiceSpec) error {
	if err := e.settingsAreLive(ctx, svc, p.app, p.fromNode); err != nil {
		return err
	}
	old, err := e.Driver.Copy(ctx, p.from)
	switch {
	case err != nil:
		return notSaid(err)
	case !old.Running:
		return domain.Conflictf("%s does not run on %s now, so there would be no way back.", p.app, p.fromNode)
	case old.Address == "":
		return notSaid(fmt.Errorf("nodes-control did not say which address %s has", p.from.Service))
	}
	p.address = old.Address
	records, err := e.DNS.Records(ctx, p.app, p.tier.Name)
	if err != nil {
		return notSaid(err)
	}
	if len(records) == 0 {
		return domain.Conflictf("qits-dns has no name that leads to %s itself, so nobody could reach it on another node.", p.app)
	}
	for _, r := range records {
		if !r.Everywhere(p.address) {
			return domain.Conflictf("The name of %s does not lead to it now (%s, not %s), so nobody could see whether it goes over.", p.app, r, p.address)
		}
	}
	// The certificate is not asked for here: a comparison only wants to know that it comes with its content.
	there := svc
	there.Resources = append(slices.Clone(svc.Resources), swarm.ResourceBinding{Name: domain.CertificateResource, CertPEM: "for a comparison", CertKey: "for a comparison", Values: map[string]string{}})
	copyOf := p.to
	copyOf.ID = ids.New().String()
	req, err := e.Driver.DefineCopy(ctx, there, p.from, copyOf, true, copyOf.ID)
	if swarm.Unanswered(err) {
		return notSaid(err)
	} else if err != nil {
		return domain.Conflictf("%s cannot run on %s: %s", p.app, p.node.Name, err)
	}
	c, err := e.Driver.CompareCopy(ctx, req)
	switch {
	case swarm.Unanswered(err):
		return notSaid(err)
	case err != nil:
		return domain.Conflictf("%s cannot run on %s: %s", p.app, p.node.Name, err)
	case c.Problem != nil && *c.Problem != "" || c.Found == nil:
		return notSaid(fmt.Errorf("%s did not compare the settings with what it has", p.node.Name))
	case *c.Found:
		return domain.Conflictf("%s has another service %s already.", p.node.Name, p.from.Service)
	case len(c.Problems) > 0:
		return domain.Conflictf("%s cannot run on %s: %s", p.app, p.node.Name, strings.Join(c.Problems, "; "))
	case c.Room != nil && !c.Room.Free:
		return domain.Conflict(c.Room.Why())
	}
	return nil
}

// Move begins the move of an application's service to a node, or only says whether it could. began is false when nothing
// was to be done, or only asked.
func (e *Engine) Move(ctx context.Context, applicationID, node string, check bool, actor string) (dto apigen.ServiceMove, began bool, _ error) {
	if err := e.requireAcceptingLevers(); err != nil {
		return dto, false, err
	}
	p, already, err := e.checkMove(ctx, applicationID, strings.TrimSpace(node), nil)
	if err != nil {
		return dto, false, err
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	word := func() string { return ids.New().String() }
	m := store.PdMove{ID: word(), ApplicationName: p.app, EnvironmentID: p.tier.ID, EnvironmentName: p.tier.Name, Service: p.from.Service, Node: p.node.ID,
		FromNode: p.fromNode, FromSwarm: p.from.Swarm, FromID: p.from.ID, FromAddress: p.address, ToNode: p.node.Name, ToSwarm: p.to.Swarm, ToID: word(),
		ToAddress: p.toAddress, OwnSwarm: p.own, WordStart: word(), WordName: word(), WordBack: word(), Step: stepChecking, StepSince: now, CreatedAt: now, CreatedBy: actor,
		Kind: p.kind, FromKind: p.fromKind, ToKind: p.toKind, FromPublicNode: p.fromPublicNode, ToPublicNode: p.toPublicNode}
	if already || check {
		dto = moveDTO(m)
		dto.ID, dto.Since, dto.StartedAt, dto.StartedBy = nil, nil, nil, nil
		if already {
			dto.From, dto.Step = p.node.Name, apigen.MoveStepDone
			dto.Reason = strPtrOrNil(p.app + " is on " + p.node.Name + " already.")
		}
		return dto, false, nil
	}
	err = store.New(e.Pool).InsertMove(ctx, store.InsertMoveParams{ID: m.ID, ApplicationName: m.ApplicationName, EnvironmentID: m.EnvironmentID, EnvironmentName: m.EnvironmentName,
		Service: m.Service, Node: m.Node, FromNode: m.FromNode, FromSwarm: m.FromSwarm, FromID: m.FromID, FromAddress: m.FromAddress, ToNode: m.ToNode, ToSwarm: m.ToSwarm,
		ToID: m.ToID, OwnSwarm: m.OwnSwarm, WordStart: m.WordStart, WordName: m.WordName, WordBack: m.WordBack, Step: m.Step, StepSince: m.StepSince, CreatedAt: m.CreatedAt,
		CreatedBy: m.CreatedBy, Kind: m.Kind, FromKind: m.FromKind, ToKind: m.ToKind, FromPublicNode: m.FromPublicNode, ToPublicNode: m.ToPublicNode})
	if err == nil && m.ToAddress != "" {
		_, err = store.New(e.Pool).UpdateMove(ctx, store.UpdateMoveParams{ID: m.ID, Step: m.Step, StepSince: m.StepSince, ToAddress: m.ToAddress})
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) && pg.Code == "23505" { // asked for at the same moment
		return dto, false, domain.Conflict("Another service is being moved; one move at a time.")
	}
	if err != nil {
		return dto, false, err
	}
	e.log().Info("a service is to move", "move", m.ID, "application", m.ApplicationName, "from", m.FromNode, "to", m.ToNode, "by", actor)
	return moveDTO(m), true, nil
}

// movesListed is how many moves Moves has at most.
const movesListed = 100

// Moves are the last moves, the newest first.
func (e *Engine) Moves(ctx context.Context) ([]apigen.ServiceMove, error) {
	rows, err := store.New(e.Pool).ListMoves(ctx, movesListed)
	if err != nil {
		return nil, err
	}
	out := make([]apigen.ServiceMove, 0, len(rows))
	for _, m := range rows {
		out = append(out, moveDTO(m))
	}
	return out, nil
}

func moveDTO(m store.PdMove) apigen.ServiceMove {
	step, _ := apigen.ParseMoveStep(m.Step)
	dto := apigen.ServiceMove{ID: &m.ID, ApplicationName: m.ApplicationName, EnvironmentName: m.EnvironmentName, Service: m.Service, From: m.FromNode, To: m.ToNode,
		Step: step, Since: &m.StepSince, Result: nil, Reason: strPtrOrNil(m.Reason), Waiting: m.SilentSince, StartedAt: &m.CreatedAt, StartedBy: &m.CreatedBy}
	if m.Result != nil {
		result, _ := apigen.ParseMoveResult(*m.Result)
		dto.Result = &result
	}
	return dto
}
