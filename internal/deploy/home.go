package deploy

// The two homes of a service (qits-5343): the comparison and the switch, and what the engine does while
// nodes-control does not say what became of a deployment. How the driver writes a service in either home is
// internal/swarm/home.go.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// HomeBlocked is why a move did not begin, with the comparison that says so.
type HomeBlocked struct {
	Why        string
	Comparison apigen.HomeComparison
}

func (b HomeBlocked) Error() string { return b.Why }

// Homes lists the services that the runtime has or that have or had another home, with their homes.
func (e *Engine) Homes(ctx context.Context) ([]apigen.ServiceHome, error) {
	if e.Driver == nil {
		return []apigen.ServiceHome{}, nil
	}
	live, ok := e.Driver.LabelledServices(ctx)
	if !ok {
		return nil, domain.BadGateway("docker did not list the services; try again")
	}
	byName := map[string]homes.Home{}
	for _, s := range live {
		if app := s.Label(domain.LabelApplication); app != "" {
			byName[s.Service] = homes.Home{Service: s.Service, Application: app, State: homes.Docker}
		}
	}
	if e.Driver.Nodes != nil {
		for _, home := range e.Driver.Nodes.Homes.All() {
			byName[home.Service] = home
		}
	}
	envs, err := store.New(e.Pool).ListEnvironments(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]apigen.ServiceHome, 0, len(byName))
	for _, home := range byName {
		out = append(out, homeDTO(home, envs))
	}
	slices.SortFunc(out, func(a, b apigen.ServiceHome) int { return strings.Compare(a.Service, b.Service) })
	return out, nil
}

func homeDTO(home homes.Home, envs []store.PdEnvironment) apigen.ServiceHome {
	envID, app, _ := strings.Cut(home.Application, ":")
	state, _ := apigen.ParseHomeState(string(home.State)) // the table takes no other
	dto := apigen.ServiceHome{
		Service: home.Service, ApplicationName: app, EnvironmentName: nil, Home: state, ChangedAt: nil,
		NodesID: strPtrOrNil(home.ID), Problem: strPtrOrNil(home.Problem), ChangedBy: strPtrOrNil(home.ChangedBy),
	}
	if !home.ChangedAt.IsZero() {
		dto.ChangedAt = &home.ChangedAt
	}
	at := func(is func(env store.PdEnvironment) bool) {
		if i := slices.IndexFunc(envs, is); i >= 0 && dto.EnvironmentName == nil {
			dto.EnvironmentName = &envs[i].Name
		}
	}
	at(func(env store.PdEnvironment) bool { return env.ID == envID })
	// The label of a service that was started by hand has the environment's name.
	at(func(env store.PdEnvironment) bool { return env.Name == envID && !store.IsUUID(envID) })
	return dto
}

func comparisonDTO(app string, tier store.PdEnvironment, c nodescontrol.Comparison) apigen.HomeComparison {
	dto := apigen.HomeComparison{
		ApplicationName: app, EnvironmentName: tier.Name, Service: c.Name, Found: c.Found, ReplacesTasks: c.ReplacesTasks,
		Blocked: strPtrOrNil(swarm.Blocks(c)), Problems: append([]string{}, c.Problems...), Changes: []apigen.HomeChange{},
	}
	for _, ch := range c.Changes {
		dto.Changes = append(dto.Changes, apigen.HomeChange{Field: ch.Field, Name: ch.Name, Change: ch.Change, ReplacesTasks: ch.ReplacesTasks})
	}
	return dto
}

// CompareHome says what nodes-control would change on an application's service if it had it now. Nothing is
// changed anywhere.
func (e *Engine) CompareHome(ctx context.Context, applicationID string) (apigen.HomeComparison, error) {
	s, app, tier, err := e.runningSpec(ctx, applicationID)
	if err != nil {
		return apigen.HomeComparison{}, err
	}
	return e.compare(ctx, s, app, tier)
}

func (e *Engine) compare(ctx context.Context, s swarm.ServiceSpec, app string, tier store.PdEnvironment) (apigen.HomeComparison, error) {
	c, err := e.Driver.Compare(ctx, s)
	if err != nil {
		return apigen.HomeComparison{}, domain.BadGateway("what the move would change is not known, and nothing was changed: " + err.Error())
	}
	return comparisonDTO(app, tier, c), nil
}

// MoveHome begins the move of an application's service to nodes-control or back to Docker. A move to
// nodes-control that would replace the tasks, or whose effect is not known, is HomeBlocked.
func (e *Engine) MoveHome(ctx context.Context, applicationID string, to homes.State, actor string) (apigen.ServiceHome, error) {
	if err := e.requireAcceptingLevers(); err != nil {
		return apigen.ServiceHome{}, err
	}
	if to != homes.Nodes && to != homes.Docker {
		return apigen.ServiceHome{}, domain.BadRequest("home must be nodes or docker")
	}
	if e.Driver == nil || !e.Driver.HasNodes() {
		return apigen.ServiceHome{}, domain.Conflict("this deployer has no address of nodes-control, so every service is at home in Docker")
	}
	if strings.TrimSpace(actor) == "" {
		actor = "an operator"
	}
	envs, err := store.New(e.Pool).ListEnvironments(ctx)
	if err != nil {
		return apigen.ServiceHome{}, err
	}
	if to == homes.Docker {
		service, err := e.serviceAtHome(ctx, applicationID)
		if err != nil {
			return apigen.ServiceHome{}, err
		}
		home := e.Driver.HomeOf(service)
		switch home.State {
		case homes.Docker:
			home.Application = applicationID
			return homeDTO(home, envs), nil
		case homes.Nodes, homes.HandingBack:
		default:
			return apigen.ServiceHome{}, domain.Conflict(fmt.Sprintf("%s is %s: that ends first, by itself", home.Service, home.State))
		}
		if err := e.EnqueueLeverAlone(func(wctx context.Context) {
			if err := e.Driver.MoveToDocker(wctx, home.Service, actor); err != nil && !stopping(wctx) {
				e.log().Warn("a service is not back at home in Docker yet; it is tried again until it is", "service", home.Service, "error", err)
				return
			}
			e.log().Info("a service is at home in Docker again", "service", home.Service, "by", actor)
		}); err != nil {
			return apigen.ServiceHome{}, err
		}
		return homeDTO(home, envs), nil
	}

	if s, found, err := e.handStarted(ctx, applicationID); err != nil {
		return apigen.ServiceHome{}, err
	} else if found {
		home, already, err := e.handStartedHome(ctx, s)
		if err != nil {
			return apigen.ServiceHome{}, err
		}
		if !already {
			if err := e.EnqueueLeverAlone(func(wctx context.Context) { e.moveToNodes(wctx, applicationID, actor) }); err != nil {
				return apigen.ServiceHome{}, err
			}
		}
		home.Application = applicationID
		return homeDTO(home, envs), nil
	}
	s, app, tier, err := e.runningSpec(ctx, applicationID)
	if err != nil {
		return apigen.ServiceHome{}, err
	}
	if home := e.Driver.HomeOf(s.ServiceName); home.State == homes.Nodes || home.State == homes.TakingOver {
		return homeDTO(home, envs), nil
	} else if home.State != homes.Docker {
		return apigen.ServiceHome{}, domain.Conflict(fmt.Sprintf("%s is %s: that ends first, by itself", home.Service, home.State))
	}
	compared, err := e.compare(ctx, s, app, tier)
	if err != nil {
		return apigen.ServiceHome{}, err
	}
	if compared.Blocked != nil {
		return apigen.ServiceHome{}, HomeBlocked{Why: s.ServiceName + " was not moved, since " + *compared.Blocked, Comparison: compared}
	}
	if err := e.EnqueueLeverAlone(func(wctx context.Context) { e.moveToNodes(wctx, applicationID, actor) }); err != nil {
		return apigen.ServiceHome{}, err
	}
	home := e.Driver.HomeOf(s.ServiceName)
	home.Application = s.ApplicationID
	return homeDTO(home, envs), nil
}

// serviceAtHome is the service of an application as its home names it, else as its deployments do.
func (e *Engine) serviceAtHome(ctx context.Context, applicationID string) (string, error) {
	envID, app, err := parseApplicationID(applicationID, false)
	if err != nil {
		return "", err
	}
	for _, home := range e.Driver.Nodes.Homes.Away() {
		if home.Application == applicationID {
			return home.Service, nil
		}
	}
	row, err := e.requireRunnable(ctx, applicationID, app, envID)
	if err != nil {
		return "", err
	}
	return e.Driver.LiveName(ctx, *row.ContainerName), nil
}

// HandStarted says whether a service of the application runs that was started by hand and that MoveHome would take
// over. Before the first deployment only docker knows such an application.
func (e *Engine) HandStarted(ctx context.Context, applicationID string) (bool, error) {
	if e.Driver == nil {
		return false, nil
	}
	_, found, err := e.handStarted(ctx, applicationID)
	return found, err
}

// handStarted is the live service of an application that no deployment made, but the bootstrap of the platform
// by hand (qits-5767). found is false for every other, and when docker does not say what runs of an application
// that has deployments. Of one without any it is an error then: nothing else knows whether it is there.
func (e *Engine) handStarted(ctx context.Context, applicationID string) (s swarm.ServiceSpec, found bool, err error) {
	envID, app, err := parseApplicationID(applicationID, false)
	if err != nil || envID == nil {
		return s, false, err
	}
	q := store.New(e.Pool)
	tier, err := q.GetEnvironmentByID(ctx, *envID)
	if errors.Is(err, pgx.ErrNoRows) {
		return s, false, nil
	}
	if err != nil {
		return s, false, err
	}
	live, ok := e.Driver.LabelledServices(ctx)
	if !ok {
		deps, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{ApplicationName: app, EnvironmentID: envID})
		if err == nil && len(deps) == 0 {
			err = domain.BadGateway("docker did not list the services, so it is not known whether " + applicationID + " runs; try again")
		}
		return s, false, err
	}
	name := domain.WireAlias(tier.Name, app)
	i := slices.IndexFunc(live, func(l domain.LabelledService) bool { return l.Service == name })
	if i < 0 {
		i = slices.IndexFunc(live, func(l domain.LabelledService) bool { return l.Service == "qits_"+name })
	}
	if i < 0 || live[i].Label(domain.LabelDeployment) != "" {
		return s, false, nil
	}
	if err := swarm.HandStarted(live[i].Labels, applicationID, tier.Name, app); err != nil {
		return s, false, domain.Conflict(live[i].Service + " cannot be moved: " + err.Error())
	}
	for j, l := range live {
		if j != i && swarm.HandStarted(map[string]string{domain.LabelApplication: l.Label(domain.LabelApplication)}, applicationID, tier.Name, app) == nil {
			return s, false, domain.Conflict(fmt.Sprintf("%s and %s both belong to %s, so which one to move is not clear", live[i].Service, l.Service, applicationID))
		}
	}
	deps, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{ApplicationName: app, EnvironmentID: envID})
	if err != nil {
		return s, false, err
	}
	for _, d := range deps {
		if d.Status == "QUEUED" || d.Status == "STARTING" {
			return s, false, domain.Conflict(fmt.Sprintf("deployment %s of %s is %s: it decides what runs, so a move waits for it", d.ID, applicationID, d.Status))
		}
	}
	return swarm.ServiceSpec{ServiceName: name, ApplicationID: applicationID, ApplicationName: app, EnvironmentName: tier.Name, EnvironmentID: tier.ID}, true, nil
}

// handStartedHome is the home of such a service, and whether it is or will be at nodes-control without a move.
// A home from an earlier life of the platform is not this service's: nodes-control's label is not on it.
func (e *Engine) handStartedHome(ctx context.Context, s swarm.ServiceSpec) (home homes.Home, already bool, err error) {
	home = e.Driver.HomeOf(s.ServiceName)
	switch home.State {
	case homes.Docker:
		return home, false, nil
	case homes.TakingOver:
		return home, true, nil
	case homes.Nodes:
	default:
		return home, false, domain.Conflict(fmt.Sprintf("%s is %s: that ends first, by itself", home.Service, home.State))
	}
	has, known := e.Driver.AtNodes(ctx, s.ServiceName)
	if !known {
		return home, false, domain.BadGateway("docker did not say which labels " + s.ServiceName + " has; try again")
	}
	if has {
		return home, true, nil
	}
	if err := e.Driver.Forgotten(ctx, home); err != nil {
		if errors.Is(err, swarm.ErrNotKnown) {
			return home, false, domain.BadGateway("nothing was changed: " + err.Error())
		}
		return home, false, domain.Conflict(err.Error())
	}
	return home, false, nil
}

// takeOverHandStarted is the move of such a service on the worker. Only labels are written. It has no
// definition until its first deployment brings one, so there is nothing to compare.
func (e *Engine) takeOverHandStarted(ctx context.Context, s swarm.ServiceSpec, actor string) {
	if _, already, err := e.handStartedHome(ctx, s); already {
		return // asked for twice
	} else if err == nil {
		err = e.Driver.Retake(ctx, s, actor)
		if err == nil {
			e.log().Info("nodes-control has a service now that was started by hand", "service", s.ServiceName, "by", actor)
			return
		}
		if stopping(ctx) {
			return
		}
		e.log().Warn("a service was not taken over by nodes-control", "service", s.ServiceName, "is", e.Driver.HomeOf(s.ServiceName).State, "error", err)
	} else if !stopping(ctx) {
		e.log().Warn("a service was not moved to nodes-control", "service", s.ServiceName, "why", err)
	}
}

// moveToNodes is the move on the worker: compared again, taken over, and then defined as it runs, so that
// nodes-control can put the service back when it disappears.
func (e *Engine) moveToNodes(ctx context.Context, applicationID, actor string) {
	refuse := func(service, why string) {
		if stopping(ctx) {
			return
		}
		e.log().Warn("a service was not moved to nodes-control", "service", service, "why", why)
		if service == "" {
			return
		}
		home := e.Driver.HomeOf(service)
		if home.State == homes.Docker {
			home.Application, home.Problem, home.ChangedBy = applicationID, why, actor
			if err := e.Driver.Nodes.Homes.Set(ctx, home); err != nil {
				e.log().Warn("why a service was not moved could not be stored", "service", service, "error", err)
			}
		}
	}
	if s, found, err := e.handStarted(ctx, applicationID); err != nil {
		refuse("", err.Error())
		return
	} else if found {
		e.takeOverHandStarted(ctx, s, actor)
		return
	}
	s, app, tier, err := e.runningSpec(ctx, applicationID)
	if err != nil {
		refuse(s.ServiceName, err.Error())
		return
	}
	if e.Driver.HomeOf(s.ServiceName).State != homes.Docker {
		return // asked for twice
	}
	compared, err := e.compare(ctx, s, app, tier)
	if err != nil {
		refuse(s.ServiceName, err.Error())
		return
	}
	if compared.Blocked != nil {
		refuse(s.ServiceName, "not moved, since "+*compared.Blocked)
		return
	}
	if err := e.Driver.MoveToNodes(ctx, s, actor); err != nil {
		if !stopping(ctx) {
			e.log().Warn("a service was not taken over by nodes-control", "service", s.ServiceName, "is", e.Driver.HomeOf(s.ServiceName).State, "error", err)
		}
		return
	}
	e.log().Info("nodes-control has a service now", "service", s.ServiceName, "by", actor)
	problem := ""
	if _, err := e.Driver.Apply(ctx, s); err != nil {
		problem = "taken over, but its definition was not taken; its next deployment brings one: " + err.Error()
	} else if conv := e.Driver.ResumeConverged(ctx, s, e.resumeTimeout(ctx, s.ServiceName)); conv.Status != swarm.ConvergeHealthy {
		problem = "taken over, but its definition is not confirmed; its next deployment brings one: " + firstLineOf(conv.Event)
	} else if !conv.Kept {
		problem = "taken over, and its tasks were replaced with its definition, which the comparison did not say"
	}
	if problem == "" || stopping(ctx) {
		return
	}
	e.log().Warn("a move to nodes-control went another way than compared", "service", s.ServiceName, "problem", problem)
	home := e.Driver.HomeOf(s.ServiceName)
	home.Problem = problem
	if err := e.Driver.Nodes.Homes.Set(ctx, home); err != nil {
		e.log().Warn("the problem of a move could not be stored", "service", s.ServiceName, "error", err)
	}
}

// runningSpec is the service that an application's live deployment made, as that deployment made it, read
// without changing or fetching anything. The certificate is the one that the service has.
func (e *Engine) runningSpec(ctx context.Context, applicationID string) (svc swarm.ServiceSpec, app string, tier store.PdEnvironment, err error) {
	if e.Driver == nil || !e.Driver.HasNodes() {
		return svc, "", tier, domain.Conflict("this deployer has no address of nodes-control")
	}
	envID, app, err := parseApplicationID(applicationID, false)
	if err != nil {
		return svc, app, tier, err
	}
	if envID == nil || *envID == "" {
		return svc, app, tier, domain.NotFound(applicationID + " names no environment")
	}
	tier, row, _, err := e.resolveActiveForAction(ctx, applicationID, app, *envID, "move", "a move")
	if err != nil {
		return svc, app, tier, err
	}
	service := e.Driver.LiveName(ctx, deref(row.ContainerName))
	unknown := func(err error) error {
		return domain.Conflict("what " + app + "@" + tagOfRow(row) + " runs with is unknown, so it is not moved: " + err.Error())
	}
	s, req, commit, err := e.declaredBy(ctx, row)
	if err != nil {
		return svc, app, tier, unknown(err)
	}
	project, err := e.projectOf(ctx, deref(req.ProjectID), app, tier.ID)
	if err != nil {
		return svc, app, tier, unknown(err)
	}
	live, ok := e.Driver.LabelledServices(ctx)
	info, read := e.Driver.RunningImage(ctx, service)
	i := slices.IndexFunc(live, func(l domain.LabelledService) bool { return l.Service == service })
	if !ok || !read || i < 0 {
		return svc, app, tier, domain.BadGateway("docker did not say what " + service + " runs; try again")
	}
	if info.DeploymentID != row.ID {
		return svc, app, tier, domain.Conflict(fmt.Sprintf("%s runs the deployment %q and not %s, which is on record as live: redeploy it first", service, info.DeploymentID, row.ID))
	}
	// One place, one service: a second one with the label would be taken over in its stead.
	for j, l := range live {
		if j != i && l.Label(domain.LabelApplication) == live[i].Label(domain.LabelApplication) {
			return svc, app, tier, domain.Conflict(fmt.Sprintf("%s and %s both belong to %s, so which one to move is not clear", service, l.Service, applicationID))
		}
	}

	svc = e.specToDeploy(ctx, app, tier, project, s, deref(req.Variant), commit, deref(req.RepoID))
	svc.ServiceName = domain.WireAlias(tier.Name, app)
	if err := e.handPublicEndpoints(ctx, &svc, tier, project, tagOfRow(row)); err != nil {
		return svc, app, tier, unknown(err)
	}
	if s.PublicName && e.PublicClaims != nil {
		tbl, err := e.PublicClaims.Current(ctx)
		if err != nil {
			return svc, app, tier, unknown(err)
		}
		svc.PublicClaimTableJSON, svc.PublicClaimDigest = claimTableFor(tbl, tier.Name)
	}
	if e.Resources != nil {
		recorded, err := e.Resources.RecordedBindings(ctx, app, tier.Name)
		if err != nil {
			return svc, app, tier, unknown(err)
		}
		for _, b := range recorded {
			if slices.ContainsFunc(s.Resources, func(r spec.ResourceSpec) bool { return r.Name == b.Name }) {
				svc.Resources = append(svc.Resources, b)
			}
		}
	}
	// ResourcesComplete stays false: a resource key that is live and not among these stays as it is, such as
	// what the certificate's binding gave.
	svc.CertificateTemporary = s.PublicIngress && live[i].Label(domain.LabelCertificateTemporary) == "true"
	svc.DeploymentID, svc.ImageRef = row.ID, info.Image
	svc.Routing = routingOf(app, s)
	return svc, app, tier, nil
}

func claimTableFor(tbl publicclaims.ClaimTableDTO, environment string) (raw, digest string) {
	own := publicclaims.ForEnvironment(tbl, environment)
	text, _ := json.Marshal(own)
	return string(text), publicclaims.Digest(own)
}

// nodesKeepDetail is the detail of a deployment whose tasks nodes-control kept.
const nodesKeepDetail = "[nothing changed that the service runs; task kept]"

// waitForNodes leaves a deployment QUEUED that nodes-control has not said the outcome of. It goes on when
// nodes-control answers, on the same row and so with the same request. It has no deadline: the version may
// run by then, and only nodes-control knows. The worker is free meanwhile, also for a repair of nodes-control.
func (e *Engine) waitForNodes(ctx context.Context, row store.PdDeployment, tier store.PdEnvironment, why string) bool {
	e.nodesWaitBegins(ctx, row, domain.WireAlias(tier.Name, row.ApplicationName))
	return e.waitHowever(ctx, row, tier, waitingForNodes+", which has not said what became of this version; it is asked again: "+firstLineOf(why)+"]")
}

// nodesKnow is what a deployment that a restart interrupted is at nodes-control, for a service that is at
// home there: true when it has a request of it, or does not answer and the service is the deployer's own,
// whose request must not be decided without it.
func (e *Engine) nodesKnow(ctx context.Context, r store.PdDeployment, container string) (a adoptedRow, adopt bool) {
	if e.Driver.HomeOf(container).State != homes.Nodes {
		return a, false
	}
	has, known := e.Driver.RequestedAtNodes(ctx, container, r.ID)
	own, _ := e.isOwnService(ctx, container)
	if !has && (known || !own) || stopping(ctx) {
		return a, false
	}
	if r.Status != "STARTING" {
		if err := store.New(e.Pool).UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{ID: r.ID, Status: "STARTING"}); err != nil {
			return a, false
		}
		r.Status = "STARTING"
	}
	a = e.rowSpec(ctx, r)
	a.spec.ServiceName, a.own = e.Driver.HomeOf(container).Service, own
	return a, true
}

// refuseMovedRename is why a rename cannot be cut over: a service that nodes-control has would have to be
// removed there for one that it has not, or the other way round.
func (e *Engine) refuseMovedRename(services ...string) error {
	for _, service := range services {
		if home := e.Driver.HomeOf(service); home.State != homes.Docker {
			return fmt.Errorf("%s is not at home in Docker, but %s, and a rename is made there: move it to docker first", home.Service, home.State)
		}
	}
	return nil
}

// AlignAtNodes deploys the services again that nodes-control has and whose DNS servers are to be moved by a
// rolling update: a definition names the resolver, and nodes-control finds its present address.
func (e *Engine) AlignAtNodes(ctx context.Context, drift swarm.ResolverDriftDTO) {
	for _, item := range drift.Services {
		if home := e.Driver.HomeOf(item.Service); item.Verdict == "rolling" && home.State == homes.Nodes {
			if err := e.redeployAtNodes(ctx, home); err != nil {
				e.log().Warn("could not align a service to the resolver", "service", item.Service, "error", err)
			}
		}
	}
}

func (e *Engine) redeployAtNodes(ctx context.Context, home homes.Home) error {
	if own, err := e.isOwnService(ctx, home.Service); err != nil || own {
		return errors.Join(errors.New("its own next deployment does it"), err)
	}
	_, err := e.Redeploy(ctx, home.Application)
	return err
}

// prepareSpec stores what was read of a release before the hand-started copy of its service goes: that may be the
// git host. A retry needs it no more then, also after a restart.
func (e *Engine) prepareSpec(ctx context.Context, depID string, s spec.Spec, commitSha string) error {
	raw, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return domain.InTx(ctx, e.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		if err := q.DropPreparedSpecs(ctx); err != nil {
			return err
		}
		return q.PrepareSpec(ctx, store.PrepareSpecParams{DeploymentID: depID, CommitSha: commitSha, Spec: raw, StoredAt: time.Now().UTC()})
	})
}

// preparedSpec is what prepareSpec stored for a deployment that is tried again.
func (e *Engine) preparedSpec(ctx context.Context, job redeployJob) (s spec.Spec, commitSha string, found bool) {
	if job.firstAt.IsZero() || !e.hasNodes() {
		return s, "", false
	}
	row, err := store.New(e.Pool).GetPreparedSpec(ctx, job.depID)
	if err == nil {
		err = json.Unmarshal(row.Spec, &s)
	}
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			e.log().Warn("the prepared deployments.yml could not be read; the git host is asked", "deployment", job.depID, "error", err)
		}
		return spec.Spec{}, "", false
	}
	return s, row.CommitSha, true
}
