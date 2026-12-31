package deploy

// The home of a service (qits-5343): the comparison and the takeover, and what the engine does while
// nodes-control does not say what became of a deployment. How the driver has a service written is
// internal/swarm/home.go.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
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

// Homes lists the services that run or that have a home, with their homes.
func (e *Engine) Homes(ctx context.Context) ([]apigen.ServiceHome, error) {
	if e.Driver == nil {
		return []apigen.ServiceHome{}, nil
	}
	live, unknown, ok := e.Driver.KnownServices(ctx)
	if !ok {
		return nil, domain.BadGateway("nodes-control did not say which services there are; try again")
	}
	byName := map[string]homes.Home{}
	for _, u := range unknown {
		if u.Application == "" {
			e.log().Warn("nodes-control did not say what a service has, nor whose it is, so the homes are listed without it", "service", u.Service)
			continue
		}
		byName[u.Service] = homes.Home{Service: u.Service, Application: u.Application, State: homes.Docker}
	}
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
	nodeOf := e.Driver.NodesOf(ctx)
	storageOf := e.Driver.StorageOf(ctx)
	for _, home := range byName {
		out = append(out, homeDTO(home, envs, nodeOf, storageOf))
	}
	slices.SortFunc(out, func(a, b apigen.ServiceHome) int { return strings.Compare(a.Service, b.Service) })
	return out, nil
}

// unclear is an error while it is not known what a service has that may be the one of a place.
func unclear(unknown []domain.UnknownService, envID, app, recorded string) error {
	unknown = slices.DeleteFunc(slices.Clone(unknown), func(u domain.UnknownService) bool { return !u.MayBeOf(envID, app, recorded) })
	if len(unknown) == 0 {
		return nil
	}
	return domain.BadGateway("nodes-control did not say what " + domain.UnknownNames(unknown) + " has, which may be the service of " + app + "; try again")
}

func homeDTO(home homes.Home, envs []store.PdEnvironment, nodeOf func(string) string, storageOf func(string) (string, []string)) apigen.ServiceHome {
	envID, app, _ := strings.Cut(home.Application, ":")
	state, _ := apigen.ParseHomeState(string(home.State)) // the table takes no other
	dto := apigen.ServiceHome{
		Service: home.Service, ApplicationName: app, EnvironmentName: nil, Home: state, ChangedAt: nil,
		Node: strPtrOrNil(nodeOf(home.Service)), NodesID: strPtrOrNil(home.ID), Problem: strPtrOrNil(home.Problem), ChangedBy: strPtrOrNil(home.ChangedBy),
	}
	if storageOf != nil {
		storage, unmoved := storageOf(home.Service)
		if storage != "" {
			dto.Storage, _ = apigen.ParseServiceStorage(storage)
		}
		if len(unmoved) > 0 {
			dto.UnmovedVolumes = unmoved
		}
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
	if _, app, err := parseApplicationID(applicationID, false); err == nil && app == spec.PublicIngressApplication {
		return apigen.HomeComparison{}, domain.Conflict(fmt.Sprintf("%s runs on a standalone public-endpoint, not as a Swarm service, so it has no Swarm home", app))
	}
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

// MoveHome begins the move of an application's service to nodes-control. One that would replace the tasks, or whose effect is not known, is HomeBlocked.
func (e *Engine) MoveHome(ctx context.Context, applicationID string, to homes.State, actor string) (apigen.ServiceHome, error) {
	if err := e.requireAcceptingLevers(); err != nil {
		return apigen.ServiceHome{}, err
	}
	switch to {
	case homes.Nodes:
	case homes.Docker:
		return apigen.ServiceHome{}, domain.Conflict("this deployer has no access to Docker any more: every service is at nodes-control, and stays there")
	default:
		return apigen.ServiceHome{}, domain.BadRequest("home must be nodes")
	}
	if e.Driver == nil || !e.Driver.HasNodes() {
		return apigen.ServiceHome{}, domain.Conflict("this deployer has no address of nodes-control")
	}
	if strings.TrimSpace(actor) == "" {
		actor = "an operator"
	}
	envID, app, err := parseApplicationID(applicationID, false)
	if err != nil {
		return apigen.ServiceHome{}, err
	}
	if app == spec.PublicIngressApplication {
		return apigen.ServiceHome{}, domain.Conflict(fmt.Sprintf("%s runs on a standalone public-endpoint, not as a Swarm service, so it has no Swarm home to move", app))
	}
	if err := e.refuseWhileMoving(ctx, envID, app); err != nil {
		return apigen.ServiceHome{}, err
	}
	envs, err := store.New(e.Pool).ListEnvironments(ctx)
	if err != nil {
		return apigen.ServiceHome{}, err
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
		return homeDTO(home, envs, e.Driver.NodesOf(ctx), e.Driver.StorageOf(ctx)), nil
	}
	s, app, tier, err := e.runningSpec(ctx, applicationID)
	if err != nil {
		return apigen.ServiceHome{}, err
	}
	switch home := e.Driver.HomeOf(s.ServiceName); home.State {
	case homes.Docker:
	case homes.TakingOver:
		return homeDTO(home, envs, e.Driver.NodesOf(ctx), e.Driver.StorageOf(ctx)), nil
	case homes.Nodes:
		// Somebody may have taken the label of nodes-control off. A person decides that it comes back, and says so here.
		has, known := e.Driver.AtNodes(ctx, s.ServiceName)
		if !known {
			return apigen.ServiceHome{}, domain.BadGateway("nodes-control did not say which labels " + s.ServiceName + " has; try again")
		}
		if has {
			return homeDTO(home, envs, e.Driver.NodesOf(ctx), e.Driver.StorageOf(ctx)), nil
		}
		if _, err := e.Driver.Retakable(ctx, home); errors.Is(err, swarm.ErrNotKnown) {
			return apigen.ServiceHome{}, domain.BadGateway("nothing was changed: " + err.Error())
		} else if err != nil {
			return apigen.ServiceHome{}, domain.Conflict(err.Error())
		}
	default:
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
	return homeDTO(home, envs, e.Driver.NodesOf(ctx), e.Driver.StorageOf(ctx)), nil
}

// HandStarted says whether a service of the application runs that was started by hand and that MoveHome would take
// over. Before the first deployment only the swarm knows such an application.
func (e *Engine) HandStarted(ctx context.Context, applicationID string) (bool, error) {
	if e.Driver == nil {
		return false, nil
	}
	_, found, err := e.handStarted(ctx, applicationID)
	return found, err
}

// handStarted is the live service of an application that no deployment made, but the bootstrap of the platform
// by hand (qits-5767). found is false for every other, and when it is not known what runs of an application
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
	live, unknown, ok := e.Driver.KnownServices(ctx)
	name := domain.WireAlias(tier.Name, app)
	if ok {
		if err := unclear(unknown, *envID, app, name); err != nil {
			return s, false, err
		}
	}
	if !ok {
		deps, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{ApplicationName: app, EnvironmentID: envID})
		if err == nil && len(deps) == 0 {
			err = domain.BadGateway("nodes-control did not say which services there are, so it is not known whether " + applicationID + " runs; try again")
		}
		return s, false, err
	}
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
		return home, false, domain.BadGateway("nodes-control did not say which labels " + s.ServiceName + " has; try again")
	}
	if has {
		return home, true, nil
	}
	if _, err := e.Driver.Retakable(ctx, home); err != nil {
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
	if state := e.Driver.HomeOf(s.ServiceName).State; state == homes.Nodes {
		if has, known := e.Driver.AtNodes(ctx, s.ServiceName); has || !known {
			return // asked for twice
		}
	} else if state != homes.Docker {
		return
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
	if err := e.Driver.Retake(ctx, s, actor); err != nil {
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
	svc, _, app, tier, err = e.runningAs(ctx, applicationID, e.resolveActiveForAction)
	return svc, app, tier, err
}

// runningAs is runningSpec with what its deployments.yml declares. active finds the live deployment.
func (e *Engine) runningAs(ctx context.Context, applicationID string,
	active func(ctx context.Context, applicationID, appName, envID, verb, noun string) (store.PdEnvironment, store.PdDeployment, store.PdDeploymentRequest, error),
) (svc swarm.ServiceSpec, s spec.Spec, app string, tier store.PdEnvironment, err error) {
	if e.Driver == nil || !e.Driver.HasNodes() {
		return svc, s, "", tier, domain.Conflict("this deployer has no address of nodes-control")
	}
	envID, app, err := parseApplicationID(applicationID, false)
	if err != nil {
		return svc, s, app, tier, err
	}
	if envID == nil || *envID == "" {
		return svc, s, app, tier, domain.NotFound(applicationID + " names no environment")
	}
	tier, row, _, err := active(ctx, applicationID, app, *envID, "move", "a move")
	if err != nil {
		return svc, s, app, tier, err
	}
	service := e.Driver.LiveName(ctx, deref(row.ContainerName))
	unknown := func(err error) error {
		return domain.Conflict("what " + app + "@" + tagOfRow(row) + " runs with is unknown, so it is not moved: " + err.Error())
	}
	s, req, commit, err := e.declaredBy(ctx, row)
	if err != nil {
		return svc, s, app, tier, unknown(err)
	}
	project, err := e.projectOf(ctx, deref(req.ProjectID), app, tier.ID)
	if err != nil {
		return svc, s, app, tier, unknown(err)
	}
	live, dark, ok := e.Driver.KnownServices(ctx)
	if err := unclear(dark, tier.ID, app, service); err != nil {
		return svc, s, app, tier, err
	}
	info, read := e.Driver.RunningImage(ctx, service)
	i := slices.IndexFunc(live, func(l domain.LabelledService) bool { return l.Service == service })
	if !ok || !read || i < 0 {
		return svc, s, app, tier, domain.BadGateway("nodes-control did not say what " + service + " runs; try again")
	}
	if info.DeploymentID != row.ID {
		return svc, s, app, tier, domain.Conflict(fmt.Sprintf("%s runs the deployment %q and not %s, which is on record as live: redeploy it first", service, info.DeploymentID, row.ID))
	}
	// One place, one service: a second one with the label would be taken over in its stead.
	for j, l := range live {
		if j != i && l.Label(domain.LabelApplication) == live[i].Label(domain.LabelApplication) {
			return svc, s, app, tier, domain.Conflict(fmt.Sprintf("%s and %s both belong to %s, so which one to move is not clear", service, l.Service, applicationID))
		}
	}

	svc = e.specToDeploy(ctx, app, tier, project, s, deref(req.Variant), commit, deref(req.RepoID))
	if svc.Component == "" && hasPrivateVolumes(s.Volumes) {
		svc.Component = e.resolveComponent(ctx, project.Slug, deref(req.RepoID), deref(req.RepoName))
	}
	svc.ServiceName = domain.WireAlias(tier.Name, app)
	if err := e.handPublicEndpoints(ctx, &svc, tier, project, tagOfRow(row)); err != nil {
		return svc, s, app, tier, unknown(err)
	}
	if e.Resources != nil {
		recorded, err := e.Resources.RecordedBindings(ctx, app, tier.Name)
		if err != nil {
			return svc, s, app, tier, unknown(err)
		}
		for _, b := range recorded {
			if slices.ContainsFunc(s.Resources, func(r spec.ResourceSpec) bool { return r.Name == b.Name }) {
				svc.Resources = append(svc.Resources, b)
			}
		}
	}
	// ResourcesComplete stays false: a resource key that is live and not among these stays as it is, such as
	// what the certificate's binding gave.
	svc.DeploymentID, svc.ImageRef = row.ID, info.Image
	svc.Routing = routingOf(app, s)
	return svc, s, app, tier, nil
}

// nodesKeepDetail is the detail of a deployment whose tasks nodes-control kept.
const nodesKeepDetail = "[nothing changed that the service runs; task kept]"

// waitForNodes leaves a deployment QUEUED that nodes-control has not said the outcome of. It goes on when
// nodes-control answers, on the same row and so with the same request. It has no deadline: the version may
// run by then, and only nodes-control knows. The worker is free meanwhile, also for a repair of nodes-control.
func (e *Engine) waitForNodes(ctx context.Context, row store.PdDeployment, tier store.PdEnvironment, why string) bool {
	e.nodesWaitBegins(ctx, row, domain.WireAlias(tier.Name, row.ApplicationName))
	return e.waitHowever(ctx, row, tier, false, waitingForNodes+", which has not said what became of this version; it is asked again: "+firstLineOf(why)+"]")
}

// nodesKnow is what a deployment that a restart interrupted is at nodes-control, for a service that is at
// home there: adopt when it has a request of it, or does not answer and the service is the deployer's own.
// waits is that nothing is decided without its answer, and the row waits for that.
func (e *Engine) nodesKnow(ctx context.Context, r store.PdDeployment, container string) (a adoptedRow, adopt, waits bool) {
	if e.Driver.HomeOf(container).State != homes.Nodes {
		return a, false, false
	}
	wait := func(why string) (adoptedRow, bool, bool) {
		if r.EnvironmentID == nil {
			return a, false, false
		}
		tier, err := store.New(e.Pool).GetEnvironmentByID(ctx, *r.EnvironmentID)
		return a, false, err == nil && e.waitForNodes(ctx, r, tier, why)
	}
	has, known := e.Driver.RequestedAtNodes(ctx, container, r.ID)
	own, _ := e.isOwnService(ctx, container)
	switch {
	case stopping(ctx) || !has && known:
		return a, false, false
	case !has && !own:
		return wait("it did not answer whether it has a request of this deployment")
	}
	if r.Status != "STARTING" {
		if err := store.New(e.Pool).UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{ID: r.ID, Status: "STARTING"}); err != nil {
			return wait("it has a request of this deployment, and the tables did not answer: " + err.Error())
		}
		r.Status = "STARTING"
	}
	a = e.rowSpec(ctx, r)
	a.spec.ServiceName, a.own = e.Driver.HomeOf(container).Service, own
	return a, true, false
}

// AlignAtNodes deploys the services again that nodes-control has and whose DNS servers are to be moved by a
// rolling update: a definition names the resolver, and nodes-control finds its present address.
func (e *Engine) AlignAtNodes(ctx context.Context, drift swarm.ResolverDriftDTO) {
	for _, item := range drift.Services {
		if home := e.Driver.HomeOf(item.Service); item.Verdict == "rolling" && home.State == homes.Nodes {
			if _, err := e.redeployAtNodes(ctx, home); err != nil {
				e.log().Warn("could not align a service to the resolver", "service", item.Service, "error", err)
			}
		}
	}
}

func (e *Engine) redeployAtNodes(ctx context.Context, home homes.Home) (deployment string, _ error) {
	if own, err := e.isOwnService(ctx, home.Service); err != nil || own {
		return "", errors.Join(errors.New("its own next deployment does it"), err)
	}
	res, err := e.Redeploy(ctx, home.Application)
	return res.DeploymentID, err
}
