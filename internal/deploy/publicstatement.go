package deploy

// qits-5263: the deployer states at qits-idp, on the client of each service, what the service may
// publish at the public ingress. The idp puts it into the service's bearer, and the CA into its
// certificate, by which alone the ingress admits it.
//
// qits-5401: it also states the project that the service belongs to, by which other services decide.

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/publicgrant"
)

// publicStatement is what a deployment states before it changes the service.
type publicStatement struct {
	clientID string // "" when there is nothing to state
	during   publicgrant.Grant
	changes  bool // the new release may publish something else than the running one
}

// states reports whether anything is stated at all.
func (e *Engine) states() bool {
	return e.Endpoints != nil && e.Endpoints.Domain != "" && e.Resources != nil && e.Resources.Idp != nil
}

// statementOf is what to state for the time in which both releases run. It changes nothing. A service
// without an idp client has no credential that could state anything, and one whose new release has an
// unknown file keeps what is stated.
func (e *Engine) statementOf(ctx context.Context, tier store.PdEnvironment, d endpoints.Deploying) (publicStatement, error) {
	if !tier.Designated || !e.states() {
		return publicStatement{}, nil
	}
	clientID, err := e.idpClientOf(ctx, tier, d.Application)
	if err != nil || clientID == "" {
		return publicStatement{}, err
	}
	running, next, known, err := e.Endpoints.Stating(ctx, d)
	if err != nil || !known {
		return publicStatement{}, err
	}
	during, err := bothOf(running, next)
	if err != nil {
		e.log().Warn("the paths of the running and of the new release cannot be stated together, so those of the new one are",
			"application", d.Application, "version", d.Version, "error", err)
		during = next
	}
	return publicStatement{clientID: clientID, during: during, changes: !running.Equal(next)}, nil
}

// idpClientOf is the client id of an application's service at qits-idp, "" when it has none.
func (e *Engine) idpClientOf(ctx context.Context, tier store.PdEnvironment, app string) (string, error) {
	rows, err := store.New(e.Pool).ListResourcesForAppAndEnv(ctx, store.ListResourcesForAppAndEnvParams{
		ApplicationName: app, EnvironmentName: &tier.Name,
	})
	if err != nil {
		return "", err
	}
	i := slices.IndexFunc(rows, func(r store.PdResource) bool {
		return r.ResourceType == resources.TypeIdpClient && deref(r.ClientID) != ""
	})
	if i < 0 {
		return "", nil
	}
	return *rows[i].ClientID, nil
}

// stateProject has the credential of a new process name its project from its first token on. What
// cannot be stated stops no deployment, as a service that decides by the claim refuses without it, and
// settleStatements repairs it. Only a credential that names another project does: the new process
// would act as one of that.
func (e *Engine) stateProject(ctx context.Context, tier store.PdEnvironment, app, depID, project string) error {
	if e.Resources == nil || e.Resources.Idp == nil || project == "" {
		return nil
	}
	clientID, err := e.idpClientOf(ctx, tier, app)
	if err == nil && clientID == "" {
		return nil
	}
	if err == nil {
		var by store.ReleasedByRow
		if by, err = store.New(e.Pool).ReleasedBy(ctx, &depID); err == nil {
			var slug string
			if slug, err = e.confirmedProject(ctx, map[string]map[string]string{}, by.ProjectID, by.RepoID, by.RepoName); err == nil {
				if err = e.Resources.Idp.PutServiceProject(ctx, clientID, slug); err == nil {
					return nil
				}
			}
		}
	}
	if clientID != "" {
		if stated, readErr := e.Resources.Idp.Statements(ctx); readErr == nil {
			if has := stated[clientID].Project; has != "" && has != project {
				return fmt.Errorf("the credential of the service names the project %s, and that it belongs to %s could not be stated at qits-idp: %w", has, project, err)
			}
		}
	}
	e.log().Warn("the project of a service is not stated at qits-idp yet", "application", app, "project", project, "error", err)
	return nil
}

// confirmedProject is the slug of the project that a release names, when qits-projects knows it and the
// git host has the repository in it. The release and the project events are not enough: every service
// can send both, and so name another project than its own. read holds what the git host answered.
func (e *Engine) confirmedProject(ctx context.Context, read map[string]map[string]string, project, repoID, repoName *string) (string, error) {
	if e.GitHost == nil || deref(project) == "" || deref(repoID) == "" {
		return "", errors.New("its release does not say which repository of which project it is of")
	}
	slug := e.ProjectSlugs.SlugOf(ctx, *project)
	if slug == "" {
		return "", fmt.Errorf("qits-projects does not say which project %s is", *project)
	}
	names, ok := read[slug]
	if !ok {
		var err error
		if names, err = e.GitHost.RepositoryNames(ctx, slug); err != nil {
			return "", fmt.Errorf("the repositories of %s could not be read: %w", slug, err)
		}
		read[slug] = names
	}
	name, in := names[*repoID]
	if !in || deref(repoName) != "" && name != *repoName {
		return "", fmt.Errorf("the git host has no repository %s named %q in the project %s", *repoID, deref(repoName), slug)
	}
	return slug, nil
}

// bothOf is what running and next state together. The certificate that the new process gets with it
// lasts for hours, so a path that next no longer has must not open a part of one that is key in next.
func bothOf(running, next publicgrant.Grant) (publicgrant.Grant, error) {
	running = running.Normal()
	for i := range running.Paths {
		p := &running.Paths[i]
		var within publicgrant.Path // the longest path of next that covers p
		for _, n := range next.Paths {
			if publicgrant.Covers(n.Path, p.Path) && len(n.Path) > len(within.Path) {
				within = n
			}
		}
		if within.Access == publicgrant.AccessKey {
			p.Access = publicgrant.AccessKey
		}
	}
	return publicgrant.Merge(running, next)
}

// state writes s. An idp that is too old for it stops no deployment: nothing is stated then, so the public
// ingress admits nothing, and only the paths are missing.
func (e *Engine) state(ctx context.Context, app string, s publicStatement) error {
	if s.clientID == "" || s.during.Empty() {
		return nil // what is left of an earlier release is cleared by settleStatements
	}
	err := e.Resources.Idp.PutPublicEndpoints(ctx, s.clientID, s.during)
	if errors.Is(err, peers.ErrNoPublicEndpoints) {
		e.log().Warn("what a service may publish is not stated", "application", app, "error", err)
		return nil
	}
	return err
}

// settleStatements makes the client of every service state its project and what its deployed release may
// publish. It follows Endpoints.Reconcile, and also repairs what a failed deployment or a lost write has
// left.
func (e *Engine) settleStatements(ctx context.Context) {
	if e.Resources == nil || e.Resources.Idp == nil || stopping(ctx) {
		return
	}
	fault := ""
	if err := e.stateAll(ctx); err != nil && !stopping(ctx) {
		fault = err.Error()
	}
	if fault != "" && fault != e.statementFault { // else it is said already
		e.log().Warn("what the services belong to and may publish is not all stated at qits-idp; it is tried again", "error", fault)
	}
	e.statementFault = fault
}

func (e *Engine) stateAll(ctx context.Context) error {
	q := store.New(e.Pool)
	envs, err := q.ListEnvironments(ctx)
	if err != nil {
		return err
	}
	clients, err := q.ListIdpClientClaims(ctx)
	if err != nil {
		return err
	}
	stated, err := e.Resources.Idp.Statements(ctx)
	if err != nil {
		return err
	}
	unsettled, err := q.ListInFlightDeployments(ctx)
	if err != nil {
		return err
	}
	// STARTING lasts from before the statement of both releases until the deployment is settled, also
	// across a restart of this service. One that is QUEUED has stated nothing yet.
	starting := map[endpoints.Place]bool{}
	for _, d := range unsettled {
		if d.Status == "STARTING" {
			starting[endpoints.Place{EnvironmentID: deref(d.EnvironmentID), Application: d.ApplicationName}] = true
		}
	}
	projects := e.stateProjects(ctx, envs, clients, stated, starting)
	if !e.states() {
		return projects
	}
	return errors.Join(projects, e.stateDeployed(ctx, envs, clients, stated, starting))
}

// stateProjects states the project of every client's service, in every environment. One whose project is
// not confirmed keeps what it states, and so does one that is being deployed: its new process runs with
// what stateProject stated for it, and the table still has the project of the release before.
func (e *Engine) stateProjects(ctx context.Context, envs []store.PdEnvironment, clients []store.ListIdpClientClaimsRow, stated map[string]peers.Statement, starting map[endpoints.Place]bool) error {
	rows, err := store.New(e.Pool).ListApplicationProjects(ctx)
	if err != nil {
		return err
	}
	read := map[string]map[string]string{}
	var faults []error
	for _, c := range clients {
		i := slices.IndexFunc(envs, func(env store.PdEnvironment) bool { return env.Name == deref(c.EnvironmentName) })
		if i < 0 {
			continue
		}
		r := slices.IndexFunc(rows, func(r store.ListApplicationProjectsRow) bool {
			return r.ApplicationName == c.ApplicationName && deref(r.EnvironmentID) == envs[i].ID
		})
		has, exists := stated[deref(c.ClientID)]
		if r < 0 || !exists || starting[endpoints.Place{EnvironmentID: envs[i].ID, Application: c.ApplicationName}] {
			continue
		}
		if has.Project != "" {
			// Nothing to do, or qits-projects does not say, and what is stated stays.
			if slug := e.ProjectSlugs.SlugOf(ctx, deref(rows[r].ProjectID)); slug == "" || slug == has.Project {
				continue
			}
		}
		want, err := e.confirmedProject(ctx, read, rows[r].ProjectID, rows[r].RepoID, rows[r].RepoName)
		if err == nil {
			err = e.Resources.Idp.PutServiceProject(ctx, *c.ClientID, want)
		}
		if errors.Is(err, peers.ErrNoServiceProject) {
			return err // so it is for every other one
		}
		if err != nil {
			faults = append(faults, fmt.Errorf("%s: %w", c.ApplicationName, err))
			continue
		}
		e.log().Info("a service's credential names its project", "application", c.ApplicationName, "project", want)
	}
	return errors.Join(faults...)
}

func (e *Engine) stateDeployed(ctx context.Context, envs []store.PdEnvironment, clients []store.ListIdpClientClaimsRow, stated map[string]peers.Statement, starting map[endpoints.Place]bool) error {
	deployed := e.Endpoints.Statements()
	if deployed == nil {
		return nil // Reconcile has said why
	}
	var faults []error
	for _, c := range clients {
		i := slices.IndexFunc(envs, func(env store.PdEnvironment) bool { return env.Designated && env.Name == deref(c.EnvironmentName) })
		if i < 0 {
			continue
		}
		at := endpoints.Place{EnvironmentID: envs[i].ID, Application: c.ApplicationName}
		want, known := deployed.Of(at)
		client, exists := stated[deref(c.ClientID)]
		has := client.PublicEndpoints
		if !known || !exists || starting[at] || has.Equal(want) || has.Empty() && want.Empty() {
			continue
		}
		err := e.Resources.Idp.PutPublicEndpoints(ctx, *c.ClientID, want)
		if errors.Is(err, peers.ErrNoPublicEndpoints) {
			return err // so it is for every other one
		}
		if err != nil {
			faults = append(faults, fmt.Errorf("%s: %w", c.ApplicationName, err))
			continue
		}
		e.log().Info("a service's credential states what its deployed release may publish", "application", c.ApplicationName, "paths", len(want.Paths))
	}
	return errors.Join(faults...)
}
