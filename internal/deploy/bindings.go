package deploy

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// bindingConflict says why repo may not release application, or "" when it
// may (Java ApplicationBindings, qits-3259).
//
// A file's `application:` is chosen by whoever writes the file, so it proves
// nothing. The repository that released the application before is the identity
// the writer cannot choose: an application is bound to the repository of its
// newest live deployment request that names one, and a release of the same
// application from another repository is refused. A decommission after that
// request lets the name go. Two references are the same repository when their
// ids match, or when their project and name match; they differ only when one
// of those pairs is known on both sides and neither matches. While it cannot be
// told whether two projects are the same, equal names do not differ. Rows without
// a repository name bind nothing. A read that fails answers "": the binding is a
// guard against squatting, never a reason an outage stops every deploy.
func (e *Engine) bindingConflict(ctx context.Context, application string, repo peers.RepositoryRef) string {
	if application == "" {
		return ""
	}
	q := store.New(e.Pool)
	bound, err := q.LatestBindingRequestOf(ctx, application)
	if errors.Is(err, pgx.ErrNoRows) {
		return ""
	}
	if err != nil {
		e.log().Warn("could not read the repository an application is bound to", "application", application, "error", err)
		return ""
	}
	n, err := q.CountDecommissionsSince(ctx, store.CountDecommissionsSinceParams{ApplicationName: application, DecommissionedAt: bound.CreatedAt})
	if err != nil {
		e.log().Warn("could not read the decommissions of an application", "application", application, "error", err)
		return ""
	}
	if n > 0 {
		return ""
	}
	boundRef := peers.RepositoryRef{RepoID: deref(bound.RepoID), ProjectID: deref(bound.ProjectID), RepoName: deref(bound.RepoName)}
	if !e.reposDiffer(ctx, boundRef, repo) {
		return ""
	}
	return fmt.Sprintf("the application %s belongs to %s, and %s may not deploy it — an application is bound to the repository that released it; decommission it first to move it (qits-3259)",
		application, e.describeRepo(ctx, boundRef), e.describeRepo(ctx, repo))
}

func (e *Engine) reposDiffer(ctx context.Context, bound, other peers.RepositoryRef) bool {
	idsKnown := bound.RepoID != "" && other.RepoID != ""
	namesKnown := bound.RepoName != "" && other.RepoName != "" && strings.TrimSpace(bound.ProjectID) != "" && strings.TrimSpace(other.ProjectID) != ""
	sameID := idsKnown && bound.RepoID == other.RepoID
	sameName := namesKnown && bound.RepoName == other.RepoName && !e.projectsDiffer(ctx, bound.ProjectID, other.ProjectID)
	return (idsKnown || namesKnown) && !sameID && !sameName
}

// projectsDiffer reports whether two projects, each named by UUID or slug, are known to be different.
// One that nobody knows is another one than any other; what could not be read says nothing.
func (e *Engine) projectsDiffer(ctx context.Context, a, b string) bool {
	if strings.TrimSpace(a) == strings.TrimSpace(b) {
		return false
	}
	slugA, errA := e.ProjectDirectory.SlugOnRecord(ctx, a)
	slugB, errB := e.ProjectDirectory.SlugOnRecord(ctx, b)
	for _, err := range []error{errA, errB} {
		if err != nil && !errors.Is(err, projects.ErrNotAProject) {
			return false
		}
	}
	return errA != nil || errB != nil || slugA != slugB
}

func (e *Engine) describeRepo(ctx context.Context, r peers.RepositoryRef) string {
	if r.RepoName != "" {
		slug := e.projectSlug(ctx, r.ProjectID)
		if slug != "" {
			slug += "/"
		}
		return "the repository " + slug + r.RepoName
	}
	if r.RepoID == "" {
		return "the repository (unknown)"
	}
	return "the repository " + r.RepoID
}

// projectSlug is the slug of the project named by UUID or slug, else the value as given.
func (e *Engine) projectSlug(ctx context.Context, project string) string {
	project = strings.TrimSpace(project)
	if project == "" {
		return project
	}
	if slug, err := e.ProjectDirectory.SlugOnRecord(ctx, project); err == nil {
		return slug
	}
	return project
}

// projectOf is the project a deployment belongs to: the one its release names by id or slug, else
// the one application was deployed for before.
func (e *Engine) projectOf(ctx context.Context, named, application, environmentID string) (domain.Project, error) {
	if strings.TrimSpace(named) == "" {
		return e.ProjectDirectory.OfApplication(ctx, application, environmentID)
	}
	return e.ProjectDirectory.Resolve(ctx, named)
}

// projectOfRow is the project of a deployment on record, by the request of its release.
func (e *Engine) projectOfRow(ctx context.Context, row store.PdDeployment) (domain.Project, error) {
	q := store.New(e.Pool)
	req, err := q.FindDeploymentRequestByDeploymentID(ctx, &row.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		// A redeploy or a rollback has no request of its own.
		req, err = q.FindNewestDeploymentRequestForAppVersion(ctx, store.FindNewestDeploymentRequestForAppVersionParams{
			ApplicationName: row.ApplicationName, Version: deref(row.Version),
		})
	}
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return domain.Project{}, err
	}
	return e.projectOf(ctx, deref(req.ProjectID), row.ApplicationName, deref(row.EnvironmentID))
}

// checkRepositoryBinding refuses a file whose application, or whose main
// application for a variant, is bound to another repository, an ingress that may not be one, and a guarded
// shared volume mounted by an application or from a repository that may not
// (qits-3259). mainApp is "" for a main file.
func (e *Engine) checkRepositoryBinding(ctx context.Context, application, mainApp string, s spec.Spec, repo peers.RepositoryRef, source string) error {
	names := []string{application}
	if mainApp != "" {
		names = []string{mainApp, application}
	}
	for _, name := range names {
		if conflict := e.bindingConflict(ctx, name, repo); conflict != "" {
			return fmt.Errorf("%s: %s", source, conflict)
		}
	}
	if err := spec.CheckVolumeReaders(s.Volumes, application, mainApp, source); err != nil {
		return err
	}
	named := ""
	if slug := e.projectSlug(ctx, repo.ProjectID); slug != "" && repo.RepoName != "" {
		named = slug + "/" + repo.RepoName
	}
	if err := spec.CheckPublicIngress(s, application, named, source); err != nil {
		return err
	}
	return spec.CheckVolumeRepository(s.Volumes, application, mainApp, named, source)
}

// refuseInTiers records a refused application as a FAILED deployment in each
// tier, with its request, so the refusal is where an operator looks. It
// reports whether each tier has one.
func (e *Engine) refuseInTiers(ctx context.Context, in ReleaseInput, appName string, tiers []store.PdEnvironment, s spec.Spec, commitSha, variant, detail string) bool {
	if tiers = in.state.left(variant, tiers); len(tiers) == 0 {
		return true
	}
	e.log().Warn("refusing a release", "application", appName, "version", in.Version, "detail", detail)
	unheld := in
	unheld.DeployHold = false
	ctx, done := outlivingStop(ctx)
	defer done()
	recorded := true
	for _, tier := range tiers {
		depID, _, err := e.queueForTier(ctx, unheld, appName, tier, s, commitSha, variant, detail)
		if err != nil {
			recorded = false
			continue
		}
		in.state.finished(place{variant, tier.ID})
		if e.Announcer != nil {
			envName, envID := tier.Name, tier.ID
			_ = e.Announcer.DeploymentFailed(causedBy(ctx, in.CausationID), domain.DeploymentFailedEvent{
				ApplicationName: appName,
				CommitSha:       strPtrOrNil(commitSha),
				DeploymentID:    &depID,
				Detail:          &detail,
				EnvironmentID:   &envID,
				EnvironmentName: &envName,
				FinishedAt:      time.Now().UTC(),
				RunID:           in.RunID,
				Status:          "FAILED",
				Variant:         strPtrOrNil(variant),
				Version:         in.Version,
			})
		}
	}
	return recorded
}
