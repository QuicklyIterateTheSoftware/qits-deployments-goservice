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
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// storedProjectID is the project UUID a release's projectId names, whether it
// named the project by UUID or by slug (qits-3081): the project's Requests page
// asks by the UUID. A project the listing does not know, or a listing that
// cannot be read, keeps the value as the release carried it, and ListRequests
// still finds such a row by either form.
func (e *Engine) storedProjectID(ctx context.Context, named string) string {
	named = strings.TrimSpace(named)
	if named == "" {
		return named
	}
	return e.ProjectSlugs.Canonical(ctx, named)
}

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
// of those pairs is known on both sides and neither matches. Rows without a
// repository name bind nothing. A read that fails answers "": the binding is a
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
	boundProject := e.storedProjectID(ctx, bound.ProjectID)
	otherProject := e.storedProjectID(ctx, other.ProjectID)
	namesKnown := bound.RepoName != "" && other.RepoName != "" && boundProject != "" && otherProject != ""
	sameID := idsKnown && bound.RepoID == other.RepoID
	sameName := namesKnown && bound.RepoName == other.RepoName && boundProject == otherProject
	return (idsKnown || namesKnown) && !sameID && !sameName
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
	if project == "" || e.ProjectSlugs == nil {
		return project
	}
	if slug := e.ProjectSlugs.SlugOf(ctx, e.storedProjectID(ctx, project)); slug != "" {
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
// tier, with its request, so the refusal is where an operator looks.
func (e *Engine) refuseInTiers(ctx context.Context, in ReleaseInput, appName string, tiers []store.PdEnvironment, s spec.Spec, commitSha, variant, detail string) {
	e.log().Warn("refusing a release", "application", appName, "version", in.Version, "detail", detail)
	unheld := in
	unheld.DeployHold = false
	// A refused row must not be left QUEUED by a stop: the next process would deploy it.
	ctx, done := outlivingStop(ctx)
	defer done()
	for _, tier := range tiers {
		depID, queued := e.queueForTier(ctx, unheld, appName, tier, s, commitSha, variant, nil)
		if !queued || depID == "" {
			continue
		}
		fin := time.Now().UTC()
		if err := store.New(e.Pool).UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
			ID: depID, Status: "FAILED", Detail: &detail, FinishedAt: &fin,
		}); err != nil {
			e.log().Error("failed recording a refusal", "application", appName, "error", err)
			continue
		}
		if e.Announcer != nil {
			envName, envID := tier.Name, tier.ID
			_ = e.Announcer.DeploymentFailed(causedBy(ctx, in.CausationID), domain.DeploymentFailedEvent{
				ApplicationName: appName,
				CommitSha:       strPtrOrNil(commitSha),
				DeploymentID:    &depID,
				Detail:          &detail,
				EnvironmentID:   &envID,
				EnvironmentName: &envName,
				FinishedAt:      fin,
				RunID:           in.RunID,
				Status:          "FAILED",
				Variant:         strPtrOrNil(variant),
				Version:         in.Version,
			})
		}
	}
}
