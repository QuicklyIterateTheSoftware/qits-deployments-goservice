package deploy

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// namedProjects are the projects that some records name.
type namedProjects struct {
	slugs []string
	// unknown are the ids of projects whose slug nobody knows. Any project may be one of them.
	unknown []string
}

func (n namedProjects) none() bool { return len(n.slugs)+len(n.unknown) == 0 }

// add puts in the project a row names by id or slug, and answers its slug: "" for a row that names
// none, and for one that nobody knows. The error is a failed read.
func (n *namedProjects) add(ctx context.Context, d *projects.Directory, named *string) (string, error) {
	project := strings.TrimSpace(deref(named))
	if project == "" {
		return "", nil
	}
	slug, err := d.SlugOnRecord(ctx, project)
	switch {
	case errors.Is(err, projects.ErrUndetermined):
		if !slices.Contains(n.unknown, project) {
			n.unknown = append(n.unknown, project)
		}
		return "", nil
	case err != nil:
		return "", err
	}
	if !slices.Contains(n.slugs, slug) {
		n.slugs = append(n.slugs, slug)
		slices.Sort(n.slugs)
	}
	return slug, nil
}

// projectsOfPlace are the projects that the place's own deployments name, of its rows newest first:
// one, or several when the records do not say which of them it is, or none.
//
// What counts is the newest deployment that reached the orchestrator, because one refused on top of
// it may be another project's. Not projectOfRow, which a deployment can do with but a purge cannot:
// it takes the newest request of the version or of the application, whoever's that is.
func (e *Engine) projectsOfPlace(ctx context.Context, deps []store.PdDeployment) (namedProjects, error) {
	var out namedProjects
	if len(deps) == 0 {
		return out, nil
	}
	ran := func(d store.PdDeployment) bool { return strings.TrimSpace(deref(d.ContainerName)) != "" }
	rows := deps[:1]
	if i := slices.IndexFunc(deps, ran); i >= 0 {
		rows = deps[i:]
	}
	q := store.New(e.Pool)
	decommissionsSince := func(d store.PdDeployment) (int64, error) {
		return q.CountDecommissionsSince(ctx, store.CountDecommissionsSinceParams{ApplicationName: d.ApplicationName, DecommissionedAt: d.CreatedAt})
	}
	since, err := decommissionsSince(rows[0])
	if err != nil {
		return out, err
	}
	for i, d := range rows {
		if i > 0 {
			// A redeploy or a rollback has no request of its own. It repeats an older deployment that ran
			// here, and no older one than the last decommission, which lets the name go.
			if !ran(d) {
				continue
			}
			n, err := decommissionsSince(d)
			if err != nil {
				return out, err
			}
			if n > since {
				break
			}
		}
		req, err := q.FindDeploymentRequestByDeploymentID(ctx, &d.ID)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return out, err
		}
		_, err = out.add(ctx, e.ProjectDirectory, req.ProjectID)
		return out, err
	}
	// No request belongs to these rows. Two projects may have released the same version.
	named, err := q.ListProjectsOfVersion(ctx, store.ListProjectsOfVersionParams{
		ApplicationName: rows[0].ApplicationName, Version: deref(rows[0].Version), Ran: ran(rows[0]),
	})
	if err != nil {
		return out, err
	}
	for _, p := range named {
		if _, err := out.add(ctx, e.ProjectDirectory, p); err != nil {
			return out, err
		}
	}
	return out, nil
}

// purgeScope is what a decommission may purge: the slug of the application's project, and the
// repositories of that project that published it, with the asked ones. It only reads. asked is the
// project the caller names, or nil.
func (e *Engine) purgeScope(ctx context.Context, applicationID, appName string, deps []store.PdDeployment, asked *string, askedRepos []string) (string, []string, error) {
	unread := func(what string, err error) error {
		return fmt.Errorf("could not read %s %s, so nothing was retired or purged; call decommission again: %w", what, appName, err)
	}
	recorded, err := e.projectsOfPlace(ctx, deps)
	if err != nil {
		return "", nil, unread("the project of", err)
	}
	pkg := "qits/" + appName
	ledger, err := store.New(e.Pool).ListRepositoryNamesForPackage(ctx, &pkg)
	if err != nil {
		return "", nil, unread("which repositories published", err)
	}
	var published namedProjects
	slugs := make([]string, len(ledger))
	for i, r := range ledger {
		if slugs[i], err = published.add(ctx, e.ProjectDirectory, r.ProjectID); err != nil {
			return "", nil, unread("which projects published", err)
		}
	}
	if recorded.none() {
		recorded = published
	}
	project, err := settleProject(applicationID, recorded, asked)
	if err != nil {
		return "", nil, err
	}

	repos := slices.Clone(askedRepos)
	for i, r := range ledger {
		if r.RepoName == nil {
			continue
		}
		name, vErr := domain.RequireName(*r.RepoName, "repository name")
		if vErr != nil {
			continue
		}
		// A row without a project stays: qits-artifacts checks the project of each version.
		if strings.TrimSpace(deref(r.ProjectID)) != "" && slugs[i] != project {
			e.log().Info("leaving a repository of another project out of a purge", "application", appName, "project", project, "repository", name, "repositoryProject", *r.ProjectID)
			continue
		}
		repos = append(repos, name)
	}
	slices.Sort(repos)
	repos = slices.Compact(repos)
	if repos == nil {
		repos = []string{}
	}
	return project, repos, nil
}

// settleProject is the one project on record, or the one the caller names where the records leave it
// open. A caller cannot replace what is on record: what a purge deletes is gone for good.
func settleProject(applicationID string, recorded namedProjects, asked *string) (string, error) {
	if asked != nil {
		if slices.Contains(recorded.slugs, *asked) || len(recorded.slugs) == 0 || len(recorded.unknown) > 0 {
			return *asked, nil
		}
		return "", domain.Conflict(fmt.Sprintf("%s is of the project %s, not of %s, so nothing was retired or purged", applicationID, strings.Join(recorded.slugs, " or "), *asked))
	}
	if len(recorded.slugs) == 1 && len(recorded.unknown) == 0 {
		return recorded.slugs[0], nil
	}
	why := "no record names its project"
	if !recorded.none() {
		why = "the records name " + strings.Join(append(slices.Clone(recorded.slugs), recorded.unknown...), ", ")
	}
	return "", domain.Conflict(fmt.Sprintf("the project of %s cannot be determined (%s), and only that project's artifacts may be purged, so nothing was retired or purged: name the project by its slug with --project", applicationID, why))
}

// requireProjectSlug refuses what is no slug. An id is refused by name: it has the form of one.
func requireProjectSlug(project string) error {
	if _, err := domain.RequireName(project, "project slug"); err != nil {
		return err
	}
	if store.IsUUID(project) {
		return domain.BadRequest("project is a project's slug, not its id")
	}
	return nil
}
