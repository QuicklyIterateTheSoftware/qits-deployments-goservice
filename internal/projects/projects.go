// Package projects answers which project a deployment belongs to: its slug, and whether its names
// carry the environment (qits-4991).
//
// It keeps the projects in this service's own database, from the lifecycle events qits-projects
// publishes. qits-dns composes its names from the same events, so both agree, and a deployment needs
// no answer of qits-projects, which may be the application being deployed.
package projects

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projectslugs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// Consumer is the durable consumer. It is storage: never rename it.
const Consumer = "pd-project-lifecycle"

const deleted = "ProjectDeleted"

// Events are the event names Listener reads.
var Events = []string{"ProjectCreated", "ProjectChanged", deleted}

// ErrUndetermined is wrapped by every answer that no such project is known. Any other error is a
// failed read.
var ErrUndetermined = errors.New("the project of this deployment cannot be determined")

// ErrNotAProject is the ErrUndetermined of a name that is known to be no project: one that was
// deleted, or one that qits-projects does not have.
var ErrNotAProject = fmt.Errorf("%w", ErrUndetermined)

var slugLabel = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// lifecycle is the part of the three events that is read. supportsEnvironments null reads as true,
// as in qits-dns.
type lifecycle struct {
	ProjectID            string `json:"projectId"`
	Slug                 string `json:"slug"`
	SupportsEnvironments *bool  `json:"supportsEnvironments"`
}

// Listener records the project events. It replays the log from its start: the table has no other
// source.
func Listener(pool *db.Pool, log *slog.Logger) eventstream.Listener {
	return eventstream.Listener{
		ConsumerID: Consumer, Names: Events, ReplayFromEpoch: true,
		Handle: func(ctx context.Context, _ pgx.Tx, f eventstream.Frame) error {
			var e lifecycle
			if err := json.Unmarshal([]byte(f.Payload), &e); err != nil {
				log.Warn("ignoring a malformed project event", "eventId", f.ID, "name", f.Name, "error", err)
				return nil
			}
			slug := strings.ToLower(strings.TrimSpace(e.Slug))
			if !slugLabel.MatchString(slug) {
				log.Warn("ignoring a project event whose slug is not a DNS label", "eventId", f.ID, "name", f.Name, "slug", e.Slug)
				return nil
			}
			_, err := store.New(pool).UpsertProject(ctx, store.UpsertProjectParams{
				Slug: slug, ProjectID: strings.TrimSpace(e.ProjectID), Present: f.Name != deleted,
				SupportsEnvironments: e.SupportsEnvironments == nil || *e.SupportsEnvironments,
				EventID:              f.ID, OccurredAt: f.OccurredAt,
			})
			return err
		},
	}
}

// Directory finds projects.
type Directory struct {
	Pool *db.Pool
	// Slugs asks qits-projects. It is asked only for a project no event has named yet, and it does not
	// say whether a project has environments, so it can only recognise the platform's own.
	Slugs *projectslugs.Slugs
}

// Resolve is the project named by its id or its slug. The platform's own project is known without
// an event, and its names never carry the environment.
func (d *Directory) Resolve(ctx context.Context, named string) (domain.Project, error) {
	platform := domain.Project{Slug: domain.PlatformProject}
	named = strings.TrimSpace(named)
	switch named {
	case "":
		return domain.Project{}, fmt.Errorf("%w: its release names no project", ErrUndetermined)
	case domain.PlatformProject:
		return platform, nil
	}
	row, err := store.New(d.Pool).FindProject(ctx, named)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		switch slug := d.Slugs.SlugOf(ctx, named); slug {
		case domain.PlatformProject:
			return platform, nil
		case "":
			if d.Slugs.Lacks(named) {
				return domain.Project{}, fmt.Errorf("%w: no project %s is known", ErrNotAProject, named)
			}
			return domain.Project{}, fmt.Errorf("%w: no project %s is known, and qits-projects could not be asked", ErrUndetermined, named)
		default:
			return domain.Project{}, fmt.Errorf("%w: no event of the project %s was read yet, so whether its names carry the environment is unknown", ErrUndetermined, slug)
		}
	case err != nil:
		return domain.Project{}, fmt.Errorf("the project %s could not be read: %w", named, err)
	case !row.Present:
		return domain.Project{}, fmt.Errorf("%w: the project %s was deleted", ErrNotAProject, row.Slug)
	case row.Slug == domain.PlatformProject:
		return platform, nil
	}
	return domain.Project{Slug: row.Slug, Environments: row.SupportsEnvironments}, nil
}

// SlugOf is the slug of the project with this id, or "" when named is not an id, or its project is
// not known, was deleted or could not be read.
func (d *Directory) SlugOf(ctx context.Context, named string) string {
	if named = strings.TrimSpace(named); !store.IsUUID(named) {
		return ""
	}
	project, err := d.Resolve(ctx, named)
	if err != nil {
		return ""
	}
	return project.Slug
}

// SlugOnRecord is the slug of a project that a row names by its id or its slug, a deleted project
// too: what it published is still there. ErrUndetermined means that nobody knows a project of that
// id; any other error is a failed read, at qits-projects too.
func (d *Directory) SlugOnRecord(ctx context.Context, named string) (string, error) {
	named = strings.TrimSpace(named)
	row, err := store.New(d.Pool).FindProject(ctx, named)
	if err == nil {
		return row.Slug, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("the project %s could not be read: %w", named, err)
	}
	if !store.IsUUID(named) {
		if slug := strings.ToLower(named); slugLabel.MatchString(slug) {
			return slug, nil
		}
		return "", fmt.Errorf("%w: %q is neither an id nor a slug", ErrNotAProject, named)
	}
	if slug := d.Slugs.SlugOf(ctx, named); slug != "" {
		return slug, nil
	}
	if d.Slugs.Lacks(named) {
		return "", fmt.Errorf("%w: no project %s is known", ErrNotAProject, named)
	}
	return "", fmt.Errorf("no event names the project %s, and qits-projects could not be asked", named)
}

// StoredForm is the form in which a request stores the project named by its id or its slug: the id
// that its events gave, which the events of this service carry, else the value as it came. Readers
// take both.
func (d *Directory) StoredForm(ctx context.Context, named string) string {
	named = strings.TrimSpace(named)
	if named == "" {
		return named
	}
	if row, err := store.New(d.Pool).FindProject(ctx, named); err == nil && row.Present && row.ProjectID != "" {
		return row.ProjectID
	}
	return named
}

// OfApplication is the project of what is deployed as application in an environment, by the newest
// of its requests that names one.
func (d *Directory) OfApplication(ctx context.Context, application, environmentID string) (domain.Project, error) {
	named, err := store.New(d.Pool).ProjectOfApplication(ctx, store.ProjectOfApplicationParams{
		ApplicationName: application, EnvironmentID: &environmentID,
	})
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return domain.Project{}, fmt.Errorf("the project of %s could not be read: %w", application, err)
	}
	if named == nil {
		return d.Resolve(ctx, "")
	}
	return d.Resolve(ctx, *named)
}

// Place is one application in one environment.
type Place struct{ EnvironmentID, Application string }

// OfPlaces is the project slug of every deployed application. A place whose project cannot be
// determined is absent.
func (d *Directory) OfPlaces(ctx context.Context) (map[Place]string, error) {
	rows, err := store.New(d.Pool).ListApplicationProjects(ctx)
	if err != nil {
		return nil, err
	}
	slugs := map[string]string{}
	out := make(map[Place]string, len(rows))
	for _, r := range rows {
		if r.ProjectID == nil || r.EnvironmentID == nil {
			continue
		}
		slug, asked := slugs[*r.ProjectID]
		if !asked {
			p, err := d.Resolve(ctx, *r.ProjectID)
			if err != nil && !errors.Is(err, ErrUndetermined) {
				return nil, err
			}
			slug = p.Slug
			slugs[*r.ProjectID] = slug
		}
		if slug != "" {
			out[Place{*r.EnvironmentID, r.ApplicationName}] = slug
		}
	}
	return out, nil
}
