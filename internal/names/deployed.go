package names

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// NodeHost is the platform host's name under the platform domain, which qits-dns answers. Every
// public name here points there.
const NodeHost = "node"

var hostLabel = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// Deployed is the deployer as a name source: the names of a project's deployed services.
type Deployed struct {
	Pool     *db.Pool
	Projects *projects.Directory
	// Domain is the platform domain.
	Domain string
	// NodesControl is where this deployer calls nodes-control.
	NodesControl domain.Called
}

// List is every name of the project with this slug. An *Error says that there is no list; any other
// error is a failed read. It never answers a part of the list.
//
// The names are the ones that qits-dns composed from DeploymentActive: a service that is stopped,
// gone or whose newest deployment failed keeps its name, and a retired or renamed one has none.
func (d *Deployed) List(ctx context.Context, slug string) (List, error) {
	project, err := Resolve(ctx, d.Projects, slug)
	if err != nil {
		return List{}, err
	}
	rows, err := store.New(d.Pool).ListNamedDeployments(ctx)
	if err != nil {
		return List{}, err
	}
	names := map[string]Name{}
	slugs := map[string]string{}
	for _, r := range rows {
		unavailable := func(why string) (List, error) {
			return List{}, &Error{apigen.NameSourceErrorCodeUnavailable, fmt.Sprintf("the names of %s cannot be listed completely: %s of %s in %s is not known", slug, why, r.ApplicationName, r.EnvironmentName)}
		}
		if r.ApplicationName == resources.PrivatePostgresApp && !renamed(r, rows) {
			if project.Slug != domain.PlatformProject || !r.Designated {
				continue
			}
			service := strings.TrimPrefix(deref(r.ContainerName), "qits_")
			if service == "" {
				return unavailable("the service")
			}
			names[domain.PostgresLabel] = Name{Name: domain.PostgresLabel, Exposure: apigen.SourcedNameExposurePrivate, Target: Target{Service: service}}
			continue
		}
		host := strings.ToLower(strings.TrimSpace(deref(r.BrowserHost)))
		if !hostLabel.MatchString(host) || renamed(r, rows) {
			continue
		}
		id := deref(r.ProjectID)
		if _, asked := slugs[id]; !asked {
			p, err := d.Projects.Resolve(ctx, id)
			if errors.Is(err, projects.ErrUndetermined) && !errors.Is(err, projects.ErrNotAProject) {
				return unavailable("the project") // it may be this one
			}
			if err != nil && !errors.Is(err, projects.ErrNotAProject) {
				return List{}, err
			}
			slugs[id] = p.Slug
		}
		if slugs[id] != project.Slug {
			continue
		}
		if !project.Environments && !r.Designated {
			continue // names without an environment are those of the platform environment
		}
		if r.Exposure == nil || r.PublicName == nil {
			return unavailable("the exposure")
		}
		if deref(r.Routes) == "" && !*r.PublicName {
			continue // nothing is reached there
		}
		if err := d.NodesControl.Keep(strings.TrimPrefix(deref(r.ContainerName), "qits_"), project, r.EnvironmentName, host, d.Domain); err != nil {
			// It still serves its host of before, so qits-dns keeps the list of before.
			return List{}, &Error{apigen.NameSourceErrorCodeUnavailable, "the names of " + slug + " stay as they were: " + err.Error()}
		}
		n := Name{Name: project.Name(r.EnvironmentName, host)}
		if strings.EqualFold(*r.Exposure, apigen.SourcedNameExposurePrivate.String()) && !*r.PublicName {
			service := strings.TrimPrefix(deref(r.ContainerName), "qits_") // the name a stack gives its first deployment
			if service == "" {
				return unavailable("the service")
			}
			n.Exposure, n.Target.Service = apigen.SourcedNameExposurePrivate, service
		} else {
			if d.Domain == "" {
				return List{}, &Error{apigen.NameSourceErrorCodeUnavailable, "the platform domain is not configured"}
			}
			n.Exposure, n.Target.CNAME = apigen.SourcedNameExposurePublic, NodeHost+"."+d.Domain
		}
		// Two services share a host only while one takes it over from the other (takes_host_from).
		// As in qits-dns, a private name wins and otherwise the first application.
		if old, ok := names[n.Name]; ok && !(old.Exposure == apigen.SourcedNameExposurePublic && n.Exposure == apigen.SourcedNameExposurePrivate) {
			continue
		}
		names[n.Name] = n
	}
	out := List{Project: project.Slug, Names: make([]Name, 0, len(names))}
	for _, n := range names {
		out.Names = append(out.Names, n)
	}
	slices.SortFunc(out.Names, func(a, b Name) int { return cmp.Compare(a.Name, b.Name) })
	return out, nil
}

// Resolve is the project with this slug, or the *Error a source answers when there is none or it is
// not known.
func Resolve(ctx context.Context, directory *projects.Directory, slug string) (domain.Project, error) {
	if !hostLabel.MatchString(slug) {
		return domain.Project{}, &Error{apigen.NameSourceErrorCodeInvalidRequest, "project must be the slug of one project"}
	}
	project, err := directory.Resolve(ctx, slug)
	switch {
	case errors.Is(err, projects.ErrNotAProject), err == nil && project.Slug != slug: // named by its id
		return domain.Project{}, &Error{apigen.NameSourceErrorCodeUnknownProject, "there is no project " + slug}
	case errors.Is(err, projects.ErrUndetermined):
		return domain.Project{}, &Error{apigen.NameSourceErrorCodeUnavailable, "whether there is a project " + slug + " and how its names are composed is not known yet"}
	}
	return project, err
}

// renamed reports whether a newer deployment replaced r's application by a rename. Its rows are
// settled only after the rename was announced.
func renamed(r store.ListNamedDeploymentsRow, rows []store.ListNamedDeploymentsRow) bool {
	return slices.ContainsFunc(rows, func(o store.ListNamedDeploymentsRow) bool {
		return deref(o.EnvironmentID) == deref(r.EnvironmentID) && deref(o.Replaces) == r.ApplicationName &&
			o.Seq != nil && r.Seq != nil && *o.Seq > *r.Seq
	})
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
