package endpoints

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// List is what GET /deployments/api/endpoints answers.
type List struct {
	Endpoints []Shown       `json:"endpoints"`
	Refused   []RefusedFile `json:"refusedFiles"`
	// OpenPortsKnown: docker said which ports are published. Without it a port that no endpoint
	// declares may be missing.
	OpenPortsKnown bool `json:"openPortsKnown"`
}

// Shown is one endpoint of an application.
type Shown struct {
	ID              string   `json:"id"`
	EnvironmentName string   `json:"environmentName"`
	ProjectSlug     string   `json:"projectSlug"`
	ApplicationName string   `json:"applicationName"`
	Kind            string   `json:"kind"`
	Target          string   `json:"target"`
	Cookies         []string `json:"cookies"`
	Deployed        bool     `json:"deployed"`
	// Open: docker reports the port as published by the application's service. Null for a path, and
	// when docker did not say.
	Open *bool `json:"open"`
	// State is a person's answer: Waiting, Approved or Refused.
	State     string     `json:"state"`
	DecidedBy *string    `json:"decidedBy"`
	DecidedAt *time.Time `json:"decidedAt"`
	// Refused is why the application does not have it, null when nothing but the approval is missing.
	Refused *string `json:"refused"`
	// DeclaredAt is null for an open port that no release declares.
	DeclaredAt *time.Time `json:"declaredAt"`
}

// RefusedFile is an application whose last release has an endpoints.yml that is invalid or could not
// be read. The application keeps the endpoints it had.
type RefusedFile struct {
	ApplicationName string    `json:"applicationName"`
	Version         string    `json:"version"`
	Reason          string    `json:"reason"`
	ReadAt          time.Time `json:"readAt"`
}

// undeclaredID begins the id of a published port that is nobody's endpoint.
const undeclaredID = "undeclared:"

// List is every declared endpoint, every refused file and every port that docker reports as
// published, whatever is declared.
func (s *Service) List(ctx context.Context) (List, error) {
	out, err := s.declared(ctx)
	if err != nil || s.Published == nil {
		return out, err
	}
	published, ok := s.Published(ctx)
	if !ok {
		s.log().Warn("docker did not say which ports are published, so the endpoints are listed without it")
		return out, nil
	}
	environments, err := store.New(s.Pool).ListEnvironments(ctx)
	if err != nil {
		return List{}, err
	}
	out.OpenPortsKnown = true
	open := make([]bool, len(out.Endpoints))
	for i := range out.Endpoints {
		if out.Endpoints[i].Kind == Port {
			out.Endpoints[i].Open = &open[i]
		}
	}
	for _, p := range published {
		environment := ""
		if i := slices.IndexFunc(environments, func(e store.PdEnvironment) bool { return e.ID == p.EnvironmentID }); i >= 0 {
			environment = environments[i].Name
		}
		if i := slices.IndexFunc(out.Endpoints, func(e Shown) bool {
			return e.Kind == Port && e.DeclaredAt != nil && e.EnvironmentName == environment && e.ApplicationName == p.Application && e.Target == p.Port
		}); i >= 0 {
			open[i] = true
			continue
		}
		yes, why := true, fmt.Sprintf("%s is open on the service %s, but no deployed release publishes it: deploying or retiring the application closes it", p.Port, p.Service)
		out.Endpoints = append(out.Endpoints, Shown{
			ID: undeclaredID + p.Service + ":" + p.Port, EnvironmentName: environment, ApplicationName: cmp.Or(p.Application, p.Service),
			Kind: Port, Target: p.Port, Cookies: []string{}, Open: &yes, State: Waiting, Refused: &why,
		})
	}
	return out, nil
}

// declared is List without what docker says.
func (s *Service) declared(ctx context.Context) (List, error) {
	out := List{Endpoints: []Shown{}, Refused: []RefusedFile{}}
	q := store.New(s.Pool)
	rows, err := q.ListEndpoints(ctx)
	if err != nil {
		return List{}, err
	}
	for _, r := range rows {
		declaredAt := r.DeclaredAt.UTC()
		decidedAt := r.DecidedAt
		if decidedAt != nil {
			utc := decidedAt.UTC()
			decidedAt = &utc
		}
		out.Endpoints = append(out.Endpoints, Shown{
			ID: r.ID, EnvironmentName: r.EnvironmentName, ProjectSlug: r.ProjectSlug, ApplicationName: r.ApplicationName,
			Kind: r.Kind, Target: r.Target, Cookies: r.Cookies, Deployed: r.Deployed,
			State: stateOf(r), DecidedBy: r.DecidedBy, DecidedAt: decidedAt, Refused: r.Refused, DeclaredAt: &declaredAt,
		})
	}
	refused, err := q.ListRefusedEndpointDeclarations(ctx)
	if err != nil {
		return List{}, err
	}
	for _, r := range refused {
		out.Refused = append(out.Refused, RefusedFile{ApplicationName: r.ApplicationName, Version: r.Version, Reason: r.Refused, ReadAt: r.ReadAt.UTC()})
	}
	return out, nil
}
