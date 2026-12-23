package endpoints

import (
	"context"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// List is what GET /deployments/api/endpoints answers.
type List struct {
	Endpoints []Shown       `json:"endpoints"`
	Refused   []RefusedFile `json:"refusedFiles"`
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
	// State is a person's answer: Waiting, Approved or Refused.
	State     string     `json:"state"`
	DecidedBy *string    `json:"decidedBy"`
	DecidedAt *time.Time `json:"decidedAt"`
	// Refused is why the application does not have it, null when nothing but the approval is missing.
	Refused    *string   `json:"refused"`
	DeclaredAt time.Time `json:"declaredAt"`
}

// RefusedFile is an application whose last release has an endpoints.yml that is invalid or could not
// be read. The application keeps the endpoints it had.
type RefusedFile struct {
	ApplicationName string    `json:"applicationName"`
	Version         string    `json:"version"`
	Reason          string    `json:"reason"`
	ReadAt          time.Time `json:"readAt"`
}

// List is every declared endpoint and every refused file.
func (s *Service) List(ctx context.Context) (List, error) {
	out := List{Endpoints: []Shown{}, Refused: []RefusedFile{}}
	q := store.New(s.Pool)
	rows, err := q.ListEndpoints(ctx)
	if err != nil {
		return List{}, err
	}
	for _, r := range rows {
		decidedAt := r.DecidedAt
		if decidedAt != nil {
			utc := decidedAt.UTC()
			decidedAt = &utc
		}
		out.Endpoints = append(out.Endpoints, Shown{
			ID: r.ID, EnvironmentName: r.EnvironmentName, ProjectSlug: r.ProjectSlug, ApplicationName: r.ApplicationName,
			Kind: r.Kind, Target: r.Target, Cookies: r.Cookies, Deployed: r.Deployed,
			State: stateOf(r), DecidedBy: r.DecidedBy, DecidedAt: decidedAt, Refused: r.Refused, DeclaredAt: r.DeclaredAt.UTC(),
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
