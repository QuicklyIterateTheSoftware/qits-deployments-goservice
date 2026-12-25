package endpoints

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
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
	// ContainerPort is where a published port leads, null for a path and while it is not known.
	ContainerPort *int `json:"containerPort"`
	Deployed      bool `json:"deployed"`
	// Open: docker reports the port as published by the application's service. Null for a path, and
	// when docker did not say.
	Open *bool `json:"open"`
	// StillServed: the running public ingress serves the path, although it should not any more. It
	// ends once the ingress has the new table. Null for a port, and when docker did not say.
	StillServed *bool `json:"stillServed"`
	// State is refused when a person closed it, undeclared when it is open or served although no
	// deployed release declares it.
	State apigen.DeclaredEndpointState `json:"state"`
	// DecidedBy is the person who closed it or opened it again, null for what nobody has touched.
	DecidedBy *string    `json:"decidedBy"`
	DecidedAt *time.Time `json:"decidedAt"`
	// Refused is why the application does not have it, null when it does, once deployed.
	Refused *string `json:"refused"`
	// Note is what else to know: that a parent path serves this one.
	Note *string `json:"note"`
	// DeclaredAt is null for what is open or still served and declared no more.
	DeclaredAt *time.Time `json:"declaredAt"`
	// Access is open or key for a path, "" for a port (qits-5197); Issuer: its release declares
	// `issuer: true`. Only the public ingress's table has them.
	Access string `json:"-"`
	Issuer bool   `json:"-"`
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

// HandedPath is one path that a running public ingress serves.
type HandedPath struct {
	Environment, Project, Application, Path string
	Cookies                                 []string
}

// List is every declared endpoint, every refused file, every port that docker reports as published and
// every path that the running public ingress still serves, whatever is declared.
func (s *Service) List(ctx context.Context) (List, error) {
	out, err := s.declared(ctx)
	if err != nil {
		return List{}, err
	}
	addNotes(out.Endpoints)
	if err := s.addOpenPorts(ctx, &out); err != nil {
		return List{}, err
	}
	s.addHanded(ctx, &out)
	return out, nil
}

func (s *Service) addOpenPorts(ctx context.Context, out *List) error {
	if s.Published == nil {
		return nil
	}
	published, ok := s.Published(ctx)
	if !ok {
		s.log().Warn("docker did not say which ports are published, so the endpoints are listed without it")
		return nil
	}
	environments, err := store.New(s.Pool).ListEnvironments(ctx)
	if err != nil {
		return err
	}
	out.OpenPortsKnown = true
	open := make([]bool, len(out.Endpoints))
	for i := range out.Endpoints {
		if out.Endpoints[i].Kind == apigen.DeclaredEndpointKindPort.String() {
			out.Endpoints[i].Open = &open[i]
		}
	}
	for _, p := range published {
		environment := ""
		if i := slices.IndexFunc(environments, func(e store.PdEnvironment) bool { return e.ID == p.EnvironmentID }); i >= 0 {
			environment = environments[i].Name
		}
		if i := slices.IndexFunc(out.Endpoints, func(e Shown) bool {
			return e.Kind == apigen.DeclaredEndpointKindPort.String() && e.DeclaredAt != nil && e.EnvironmentName == environment && e.ApplicationName == p.Application && e.Target == p.Port
		}); i >= 0 {
			open[i] = true
			continue
		}
		yes, why := true, fmt.Sprintf("%s is open on the service %s, but no deployed release publishes it: deploying or retiring the application closes it", p.Port, p.Service)
		out.Endpoints = append(out.Endpoints, Shown{
			ID: undeclaredID + p.Service + ":" + p.Port, EnvironmentName: environment, ApplicationName: cmp.Or(p.Application, p.Service),
			Kind: apigen.DeclaredEndpointKindPort.String(), Target: p.Port, Cookies: []string{}, Open: &yes, State: apigen.DeclaredEndpointStateUndeclared, Refused: &why,
		})
	}
	return nil
}

func (s *Service) addHanded(ctx context.Context, out *List) {
	if s.Handed == nil {
		return
	}
	handed, ok := s.Handed(ctx)
	if !ok {
		s.log().Warn("docker did not say what the public ingress serves, so the endpoints are listed without it")
		return
	}
	still := make([]bool, len(out.Endpoints))
	for i := range out.Endpoints {
		if out.Endpoints[i].Kind == apigen.DeclaredEndpointKindHttps.String() {
			out.Endpoints[i].StillServed = &still[i]
		}
	}
	for _, h := range handed {
		if i := slices.IndexFunc(out.Endpoints[:len(still)], func(e Shown) bool {
			return e.Kind == apigen.DeclaredEndpointKindHttps.String() && e.EnvironmentName == h.Environment && e.ProjectSlug == h.Project && e.ApplicationName == h.Application &&
				e.Target == h.Path && slices.Equal(e.Cookies, h.Cookies)
		}); i >= 0 {
			still[i] = !out.Endpoints[i].IsServed()
			continue
		}
		yes, why := true, h.Path+" is no longer declared like this, and still served until the public ingress has its new table"
		out.Endpoints = append(out.Endpoints, Shown{
			ID: "served:" + h.Project + ":" + h.Path, EnvironmentName: h.Environment, ProjectSlug: h.Project, ApplicationName: h.Application,
			Kind: apigen.DeclaredEndpointKindHttps.String(), Target: h.Path, Cookies: append([]string{}, h.Cookies...), State: apigen.DeclaredEndpointStateUndeclared, StillServed: &yes, Refused: &why,
		})
	}
}

// addNotes says where a refusal is not the whole truth: a path serves everything below it, whatever
// is refused of a longer path of the same service.
func addNotes(list []Shown) {
	for i := range list {
		for j := range list {
			parent, child := &list[i], &list[j]
			if !parent.IsServed() || child.Kind != apigen.DeclaredEndpointKindHttps.String() || child.Refused == nil || !strings.HasPrefix(child.Target, strings.TrimSuffix(parent.Target, "/")+"/") || child.Target == parent.Target ||
				child.EnvironmentName != parent.EnvironmentName || child.ProjectSlug != parent.ProjectSlug || child.ApplicationName != parent.ApplicationName {
				continue
			}
			child.note(fmt.Sprintf("%s is public and serves %s too: refuse %s to close it", parent.Target, child.Target, parent.Target))
			parent.note(fmt.Sprintf("it serves %s too, which is refused", child.Target))
		}
	}
}

func (e *Shown) note(s string) {
	if e.Note != nil {
		s = *e.Note + "; " + s
	}
	e.Note = &s
}

// declared is List as the tables have it.
func (s *Service) declared(ctx context.Context) (List, error) {
	out := List{Endpoints: []Shown{}, Refused: []RefusedFile{}}
	q := store.New(s.Pool)
	rows, err := q.ListEndpoints(ctx)
	if err != nil {
		return List{}, err
	}
	for _, r := range rows {
		out.Endpoints = append(out.Endpoints, shownOf(r))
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

func shownOf(r store.ListEndpointsRow) Shown {
	declaredAt := r.DeclaredAt.UTC()
	e := Shown{
		ID: r.ID, EnvironmentName: r.EnvironmentName, ProjectSlug: r.ProjectSlug, ApplicationName: r.ApplicationName,
		Kind: r.Kind, Target: r.Target, Cookies: r.Cookies, Deployed: r.Deployed,
		State: stateOf(r), DecidedBy: r.DecidedBy, Refused: r.Refused, DeclaredAt: &declaredAt,
		Issuer: r.Issuer,
	}
	if r.Kind == apigen.DeclaredEndpointKindHttps.String() {
		e.Access = publicclaims.NarrowerAccess(r.Access, publicclaims.AccessOpen)
	}
	if r.DecidedAt != nil {
		utc := r.DecidedAt.UTC()
		e.DecidedAt = &utc
	}
	if r.ContainerPort != nil {
		port := int(*r.ContainerPort)
		e.ContainerPort = &port
	}
	return e
}
