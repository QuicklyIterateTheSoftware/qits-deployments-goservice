package endpoints

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// List is what GET /deployments/api/endpoints answers.
type List struct {
	Endpoints []Shown       `json:"endpoints"`
	Refused   []RefusedFile `json:"refusedFiles"`
	// OpenPortsKnown: nodes-control said which ports are published. Without it a port that no endpoint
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
	// Open: the swarm reports the port as published by the application's service. Null for a path, and
	// when that is not known.
	Open *bool `json:"open"`
	// StillServed: the path is live at the public ingress, although the application does not have it. It
	// ends with the process that registered it. Null for a port, and while the ingress cannot be asked.
	StillServed *bool `json:"stillServed"`
	// State is undeclared when it is open or served although no deployed release declares it.
	State apigen.DeclaredEndpointState `json:"state"`
	// Refused is why the application does not have it, null when it does, once deployed.
	Refused *string `json:"refused"`
	// OnDemand: the application opens the path only while somebody needs it.
	OnDemand bool `json:"onDemand"`
	// Note is what else to know: that a parent path serves this one.
	Note *string `json:"note"`
	// DeclaredAt is null for what is open or still served and declared no more.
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

// LivePath is one path that is live at the public ingress, which knows neither its environment nor its
// cookies.
type LivePath struct{ Project, Application, Path string }

// List is every declared endpoint, every refused file, every port that the swarm reports as published and
// every path that is live at the public ingress, whatever is declared.
func (s *Service) List(ctx context.Context) (List, error) {
	out, err := s.declared(ctx)
	if err != nil {
		return List{}, err
	}
	addNotes(out.Endpoints)
	if err := s.addOpenPorts(ctx, &out); err != nil {
		return List{}, err
	}
	if err := s.addLive(ctx, &out); err != nil {
		return List{}, err
	}
	return out, nil
}

func (s *Service) addOpenPorts(ctx context.Context, out *List) error {
	if s.Published == nil {
		return nil
	}
	published, unknown, ok := s.Published(ctx)
	if !ok {
		s.log().Warn("nodes-control did not say which ports are published, so the endpoints are listed without it")
		return nil
	}
	environments, err := store.New(s.Pool).ListEnvironments(ctx)
	if err != nil {
		return err
	}
	if out.OpenPortsKnown = len(unknown) == 0; !out.OpenPortsKnown {
		s.log().Warn("nodes-control did not say which ports a service publishes, so the endpoints are listed without them", "service", domain.UnknownNames(unknown))
	}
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
	for i, e := range out.Endpoints {
		if e.Open == nil || *e.Open {
			continue
		}
		at := slices.IndexFunc(environments, func(v store.PdEnvironment) bool { return v.Name == e.EnvironmentName })
		if slices.ContainsFunc(unknown, func(u domain.UnknownService) bool {
			return at < 0 || u.MayBeOf(environments[at].ID, e.ApplicationName, domain.WireAlias(e.EnvironmentName, e.ApplicationName))
		}) {
			out.Endpoints[i].Open = nil
		}
	}
	return nil
}

// addLive says of each path whether it is live although the application does not have it. Only the
// platform's environment has public hosts, so what is live is in that one.
func (s *Service) addLive(ctx context.Context, out *List) error {
	if s.Live == nil {
		return nil
	}
	live, known := s.Live()
	if !known {
		return nil // internal/publicedge logs why
	}
	env, err := store.New(s.Pool).GetDesignatedEnvironment(ctx)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	still := make([]bool, len(out.Endpoints))
	for i := range out.Endpoints {
		if out.Endpoints[i].Kind == apigen.DeclaredEndpointKindHttps.String() {
			out.Endpoints[i].StillServed = &still[i]
		}
	}
	for _, l := range live {
		var same []int // one for each set of cookies
		served := false
		for i, e := range out.Endpoints[:len(still)] {
			if e.Kind == apigen.DeclaredEndpointKindHttps.String() && e.EnvironmentName == env.Name && e.ProjectSlug == l.Project && e.ApplicationName == l.Application && e.Target == l.Path {
				same, served = append(same, i), served || e.IsServed()
			}
		}
		if len(same) > 0 {
			for _, i := range same {
				still[i] = !served
			}
			continue
		}
		yes, why := true, l.Path+" is still live at the public ingress, although no deployed release declares it: it ends with the process that registered it"
		out.Endpoints = append(out.Endpoints, Shown{
			ID: "served:" + l.Project + ":" + l.Path, EnvironmentName: env.Name, ProjectSlug: l.Project, ApplicationName: l.Application,
			Kind: apigen.DeclaredEndpointKindHttps.String(), Target: l.Path, Cookies: []string{}, State: apigen.DeclaredEndpointStateUndeclared, StillServed: &yes, Refused: &why,
		})
	}
	return nil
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
			child.note(fmt.Sprintf("%s is public and serves %s too", parent.Target, child.Target))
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
		State: apigen.DeclaredEndpointStateAllowed, Refused: r.Refused, OnDemand: r.OnDemand, DeclaredAt: &declaredAt,
	}
	if r.ContainerPort != nil {
		port := int(*r.ContainerPort)
		e.ContainerPort = &port
	}
	return e
}
