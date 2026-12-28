// Package topology implements environments, service catalog, and service-environment links
// matching qits-deployments-service's EnvironmentService, ServiceCatalog, and EnvironmentOperations.
package topology

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// NetworkInfo describes an existing Docker network belonging to an environment.
type NetworkInfo struct {
	Name          string
	EnvironmentID string
	Kind          string // "bundle" or "application"
	AppName       *string
}

// Driver abstracts the Docker operations EnvironmentOperations performs on create/delete.
type Driver interface {
	EnsureNetwork(ctx context.Context, net NetworkInfo) error
	Networks(ctx context.Context) ([]NetworkInfo, error)
	// OwnServiceIn names the deployer's own service when it belongs to the environment, else "".
	// An error means that it cannot be told.
	OwnServiceIn(ctx context.Context, environmentID string) (string, error)
	// LabelledServices are the services that exist. False when docker did not answer.
	LabelledServices(ctx context.Context) ([]domain.LabelledService, bool)
	// RemoveEnvironmentContainers removes the services of the environment. An error means that one of
	// them may still run.
	RemoveEnvironmentContainers(ctx context.Context, environmentID string) error
	DetachPlatformPlane(ctx context.Context, networks []string) error
	RemoveNetwork(ctx context.Context, name string) error
}

// Announcer publishes EnvironmentCreated / EnvironmentChanged / EnvironmentDeleted events.
type Announcer interface {
	EnvironmentCreated(ctx context.Context, ev domain.EnvironmentCreatedEvent) error
	EnvironmentChanged(ctx context.Context, ev domain.EnvironmentChangedEvent) error
	EnvironmentDeleted(ctx context.Context, ev domain.EnvironmentDeletedEvent) error
}

// Service manages pd_environment, pd_service, and pd_service_link rows.
type Service struct {
	Pool          *db.Pool
	Driver        Driver
	Announcer     Announcer
	LegacyNetwork string
	Log           *slog.Logger

	catalogMu sync.Mutex
}

// The shapes of the API, as docs/openapi.yml has them.
type (
	ApplicationDTO           = apigen.PdApplicationDto
	LinkedServiceDTO         = apigen.PdLinkedServiceDto
	ServiceDTO               = apigen.PdServiceDto
	CreateEnvironmentRequest = apigen.CreateEnvironmentRequest
	UpdateEnvironmentRequest = apigen.UpdateEnvironmentRequest
	UpsertServiceRequest     = apigen.UpsertServiceRequest
)

// EnvironmentDTO is an environment as the API answers it, with the id that it is stored under. No
// answer has the id.
type EnvironmentDTO struct {
	ID string
	apigen.PdEnvironmentDto
}

func (s *Service) log() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.Default()
}

func causationFrom(ctx context.Context) *string {
	c := strings.TrimSpace(httpx.From(ctx).CausationID)
	if c == "" {
		return nil
	}
	return &c
}

func envToDTO(row store.PdEnvironment, apps []ApplicationDTO) EnvironmentDTO {
	return EnvironmentDTO{ID: row.ID, PdEnvironmentDto: apigen.PdEnvironmentDto{
		Name:         row.Name,
		Network:      row.Network,
		Designated:   row.Designated,
		Platform:     row.Designated,
		CreatedAt:    row.CreatedAt.UTC(),
		Applications: apps,
	}}
}

// ListEnvironments implements GET /deployments/api/environments (applications is explicitly null).
func (s *Service) ListEnvironments(ctx context.Context) ([]apigen.PdEnvironmentDto, error) {
	rows, err := store.New(s.Pool).ListEnvironments(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]apigen.PdEnvironmentDto, 0, len(rows))
	for _, r := range rows {
		out = append(out, envToDTO(r, nil).PdEnvironmentDto)
	}
	return out, nil
}

// GetEnvironment implements GET /deployments/api/environments/{environmentId}.
func (s *Service) GetEnvironment(ctx context.Context, envID string) (EnvironmentDTO, error) {
	q := store.New(s.Pool)
	row, err := q.GetEnvironmentByID(ctx, envID)
	if errors.Is(err, pgx.ErrNoRows) {
		return EnvironmentDTO{}, domain.NotFound("No such environment: " + envID)
	}
	if err != nil {
		return EnvironmentDTO{}, err
	}
	apps, err := s.environmentApplications(ctx, q, row)
	if err == nil {
		envIDs := inEnvironment(row.ID, apps)
		err = nameRepositories(ctx, q, apps, envIDs)
		if err == nil {
			err = nameRollbackFloors(ctx, q, apps, envIDs)
		}
	}
	if err != nil {
		return EnvironmentDTO{}, err
	}
	return envToDTO(row, apps), nil
}

// nameRepositories adds the repository, and its project, that each application was last deployed from.
// environmentIDs has the environment of each application, nil for one on none.
func nameRepositories(ctx context.Context, q *store.Queries, apps []ApplicationDTO, environmentIDs []*string) error {
	if len(apps) == 0 {
		return nil
	}
	var places store.ListApplicationRepositoriesParams
	for i, app := range apps {
		environment := ""
		if environmentIDs[i] != nil {
			environment = *environmentIDs[i]
		}
		places.ApplicationNames = append(places.ApplicationNames, app.Name)
		places.EnvironmentIds = append(places.EnvironmentIds, environment)
	}
	deployed, err := q.ListApplicationRepositories(ctx, places)
	if err != nil || len(deployed) == 0 {
		return err
	}
	repositoryIDs := make([]*string, len(deployed))
	for i, r := range deployed {
		repositoryIDs[i] = r.RepoID
	}
	repositories, err := q.Repositories(ctx, repositoryIDs...)
	if err != nil {
		return err
	}
	projects, err := q.ProjectSlugs(ctx)
	if err != nil {
		return err
	}
	from := make(map[string]store.ListApplicationRepositoriesRow, len(deployed))
	for _, r := range deployed {
		from[r.EnvironmentID+":"+r.ApplicationName] = r // as ApplicationKeyOf, of no environment too
	}
	for i := range apps {
		r, ok := from[domain.ApplicationKeyOf(environmentIDs[i], apps[i].Name)]
		if !ok {
			continue
		}
		apps[i].RepositoryName = repositories.NameOf(r.RepoID, r.RepoName)
		if slug := projects[repositories.ProjectOf(r.RepoID, r.ProjectID)]; slug != "" {
			apps[i].ProjectSlug = &slug
		}
	}
	return nil
}

// inEnvironment is the environment id for each of these applications, which are all in it.
func inEnvironment(id string, apps []ApplicationDTO) []*string {
	return slices.Repeat([]*string{&id}, len(apps))
}

// nameRollbackFloors adds each application's effective rollback floor and reason from the highest
// version that has served in its environment since its latest decommission.
func nameRollbackFloors(ctx context.Context, q *store.Queries, apps []ApplicationDTO, environmentIDs []*string) error {
	if len(apps) == 0 {
		return nil
	}
	var places store.ListApplicationRollbackFloorsParams
	for i, app := range apps {
		environment := ""
		if environmentIDs[i] != nil {
			environment = *environmentIDs[i]
		}
		places.ApplicationNames = append(places.ApplicationNames, app.Name)
		places.EnvironmentIds = append(places.EnvironmentIds, environment)
	}
	rows, err := q.ListApplicationRollbackFloors(ctx, places)
	if err != nil || len(rows) == 0 {
		return err
	}
	byPlace := make(map[string][]domain.ServedFloorRow)
	for _, r := range rows {
		var seq int64
		if r.Seq != nil {
			seq = *r.Seq
		}
		var ver, floor, reason string
		if r.Version != nil {
			ver = *r.Version
		}
		if r.RollbackFloor != nil {
			floor = *r.RollbackFloor
		}
		if r.RollbackFloorReason != nil {
			reason = *r.RollbackFloorReason
		}
		key := r.EnvironmentID + ":" + r.ApplicationName
		byPlace[key] = append(byPlace[key], domain.ServedFloorRow{
			Version:             ver,
			Seq:                 seq,
			RollbackFloor:       floor,
			RollbackFloorReason: reason,
		})
	}
	for i := range apps {
		floor, reason := domain.EffectiveRollbackFloor(byPlace[domain.ApplicationKeyOf(environmentIDs[i], apps[i].Name)])
		if floor != "" {
			f := floor
			apps[i].RollbackFloor = &f
		}
		if reason != "" {
			r := reason
			apps[i].RollbackFloorReason = &r
		}
	}
	return nil
}

func (s *Service) environmentApplications(ctx context.Context, q *store.Queries, env store.PdEnvironment) ([]ApplicationDTO, error) {
	links, err := q.ListServiceLinksByEnvironment(ctx, env.ID)
	if err != nil {
		return nil, err
	}
	apps := make([]ApplicationDTO, 0, len(links))
	envName := env.Name
	for _, l := range links {
		apps = append(apps, ApplicationDTO{
			RepositoryName:      nil,
			ProjectSlug:         nil, // nameRepositories fills both
			Name:                l.ServiceName,
			EnvironmentName:     &envName,
			AvailableOnEnv:      l.ServiceAvailableOnEnv,
			Branch:              l.ServiceBranch,
			HealthPath:          l.ServiceHealthPath,
			RollbackFloor:       nil,
			RollbackFloorReason: nil, // nameRollbackFloors fills both
			CreatedAt:           l.ServiceCreatedAt.UTC(),
		})
	}
	return apps, nil
}

// CreateEnvironment implements POST /deployments/api/environments.
func (s *Service) CreateEnvironment(ctx context.Context, req CreateEnvironmentRequest) (EnvironmentDTO, error) {
	name, err := domain.RequireName(req.Name, "environment name")
	if err != nil {
		return EnvironmentDTO{}, err
	}
	var network string
	if req.Network == nil || strings.TrimSpace(*req.Network) == "" {
		network = domain.BundleNetwork(name)
	} else {
		network, err = domain.RequireName(*req.Network, "network name")
		if err != nil {
			return EnvironmentDTO{}, err
		}
	}
	if len(req.Applications) > 0 {
		s.log().Warn("POST /environments received deprecated applications field; ignored", "environment", name)
	}
	effectiveDesignation := false
	if req.Designated != nil {
		effectiveDesignation = *req.Designated
	} else if req.Platform != nil {
		effectiveDesignation = *req.Platform
	}

	var created store.PdEnvironment
	err = domain.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		if _, err := q.GetEnvironmentByName(ctx, name); err == nil {
			return domain.Conflict("Environment already exists: " + name)
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		id := ids.New().String()
		now := time.Now().UTC()
		row, err := q.InsertEnvironment(ctx, store.InsertEnvironmentParams{
			ID:          id,
			Name:        name,
			Network:     network,
			Designated:  effectiveDesignation,
			CreatedAt:   now,
			CausationID: causationFrom(ctx),
		})
		if err != nil {
			return err
		}
		if effectiveDesignation {
			if err := q.ClearDesignatedEnvironments(ctx, row.ID); err != nil {
				return err
			}
		}
		created = row
		return nil
	})
	if err != nil {
		return EnvironmentDTO{}, err
	}

	if s.Announcer != nil {
		if err := s.Announcer.EnvironmentCreated(ctx, domain.EnvironmentCreatedEvent{
			CreatedAt:       created.CreatedAt.UTC(),
			Designated:      created.Designated,
			EnvironmentID:   created.ID,
			EnvironmentName: created.Name,
		}); err != nil {
			s.log().Warn("failed to publish EnvironmentCreated", "environmentId", created.ID, "error", err)
		}
	}

	if s.Driver != nil {
		if err := s.Driver.EnsureNetwork(ctx, NetworkInfo{
			Name:          created.Network,
			EnvironmentID: created.ID,
			Kind:          "bundle",
		}); err != nil {
			s.log().Warn("failed to ensure bundle network for new environment", "network", created.Network, "error", err)
		}
	}

	return envToDTO(created, []ApplicationDTO{}), nil
}

// UpdateEnvironment implements PATCH /deployments/api/environments/{environmentId}.
func (s *Service) UpdateEnvironment(ctx context.Context, envID string, req UpdateEnvironmentRequest) (EnvironmentDTO, error) {
	var newName string
	if req.Name != nil && strings.TrimSpace(*req.Name) != "" {
		validated, err := domain.RequireName(*req.Name, "environment name")
		if err != nil {
			return EnvironmentDTO{}, err
		}
		newName = validated
	}
	effectiveDesignation := req.Designated
	if effectiveDesignation == nil {
		effectiveDesignation = req.Platform
	}

	var updated store.PdEnvironment
	var apps []ApplicationDTO
	err := domain.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		env, err := q.GetEnvironmentByID(ctx, envID)
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.NotFound("No such environment: " + envID)
		}
		if err != nil {
			return err
		}
		targetName := env.Name
		if newName != "" && newName != env.Name {
			if _, err := q.GetEnvironmentByName(ctx, newName); err == nil {
				return domain.Conflict("Environment already exists: " + newName)
			} else if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			if err := s.refuseRenameInUse(ctx, q, env); err != nil {
				return err
			}
			targetName = newName
		}
		targetDesignated := env.Designated
		if effectiveDesignation != nil {
			if *effectiveDesignation {
				targetDesignated = true
				if err := q.ClearDesignatedEnvironments(ctx, env.ID); err != nil {
					return err
				}
			} else if env.Designated {
				return domain.Conflict("The platform environment cannot be cleared, only moved: designate another environment instead of undesignating " + env.Name)
			}
		}
		row, err := q.UpdateEnvironment(ctx, store.UpdateEnvironmentParams{
			ID:         env.ID,
			Name:       targetName,
			Designated: targetDesignated,
		})
		if err != nil {
			return err
		}
		updated = row
		apps, err = s.environmentApplications(ctx, q, row)
		return err
	})
	if err != nil {
		return EnvironmentDTO{}, err
	}

	// The environment is changed; without the repositories or floors the answer is right too.
	envIDs := inEnvironment(updated.ID, apps)
	if err := nameRepositories(ctx, store.New(s.Pool), apps, envIDs); err != nil {
		s.log().Warn("could not read the repositories of an environment's applications", "environmentId", updated.ID, "error", err)
	}
	if err := nameRollbackFloors(ctx, store.New(s.Pool), apps, envIDs); err != nil {
		s.log().Warn("could not read the rollback floors of an environment's applications", "environmentId", updated.ID, "error", err)
	}

	if s.Announcer != nil {
		if err := s.Announcer.EnvironmentChanged(ctx, domain.EnvironmentChangedEvent{
			ChangedAt:       time.Now().UTC(),
			Designated:      updated.Designated,
			EnvironmentID:   updated.ID,
			EnvironmentName: updated.Name,
		}); err != nil {
			s.log().Warn("failed to publish EnvironmentChanged", "environmentId", updated.ID, "error", err)
		}
	}

	return envToDTO(updated, apps), nil
}

// refuseRenameInUse refuses to rename an environment that something runs in or is being deployed to
// (qits-4782). Its services, their addresses, their idp clients, their settings and their databases'
// records are all named after it, so the next deployment of each application would start a second
// service beside the first, without its settings and with a database host that does not exist.
func (s *Service) refuseRenameInUse(ctx context.Context, q *store.Queries, env store.PdEnvironment) error {
	refuse := func(why string) error {
		return domain.Conflict("Environment " + env.Name + " is in use (" + why + "): its services, their addresses, clients, settings and databases are named after it, and a rename would cut them off. Only an environment that nothing runs in can be renamed.")
	}
	rows, err := q.ListActiveAndDeployingDeployments(ctx)
	if err != nil {
		return err
	}
	for _, r := range rows {
		if r.EnvironmentID != nil && *r.EnvironmentID == env.ID {
			return refuse("a deployment of " + r.ApplicationName + " is " + r.Status)
		}
	}
	if s.Driver == nil {
		return nil
	}
	// A stopped service, or one whose deployment failed, has no such row and exists all the same.
	services, ok := s.Driver.LabelledServices(ctx)
	if !ok {
		return domain.BadGateway("docker did not say what runs in environment " + env.Name + ", so it was not renamed: try again")
	}
	for _, svc := range services {
		if svc.Label(domain.LabelEnvironment) == env.ID {
			return refuse("the service " + svc.Service + " exists")
		}
	}
	return nil
}

// DeleteEnvironment implements DELETE /deployments/api/environments/{environmentId}.
func (s *Service) DeleteEnvironment(ctx context.Context, envID string) error {
	env, err := store.New(s.Pool).GetEnvironmentByID(ctx, envID)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.NotFound("No such environment: " + envID)
	}
	if err != nil {
		return err
	}
	if env.Designated {
		return domain.Conflict(
			"Environment " + env.Name + " is the platform environment: a release would enter nowhere and the platform plane would have no tier to deploy into. Designate another environment first.",
		)
	}

	// Asked before anything is deleted: the teardown removes every service of the environment.
	if s.Driver != nil {
		own, err := s.Driver.OwnServiceIn(ctx, envID)
		if err != nil {
			return domain.BadGateway("Environment " + env.Name + " may hold this deployer's own service, so nothing was deleted: " + err.Error() + "; try again")
		}
		if own != "" {
			return domain.Conflict("Environment " + env.Name + " holds this deployer's own service (" + own + "): deleting it would remove the service this door answers on.")
		}
	}

	// 1. Remove the services. While one runs, or docker does not say, everything else stays, so that
	// the platform still knows it and the deletion can be asked for again (qits-4799).
	if s.Driver != nil {
		if err := s.Driver.RemoveEnvironmentContainers(ctx, envID); err != nil {
			return domain.BadGateway("Not every service of environment " + env.Name + " could be removed, so nothing else of it was deleted: " + err.Error() + "; try again")
		}
	}

	// 2. Collect networks (excluding configured legacy network).
	netSet := map[string]struct{}{env.Network: {}}
	if s.Driver != nil {
		nets, err := s.Driver.Networks(ctx)
		if err != nil {
			s.log().Warn("failed listing networks, so only the bundle network is removed", "environmentId", envID, "error", err)
		}
		for _, n := range nets {
			if n.EnvironmentID == envID {
				netSet[n.Name] = struct{}{}
			}
		}
	}
	if legacy := strings.TrimSpace(s.LegacyNetwork); legacy != "" {
		delete(netSet, legacy)
	}
	networks := make([]string, 0, len(netSet))
	for n := range netSet {
		networks = append(networks, n)
	}

	// 3-4. Remove the networks. One that is left over runs nothing, so it does not stop the deletion.
	if s.Driver != nil {
		if err := s.Driver.DetachPlatformPlane(ctx, networks); err != nil {
			s.log().Warn("failed detaching platform plane from networks", "environmentId", envID, "error", err)
		}
		for _, n := range networks {
			if err := s.Driver.RemoveNetwork(ctx, n); err != nil {
				s.log().Warn("failed removing network", "network", n, "error", err)
			}
		}
	}

	// 5. Delete the deployment rows, the links and the environment row, all or none.
	err = domain.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		if _, err := q.GetEnvironmentByID(ctx, envID); errors.Is(err, pgx.ErrNoRows) {
			return domain.NotFound("No such environment: " + envID)
		} else if err != nil {
			return err
		}
		if err := q.DeleteDeploymentsByEnvironment(ctx, &envID); err != nil {
			return err
		}
		if err := q.DeleteServiceLinksByEnvironment(ctx, envID); err != nil {
			return err
		}
		return q.DeleteEnvironment(ctx, envID)
	})
	if err != nil {
		return err
	}

	// 6. Publish EnvironmentDeleted.
	if s.Announcer != nil {
		if err := s.Announcer.EnvironmentDeleted(ctx, domain.EnvironmentDeletedEvent{
			DeletedAt:       time.Now().UTC(),
			EnvironmentID:   env.ID,
			EnvironmentName: env.Name,
		}); err != nil {
			s.log().Warn("failed to publish EnvironmentDeleted", "environmentId", env.ID, "error", err)
		}
	}
	return nil
}

// ListEnvironmentLinks implements GET /deployments/api/environments/{environmentId}/links.
func (s *Service) ListEnvironmentLinks(ctx context.Context, envID string) ([]LinkedServiceDTO, error) {
	q := store.New(s.Pool)
	if _, err := q.GetEnvironmentByID(ctx, envID); errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.NotFound("No such environment: " + envID)
	} else if err != nil {
		return nil, err
	}
	links, err := q.ListServiceLinksByEnvironment(ctx, envID)
	if err != nil {
		return nil, err
	}
	out := make([]LinkedServiceDTO, 0, len(links))
	for _, l := range links {
		out = append(out, LinkedServiceDTO{
			Name:           l.ServiceName,
			AvailableOnEnv: l.ServiceAvailableOnEnv,
			HealthPath:     l.ServiceHealthPath,
		})
	}
	return out, nil
}

// ListServices implements GET /deployments/api/services.
func (s *Service) ListServices(ctx context.Context) ([]ServiceDTO, error) {
	q := store.New(s.Pool)
	svcs, err := q.ListServices(ctx)
	if err != nil {
		return nil, err
	}
	names, err := q.EnvironmentNames(ctx)
	if err != nil {
		return nil, err
	}
	links, err := q.ListAllServiceLinks(ctx)
	if err != nil {
		return nil, err
	}
	bySvc := make(map[string][]string, len(svcs))
	for _, l := range links {
		bySvc[l.ServiceID] = append(bySvc[l.ServiceID], l.EnvironmentID)
	}
	out := make([]ServiceDTO, 0, len(svcs))
	for _, svc := range svcs {
		out = append(out, ServiceDTO{
			Name:             svc.Name,
			Branch:           svc.Branch,
			AvailableOnEnv:   svc.AvailableOnEnv,
			HealthPath:       svc.HealthPath,
			CreatedAt:        svc.CreatedAt.UTC(),
			EnvironmentNames: namesOf(names, bySvc[svc.ID]),
		})
	}
	return out, nil
}

func namesOf(names map[string]string, envIDs []string) []string {
	out := make([]string, 0, len(envIDs))
	for _, id := range envIDs {
		out = append(out, names[id])
	}
	return out
}

// UpsertService implements PUT /deployments/api/services/{name}. Returns (dto, created, err).
func (s *Service) UpsertService(ctx context.Context, name string, req UpsertServiceRequest) (ServiceDTO, bool, error) {
	available := req.AvailableOnEnv != nil && *req.AvailableOnEnv
	validName, err := domain.RequireName(name, "service name")
	if err != nil {
		return ServiceDTO{}, false, err
	}
	var healthPath *string
	if req.HealthPath != nil && strings.TrimSpace(*req.HealthPath) != "" {
		hp, err := domain.RequireHealthPath(*req.HealthPath)
		if err != nil {
			return ServiceDTO{}, false, err
		}
		healthPath = &hp
	}
	var branch *string
	if req.Branch != nil && strings.TrimSpace(*req.Branch) != "" {
		b, err := domain.RequireBranch(*req.Branch)
		if err != nil {
			return ServiceDTO{}, false, err
		}
		branch = &b
	}
	dedup := make([]string, 0, len(req.EnvironmentIds))
	seen := make(map[string]struct{}, len(req.EnvironmentIds))
	for _, eid := range req.EnvironmentIds {
		if _, ok := seen[eid]; !ok {
			seen[eid] = struct{}{}
			dedup = append(dedup, eid)
		}
	}

	s.catalogMu.Lock()
	defer s.catalogMu.Unlock()

	var row store.PdService
	var created bool
	err = domain.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		existing, err := q.GetServiceByName(ctx, validName)
		if errors.Is(err, pgx.ErrNoRows) {
			created = true
			row, err = q.InsertService(ctx, store.InsertServiceParams{
				ID:             ids.New().String(),
				Name:           validName,
				Branch:         branch,
				AvailableOnEnv: available,
				HealthPath:     healthPath,
				CreatedAt:      time.Now().UTC(),
				CausationID:    causationFrom(ctx),
			})
			if err != nil {
				return err
			}
		} else if err != nil {
			return err
		} else {
			created = false
			row, err = q.UpdateService(ctx, store.UpdateServiceParams{
				ID:             existing.ID,
				Branch:         branch,
				AvailableOnEnv: available,
				HealthPath:     healthPath,
			})
			if err != nil {
				return err
			}
		}

		if err := q.DeleteServiceLinksByService(ctx, row.ID); err != nil {
			return err
		}
		now := time.Now().UTC()
		for _, eid := range dedup {
			if _, err := q.GetEnvironmentByID(ctx, eid); errors.Is(err, pgx.ErrNoRows) {
				return domain.NotFound("No such environment: " + eid)
			} else if err != nil {
				return err
			}
			if err := q.InsertServiceLink(ctx, store.InsertServiceLinkParams{
				ID:            ids.New().String(),
				ServiceID:     row.ID,
				EnvironmentID: eid,
				CreatedAt:     now,
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return ServiceDTO{}, false, err
	}

	// The service is stored; without the names the answer is right too.
	names, _ := store.New(s.Pool).EnvironmentNames(ctx)
	return ServiceDTO{
		Name:             row.Name,
		Branch:           row.Branch,
		AvailableOnEnv:   row.AvailableOnEnv,
		HealthPath:       row.HealthPath,
		CreatedAt:        row.CreatedAt.UTC(),
		EnvironmentNames: namesOf(names, dedup),
	}, created, nil
}

// DeleteService implements DELETE /deployments/api/services/{name}.
func (s *Service) DeleteService(ctx context.Context, name string) error {
	return domain.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		svc, err := q.GetServiceByName(ctx, name)
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.NotFound("No such service: " + name)
		}
		if err != nil {
			return err
		}
		if err := q.DeleteServiceLinksByService(ctx, svc.ID); err != nil {
			return err
		}
		return q.DeleteServiceByID(ctx, svc.ID)
	})
}

// AllApplications implements GET /deployments/api/applications.
func (s *Service) AllApplications(ctx context.Context) ([]ApplicationDTO, error) {
	q := store.New(s.Pool)
	envs, err := q.ListEnvironments(ctx)
	if err != nil {
		return nil, err
	}
	envNames := make(map[string]string, len(envs))
	for _, e := range envs {
		envNames[e.ID] = e.Name
	}
	svcs, err := q.ListServices(ctx)
	if err != nil {
		return nil, err
	}
	links, err := q.ListAllServiceLinks(ctx)
	if err != nil {
		return nil, err
	}
	bySvc := make(map[string][]string, len(svcs))
	for _, l := range links {
		bySvc[l.ServiceID] = append(bySvc[l.ServiceID], l.EnvironmentID)
	}
	out := make([]ApplicationDTO, 0, len(svcs))
	environmentIDs := make([]*string, 0, len(svcs)) // of the applications in out
	for _, svc := range svcs {
		eids := bySvc[svc.ID]
		if len(eids) == 0 {
			environmentIDs = append(environmentIDs, nil)
			out = append(out, ApplicationDTO{
				RepositoryName:      nil,
				ProjectSlug:         nil, // nameRepositories fills both
				Name:                svc.Name,
				EnvironmentName:     nil,
				AvailableOnEnv:      svc.AvailableOnEnv,
				Branch:              svc.Branch,
				HealthPath:          svc.HealthPath,
				RollbackFloor:       nil,
				RollbackFloorReason: nil, // nameRollbackFloors fills both
				CreatedAt:           svc.CreatedAt.UTC(),
			})
			continue
		}
		for _, eid := range eids {
			var enPtr *string
			if en, ok := envNames[eid]; ok {
				enCopy := en
				enPtr = &enCopy
			}
			environmentIDs = append(environmentIDs, &eid)
			out = append(out, ApplicationDTO{
				RepositoryName:      nil,
				ProjectSlug:         nil, // nameRepositories fills both
				Name:                svc.Name,
				EnvironmentName:     enPtr,
				AvailableOnEnv:      svc.AvailableOnEnv,
				Branch:              svc.Branch,
				HealthPath:          svc.HealthPath,
				RollbackFloor:       nil,
				RollbackFloorReason: nil, // nameRollbackFloors fills both
				CreatedAt:           svc.CreatedAt.UTC(),
			})
		}
	}
	if err := nameRepositories(ctx, q, out, environmentIDs); err != nil {
		return nil, err
	}
	if err := nameRollbackFloors(ctx, q, out, environmentIDs); err != nil {
		return nil, err
	}
	return out, nil
}
