// Package reads implements the Feature 3 read surfaces: deployments, decommissions, database and
// IDP client claims, rollback pins, and repository active deployments.
package reads

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// Service implements Feature 3 read endpoints over qits_deployments.
type Service struct {
	Pool *db.Pool
}

// DeploymentDTO matches Java's PdDeploymentDto byte-for-byte.
type DeploymentDTO struct {
	ID              string     `json:"id"`
	ApplicationID   string     `json:"applicationId"`
	ApplicationName string     `json:"applicationName"`
	EnvironmentName *string    `json:"environmentName"`
	Version         *string    `json:"version"`
	CommitSha       *string    `json:"commitSha"`
	RunID           *string    `json:"runId"`
	Status          string     `json:"status"`
	ContainerName   *string    `json:"containerName"`
	Detail          *string    `json:"detail"`
	CreatedAt       time.Time  `json:"createdAt"`
	FinishedAt      *time.Time `json:"finishedAt"`
	RetiredSettings []string   `json:"retiredSettings"`
}

// RemovedArtifactDTO matches PdDecommissionDto.RemovedArtifact.
type RemovedArtifactDTO struct {
	Type       string   `json:"type"`
	Repository string   `json:"repository"`
	Name       string   `json:"name"`
	Versions   []string `json:"versions"`
}

// DecommissionDTO matches Java's PdDecommissionDto byte-for-byte.
type DecommissionDTO struct {
	ID               string               `json:"id"`
	ApplicationName  string               `json:"applicationName"`
	EnvironmentID    *string              `json:"environmentId"`
	EnvironmentName  *string              `json:"environmentName"`
	Actor            *string              `json:"actor"`
	DecommissionedAt time.Time            `json:"decommissionedAt"`
	Repositories     []string             `json:"repositories"`
	PurgeOutcome     string               `json:"purgeOutcome"`
	Removed          []RemovedArtifactDTO `json:"removed"`
	FailureDetail    *string              `json:"failureDetail"`
}

// DatabaseClaimDTO matches Java's PdDatabaseClaimDto.
type DatabaseClaimDTO struct {
	Database        string  `json:"database"`
	ApplicationName string  `json:"applicationName"`
	EnvironmentName *string `json:"environmentName"`
	ResourceName    string  `json:"resourceName"`
	RoleName        *string `json:"roleName"`
	Server          string  `json:"server"`
}

// IdpClientClaimDTO matches Java's PdIdpClientClaimDto.
type IdpClientClaimDTO struct {
	ClientID        string    `json:"clientId"`
	ApplicationName string    `json:"applicationName"`
	EnvironmentName *string   `json:"environmentName"`
	CreatedAt       time.Time `json:"createdAt"`
}

// PinDTO matches Java's PdPinDto.
type PinDTO struct {
	ApplicationName string   `json:"applicationName"`
	Shas            []string `json:"shas"`
}

// ActiveApplicationDTO matches RepositoryActiveDeploymentsDto.ActiveApplication.
type ActiveApplicationDTO struct {
	ApplicationName string  `json:"applicationName"`
	EnvironmentName *string `json:"environmentName"`
	Status          string  `json:"status"`
}

// PendingRequestDTO matches RepositoryActiveDeploymentsDto.PendingRequest.
type PendingRequestDTO struct {
	ID              string  `json:"id"`
	ApplicationName string  `json:"applicationName"`
	EnvironmentName *string `json:"environmentName"`
	Status          string  `json:"status"`
}

// RepositoryActiveDTO matches Java's RepositoryActiveDeploymentsDto.
type RepositoryActiveDTO struct {
	Repository      string                 `json:"repository"`
	Active          bool                   `json:"active"`
	Applications    []ActiveApplicationDTO `json:"applications"`
	PendingRequests []PendingRequestDTO    `json:"pendingRequests"`
}

func deploymentToDTO(d store.PdDeployment) DeploymentDTO {
	var finished *time.Time
	if d.FinishedAt != nil {
		t := d.FinishedAt.UTC()
		finished = &t
	}
	var retired []string
	if d.RetiredSettings != nil && strings.TrimSpace(*d.RetiredSettings) != "" {
		retired = strings.Split(*d.RetiredSettings, ",")
	}
	return DeploymentDTO{
		ID:              d.ID,
		ApplicationID:   domain.ApplicationKeyOf(d.EnvironmentID, d.ApplicationName),
		ApplicationName: d.ApplicationName,
		Version:         d.Version,
		CommitSha:       d.CommitSha,
		RunID:           d.RunID,
		Status:          d.Status,
		ContainerName:   d.ContainerName,
		Detail:          d.Detail,
		CreatedAt:       d.CreatedAt.UTC(),
		FinishedAt:      finished,
		RetiredSettings: retired,
	}
}

// ListDeployments implements GET /deployments/api/deployments?environmentId=<id>.
func (s *Service) ListDeployments(ctx context.Context, environmentID string) ([]DeploymentDTO, error) {
	envID := strings.TrimSpace(environmentID)
	if envID == "" {
		return nil, domain.BadRequest("environmentId is required")
	}
	q := store.New(s.Pool)
	env, err := q.GetEnvironmentByID(ctx, envID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.NotFound("No such environment: " + envID)
	} else if err != nil {
		return nil, err
	}
	rows, err := q.ListDeploymentsByEnvironment(ctx, &envID)
	if err != nil {
		return nil, err
	}
	out := make([]DeploymentDTO, 0, len(rows))
	for _, r := range rows {
		dto := deploymentToDTO(r)
		dto.EnvironmentName = &env.Name
		out = append(out, dto)
	}
	return out, nil
}

// ListDecommissions implements GET /deployments/api/applications/{applicationId}/decommissions.
func (s *Service) ListDecommissions(ctx context.Context, applicationID string) ([]DecommissionDTO, error) {
	parsed, err := domain.ParseApplicationKey(applicationID)
	if err != nil {
		return nil, err
	}
	if _, err := domain.RequireName(parsed.ApplicationName, "application name"); err != nil {
		return nil, err
	}
	envID := parsed.EnvironmentID
	q := store.New(s.Pool)
	names, err := q.EnvironmentNames(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := q.ListDecommissionsByAppAndEnv(ctx, store.ListDecommissionsByAppAndEnvParams{
		ApplicationName: parsed.ApplicationName,
		EnvironmentID:   &envID,
	})
	if err != nil {
		return nil, err
	}
	out := make([]DecommissionDTO, 0, len(rows))
	for _, r := range rows {
		repos := []string{}
		if len(r.Repositories) > 0 {
			_ = json.Unmarshal(r.Repositories, &repos)
			if repos == nil {
				repos = []string{}
			}
		}
		var removed []RemovedArtifactDTO
		if len(r.Removed) > 0 && string(r.Removed) != "null" {
			removed = []RemovedArtifactDTO{}
			_ = json.Unmarshal(r.Removed, &removed)
		}
		out = append(out, DecommissionDTO{
			ID:               r.ID,
			ApplicationName:  r.ApplicationName,
			EnvironmentID:    r.EnvironmentID,
			EnvironmentName:  store.NameOf(names, r.EnvironmentID),
			Actor:            r.Actor,
			DecommissionedAt: r.DecommissionedAt.UTC(),
			Repositories:     repos,
			PurgeOutcome:     r.PurgeOutcome,
			Removed:          removed,
			FailureDetail:    r.FailureDetail,
		})
	}
	return out, nil
}

// ListDatabaseClaims implements GET /deployments/api/claims/databases.
func (s *Service) ListDatabaseClaims(ctx context.Context) ([]DatabaseClaimDTO, error) {
	rows, err := store.New(s.Pool).ListDatabaseClaims(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]DatabaseClaimDTO, 0, len(rows))
	for _, r := range rows {
		dbName := ""
		if r.DatabaseName != nil {
			dbName = *r.DatabaseName
		}
		out = append(out, DatabaseClaimDTO{
			Database:        dbName,
			ApplicationName: r.ApplicationName,
			EnvironmentName: r.EnvironmentName,
			ResourceName:    r.ResourceName,
			RoleName:        r.RoleName,
			Server:          r.Server,
		})
	}
	return out, nil
}

// ListIdpClientClaims implements GET /deployments/api/claims/idp-clients.
func (s *Service) ListIdpClientClaims(ctx context.Context) ([]IdpClientClaimDTO, error) {
	rows, err := store.New(s.Pool).ListIdpClientClaims(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]IdpClientClaimDTO, 0, len(rows))
	for _, r := range rows {
		cid := ""
		if r.ClientID != nil {
			cid = *r.ClientID
		}
		out = append(out, IdpClientClaimDTO{
			ClientID:        cid,
			ApplicationName: r.ApplicationName,
			EnvironmentName: r.EnvironmentName,
			CreatedAt:       r.CreatedAt.UTC(),
		})
	}
	return out, nil
}

// ListPins implements GET /deployments/api/pins matching RollbackPins byte-for-byte, with one
// addition: a retirement is a boundary. A deployment created at or before the newest decommission
// of the same application in the same environment had its image and pacts purged, so it is never
// a rollback target (it is skipped, and the scan goes on to newer rows). The serving pin is
// unaffected.
func (s *Service) ListPins(ctx context.Context) ([]PinDTO, error) {
	rows, err := store.New(s.Pool).ListAllDeploymentsDesc(ctx)
	if err != nil {
		return nil, err
	}
	decs, err := store.New(s.Pool).ListLatestDecommissions(ctx)
	if err != nil {
		return nil, err
	}
	retiredAt := make(map[string]time.Time, len(decs))
	for _, d := range decs {
		retiredAt[domain.ApplicationKeyOf(d.EnvironmentID, d.ApplicationName)] = d.DecommissionedAt
	}
	groups := map[string][]store.PdDeployment{}
	groupOrder := []string{}
	for _, r := range rows {
		key := domain.ApplicationKeyOf(r.EnvironmentID, r.ApplicationName)
		if _, ok := groups[key]; !ok {
			groupOrder = append(groupOrder, key)
		}
		groups[key] = append(groups[key], r)
	}

	serving := map[string]map[string]struct{}{}
	rollback := map[string]map[string]struct{}{}

	for _, key := range groupOrder {
		g := groups[key]
		activeIdx := -1
		for i, d := range g {
			if d.Status == "ACTIVE" {
				activeIdx = i
				break
			}
		}
		if activeIdx < 0 {
			continue
		}
		app := g[activeIdx].ApplicationName
		activeTag := domain.ImageTag(g[activeIdx].Version, g[activeIdx].CommitSha)
		if serving[app] == nil {
			serving[app] = map[string]struct{}{}
		}
		if activeTag != "" {
			serving[app][activeTag] = struct{}{}
		}
		boundary, retired := retiredAt[key]
		for i := activeIdx + 1; i < len(g); i++ {
			if retired && !g[i].CreatedAt.After(boundary) {
				continue
			}
			st := g[i].Status
			if st != "ACTIVE" && st != "DECOMMISSIONED" {
				continue
			}
			tag := domain.ImageTag(g[i].Version, g[i].CommitSha)
			if tag == "" || tag == activeTag {
				continue
			}
			if rollback[app] == nil {
				rollback[app] = map[string]struct{}{}
			}
			rollback[app][tag] = struct{}{}
			break
		}
	}

	apps := make([]string, 0, len(serving))
	for app := range serving {
		apps = append(apps, app)
	}
	sort.Strings(apps)

	out := make([]PinDTO, 0, len(apps))
	for _, app := range apps {
		srvTags := sortedKeys(serving[app])
		rbTags := sortedKeys(rollback[app])
		shas := make([]string, 0, len(srvTags)+len(rbTags))
		seen := make(map[string]struct{}, len(srvTags)+len(rbTags))
		for _, t := range srvTags {
			if _, ok := seen[t]; !ok {
				seen[t] = struct{}{}
				shas = append(shas, t)
			}
		}
		for _, t := range rbTags {
			if _, ok := seen[t]; !ok {
				seen[t] = struct{}{}
				shas = append(shas, t)
			}
		}
		out = append(out, PinDTO{ApplicationName: app, Shas: shas})
	}
	return out, nil
}

func sortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// GetRepositoryActiveDeployments implements GET /deployments/api/repositories/{repositoryName}/active.
func (s *Service) GetRepositoryActiveDeployments(ctx context.Context, repositoryName string) (RepositoryActiveDTO, error) {
	if strings.TrimSpace(repositoryName) == "" {
		return RepositoryActiveDTO{}, domain.BadRequest("repositoryName is required")
	}
	q := store.New(s.Pool)
	envs, err := q.ListEnvironments(ctx)
	if err != nil {
		return RepositoryActiveDTO{}, err
	}
	envNames := make(map[string]string, len(envs))
	for _, e := range envs {
		envNames[e.ID] = e.Name
	}

	repoIDSet := map[string]struct{}{}
	if ids1, err := q.ListRepoIDsByRepoNameFromOwed(ctx, &repositoryName); err != nil {
		return RepositoryActiveDTO{}, err
	} else {
		for _, id := range ids1 {
			if id != nil {
				repoIDSet[*id] = struct{}{}
			}
		}
	}
	if ids2, err := q.ListRepoIDsByRepoNameFromRequests(ctx, &repositoryName); err != nil {
		return RepositoryActiveDTO{}, err
	} else {
		for _, id := range ids2 {
			if id != nil {
				repoIDSet[*id] = struct{}{}
			}
		}
	}
	repoIDs := sortedKeys(repoIDSet)

	appNameSet := map[string]struct{}{repositoryName: {}}
	if apps1, err := q.ListAppNamesForRepoFromOwed(ctx, &repositoryName); err != nil {
		return RepositoryActiveDTO{}, err
	} else {
		for _, a := range apps1 {
			appNameSet[a] = struct{}{}
		}
	}
	if apps2, err := q.ListAppNamesForRepoFromRequests(ctx, store.ListAppNamesForRepoFromRequestsParams{
		RepoName: &repositoryName,
		Column2:  repoIDs,
	}); err != nil {
		return RepositoryActiveDTO{}, err
	} else {
		for _, a := range apps2 {
			appNameSet[a] = struct{}{}
		}
	}
	appNames := sortedKeys(appNameSet)

	deps, err := q.ListDeploymentsByApplicationNamesDesc(ctx, appNames)
	if err != nil {
		return RepositoryActiveDTO{}, err
	}
	groups := map[string][]store.PdDeployment{}
	for _, d := range deps {
		key := domain.ApplicationKeyOf(d.EnvironmentID, d.ApplicationName)
		groups[key] = append(groups[key], d)
	}

	isActiveStatus := func(st string) bool {
		switch st {
		case "ACTIVE", "SCALED_TO_ZERO", "QUEUED", "STARTING", "SPEC_UNREADABLE":
			return true
		}
		return false
	}
	resolveEnvName := func(envID *string) *string {
		if envID == nil {
			return nil
		}
		if name, ok := envNames[*envID]; ok {
			cp := name
			return &cp
		}
		cp := *envID
		return &cp
	}

	activeApps := []ActiveApplicationDTO{}
	for _, rows := range groups {
		var status string
		if rows[0].Status == "DECOMMISSIONED" {
			for _, r := range rows {
				if r.Status == "SPEC_UNREADABLE" {
					status = "SPEC_UNREADABLE"
					break
				}
			}
		} else if isActiveStatus(rows[0].Status) {
			status = rows[0].Status
		} else {
			for _, r := range rows {
				if isActiveStatus(r.Status) {
					status = r.Status
					break
				}
			}
		}
		if status != "" {
			activeApps = append(activeApps, ActiveApplicationDTO{
				ApplicationName: rows[0].ApplicationName,
				EnvironmentName: resolveEnvName(rows[0].EnvironmentID),
				Status:          status,
			})
		}
	}
	sort.Slice(activeApps, func(i, j int) bool {
		if activeApps[i].ApplicationName != activeApps[j].ApplicationName {
			return activeApps[i].ApplicationName < activeApps[j].ApplicationName
		}
		ei, ej := activeApps[i].EnvironmentName, activeApps[j].EnvironmentName
		if ei == nil && ej == nil {
			return false
		}
		if ei == nil {
			return true
		}
		if ej == nil {
			return false
		}
		return *ei < *ej
	})

	reqRows, err := q.ListPendingRequestsForRepo(ctx, store.ListPendingRequestsForRepoParams{
		RepoName: &repositoryName,
		Column2:  repoIDs,
		Column3:  appNames,
	})
	if err != nil {
		return RepositoryActiveDTO{}, err
	}
	depIDs := []string{}
	for _, r := range reqRows {
		if r.DeploymentID != nil && *r.DeploymentID != "" {
			depIDs = append(depIDs, *r.DeploymentID)
		}
	}
	depByID := map[string]store.PdDeployment{}
	if len(depIDs) > 0 {
		found, err := q.ListDeploymentsByIDs(ctx, depIDs)
		if err != nil {
			return RepositoryActiveDTO{}, err
		}
		for _, d := range found {
			depByID[d.ID] = d
		}
	}

	pendingReqs := []PendingRequestDTO{}
	for _, r := range reqRows {
		var st string
		if r.GateSettledAt == nil {
			if r.DeployHold {
				st = "HELD"
			} else {
				st = "PENDING"
			}
		} else if r.DeploymentID != nil {
			if d, ok := depByID[*r.DeploymentID]; ok {
				if d.Status == "QUEUED" || d.Status == "STARTING" || d.Status == "SPEC_UNREADABLE" {
					st = d.Status
				}
			}
		}
		if st != "" {
			pendingReqs = append(pendingReqs, PendingRequestDTO{
				ID:              r.ID,
				ApplicationName: r.ApplicationName,
				EnvironmentName: resolveEnvName(r.EnvironmentID),
				Status:          st,
			})
		}
	}

	return RepositoryActiveDTO{
		Repository:      repositoryName,
		Active:          len(activeApps) > 0 || len(pendingReqs) > 0,
		Applications:    activeApps,
		PendingRequests: pendingReqs,
	}, nil
}
