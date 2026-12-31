package backups

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// Service resolves effective backup plans across all deployed components and manages short-lived
// read-only Postgres access grants for qits-orchestrator.
type Service struct {
	Pool        *db.Pool
	GitHost     *peers.GitHostClient
	Projects    *projects.Directory
	NodesOf     func(ctx context.Context) func(service string) string
	Pg          resources.BackupAccessProvider
	Environment string
	Log         *slog.Logger
}

func (s *Service) log() *slog.Logger { return cmp.Or(s.Log, slog.Default()) }

// Plan resolves the effective backup plan for every currently active deployment across all projects.
func (s *Service) Plan(ctx context.Context) (apigen.BackupPlan, error) {
	q := store.New(s.Pool)
	active, err := q.ListActiveDeploymentsForBackupPlan(ctx)
	if err != nil {
		return apigen.BackupPlan{}, err
	}
	if len(active) == 0 {
		return apigen.BackupPlan{
			GeneratedAt: time.Now().UTC(),
			Components:  []apigen.BackupComponentPlan{},
		}, nil
	}

	claims, err := q.ListDatabaseClaims(ctx)
	if err != nil {
		return apigen.BackupPlan{}, err
	}
	type appEnvKey struct{ app, env string }
	claimsByApp := map[appEnvKey][]store.ListDatabaseClaimsRow{}
	for _, c := range claims {
		env := ""
		if c.EnvironmentName != nil {
			env = *c.EnvironmentName
		}
		k := appEnvKey{app: c.ApplicationName, env: env}
		claimsByApp[k] = append(claimsByApp[k], c)
	}

	appNames := make([]string, 0, len(active))
	seenApp := map[string]bool{}
	for _, d := range active {
		if !seenApp[d.ApplicationName] {
			seenApp[d.ApplicationName] = true
			appNames = append(appNames, d.ApplicationName)
		}
	}
	reqRows, err := q.ListDeploymentRequestsForBackupPlan(ctx, appNames)
	if err != nil {
		return apigen.BackupPlan{}, err
	}
	type appEnvIDKey struct{ app, envID string }
	reqsByPlace := map[appEnvIDKey][]store.ListDeploymentRequestsForBackupPlanRow{}
	reqByDepID := map[string]store.ListDeploymentRequestsForBackupPlanRow{}
	for _, r := range reqRows {
		envID := ""
		if r.EnvironmentID != nil {
			envID = *r.EnvironmentID
		}
		k := appEnvIDKey{app: r.ApplicationName, envID: envID}
		reqsByPlace[k] = append(reqsByPlace[k], r)
		if r.DeploymentID != nil && *r.DeploymentID != "" {
			if _, exists := reqByDepID[*r.DeploymentID]; !exists {
				reqByDepID[*r.DeploymentID] = r
			}
		}
	}

	var placeSlugs map[projects.Place]string
	if s.Projects != nil {
		placeSlugs, _ = s.Projects.OfPlaces(ctx)
	}

	var nodeOf func(string) string
	if s.NodesOf != nil {
		nodeOf = s.NodesOf(ctx)
	}
	componentCatalog := map[string]map[string]string{}
	resolveComponent := func(projectSlug, repoID, repoName, appName string) string {
		if s.GitHost != nil && projectSlug != "" {
			cat, ok := componentCatalog[projectSlug]
			if !ok {
				var err error
				cat, err = s.GitHost.RepositoryComponents(ctx, projectSlug)
				if err != nil {
					s.log().Warn("could not read repository components from githost", "project", projectSlug, "error", err)
					cat = map[string]string{}
				}
				componentCatalog[projectSlug] = cat
			}
			if repoID != "" && cat[repoID] != "" {
				return cat[repoID]
			}
			if repoName != "" && cat[repoName] != "" {
				return cat[repoName]
			}
		}
		return cmp.Or(repoName, appName)
	}

	components := make([]apigen.BackupComponentPlan, 0, len(active))
	for _, d := range active {
		envID := ""
		if d.EnvironmentID != nil {
			envID = *d.EnvironmentID
		}
		placeReqs := reqsByPlace[appEnvIDKey{app: d.ApplicationName, envID: envID}]
		activeReq, hasActiveReq := reqByDepID[d.ID]
		if !hasActiveReq {
			for _, r := range placeReqs {
				if d.Version != nil && r.Version == *d.Version {
					activeReq, hasActiveReq = r, true
					break
				}
			}
		}
		if !hasActiveReq && len(placeReqs) > 0 {
			activeReq, hasActiveReq = placeReqs[0], true
		}

		projectSlug := ""
		if placeSlugs != nil {
			projectSlug = placeSlugs[projects.Place{EnvironmentID: envID, Application: d.ApplicationName}]
		}
		if projectSlug == "" && hasActiveReq && activeReq.ProjectID != nil && s.Projects != nil {
			if p, err := s.Projects.Resolve(ctx, *activeReq.ProjectID); err == nil {
				projectSlug = p.Slug
			}
		}
		if projectSlug == "" {
			projectSlug = domain.PlatformProject
		}

		var repoID, repoName, variant string
		if hasActiveReq {
			repoID = deref(activeReq.RepoID)
			repoName = deref(activeReq.RepoName)
			variant = deref(activeReq.Variant)
		}
		commitSha := deref(d.CommitSha)
		if commitSha == "" && hasActiveReq {
			commitSha = deref(activeReq.CommitSha)
		}
		version := deref(d.Version)
		if version == "" && hasActiveReq {
			version = activeReq.Version
		}

		repoRef := peers.RepositoryRef{
			RepoID:    repoID,
			ProjectID: projectSlug,
			RepoName:  repoName,
		}
		deployedRev := cmp.Or(commitSha, refOfVersion(version))

		// Obtain deployments.yml spec (from prepared_spec if stored, else from githost).
		parsedSpec := s.loadSpec(ctx, d.PreparedSpec, repoRef, deployedRev, variant)

		// Read deployed backup[.variant].yml and docs/entities.json.
		decl, declErr := s.readDeclaration(ctx, repoRef, deployedRev, variant)
		excludedTables := s.readExcludedTables(ctx, repoRef, deployedRev)

		// Compare against newest release request if one exists with a different commit/version.
		latestDiffers := false
		var latestVersion *string
		if len(placeReqs) > 0 {
			newest := placeReqs[0]
			newestCommit := deref(newest.CommitSha)
			if isDifferentRelease(version, commitSha, newest.Version, newestCommit) {
				v := newest.Version
				latestVersion = &v
				newestRev := cmp.Or(newestCommit, refOfVersion(newest.Version))
				newestRef := peers.RepositoryRef{
					RepoID:    cmp.Or(deref(newest.RepoID), repoID),
					ProjectID: projectSlug,
					RepoName:  cmp.Or(deref(newest.RepoName), repoName),
				}
				newestVariant := cmp.Or(deref(newest.Variant), variant)
				newestDecl, newestErr := s.readDeclaration(ctx, newestRef, newestRev, newestVariant)
				newestExcluded := s.readExcludedTables(ctx, newestRef, newestRev)
				if newestErr == "" && (!decl.Equal(newestDecl) || !slices.Equal(excludedTables, newestExcluded)) {
					latestDiffers = true
				}
			}
		}

		component := resolveComponent(projectSlug, repoID, repoName, d.ApplicationName)
		node := ""
		if nodeOf != nil {
			node = nodeOf(domain.WireAlias(d.EnvironmentName, d.ApplicationName))
		}

		// Resolve databases (provisioned claims + declared resources, deduplicated).
		dbEff := decl.EffectiveDatabases()
		dbPlans := buildDatabasePlans(d.ApplicationName, d.EnvironmentName, claimsByApp[appEnvKey{app: d.ApplicationName, env: d.EnvironmentName}], parsedSpec.Resources, dbEff, excludedTables)

		// Resolve private volumes -> /srv/<project>/<component>/<name>.
		dirPlans := buildDirectoryPlans(projectSlug, component, node, parsedSpec.Volumes, decl)

		compBackedUp, compSource, compReason := decl.ComponentPolicy()
		nothingToBackUp := true
		for _, dbp := range dbPlans {
			if dbp.BackedUp {
				nothingToBackUp = false
				break
			}
		}
		if nothingToBackUp {
			for _, dirp := range dirPlans {
				if dirp.BackedUp {
					nothingToBackUp = false
					break
				}
			}
		}

		var declErrPtr *string
		if declErr != "" {
			declErrPtr = &declErr
		}
		var variantPtr *string
		if variant != "" {
			variantPtr = &variant
		}
		var versionPtr *string
		if version != "" {
			versionPtr = &version
		}
		var commitPtr *string
		if commitSha != "" {
			commitPtr = &commitSha
		}

		components = append(components, apigen.BackupComponentPlan{
			ProjectSlug:          projectSlug,
			Component:            component,
			RepositoryName:       cmp.Or(repoName, d.ApplicationName),
			ApplicationName:      d.ApplicationName,
			EnvironmentName:      d.EnvironmentName,
			Version:              versionPtr,
			CommitSha:            commitPtr,
			Variant:              variantPtr,
			Node:                 node,
			BackedUp:             compBackedUp,
			Source:               compSource,
			Reason:               compReason,
			NothingToBackUp:      nothingToBackUp,
			LatestReleaseDiffers: latestDiffers,
			LatestVersion:        latestVersion,
			DeclarationError:     declErrPtr,
			Databases:            dbPlans,
			Directories:          dirPlans,
		})
	}

	slices.SortFunc(components, func(a, b apigen.BackupComponentPlan) int {
		if c := strings.Compare(a.ProjectSlug, b.ProjectSlug); c != 0 {
			return c
		}
		if c := strings.Compare(a.Component, b.Component); c != 0 {
			return c
		}
		if c := strings.Compare(a.ApplicationName, b.ApplicationName); c != 0 {
			return c
		}
		return strings.Compare(a.EnvironmentName, b.EnvironmentName)
	})

	return apigen.BackupPlan{
		GeneratedAt: time.Now().UTC(),
		Components:  components,
	}, nil
}

// CreateDatabaseAccess issues a short-lived read-only Postgres role and measures DB/table sizes.
func (s *Service) CreateDatabaseAccess(ctx context.Context, req apigen.BackupDatabaseAccessRequest) (apigen.BackupDatabaseAccessGrant, error) {
	if s.Pg == nil || !s.Pg.Configured() {
		return apigen.BackupDatabaseAccessGrant{}, &domain.HTTPError{Status: 503, Message: "postgres admin credentials are not configured"}
	}
	envName := s.Environment
	if req.EnvironmentName != nil && strings.TrimSpace(*req.EnvironmentName) != "" {
		envName = strings.TrimSpace(*req.EnvironmentName)
	}
	if envName == "" {
		envName = domain.PlatformProject
	}
	var ttl time.Duration
	if req.TTLSeconds != nil {
		ttl = time.Duration(*req.TTLSeconds) * time.Second
	}
	dbs := make([]resources.BackupDatabaseRequest, 0, len(req.Databases))
	for _, item := range req.Databases {
		tables := make([]resources.BackupTableRef, 0, len(item.ExcludedTables))
		for _, t := range item.ExcludedTables {
			schema := "public"
			if t.Schema != nil && strings.TrimSpace(*t.Schema) != "" {
				schema = strings.TrimSpace(*t.Schema)
			}
			tables = append(tables, resources.BackupTableRef{Schema: schema, Table: t.Table})
		}
		dbs = append(dbs, resources.BackupDatabaseRequest{
			Database:       item.Database,
			ExcludedTables: tables,
		})
	}
	mode := "backup"
	if req.Mode != nil && strings.TrimSpace(*req.Mode) != "" {
		mode = strings.TrimSpace(*req.Mode)
	}
	var (
		grant resources.BackupAccessGrant
		err   error
	)
	switch mode {
	case "backup":
		grant, err = s.Pg.CreateBackupAccess(ctx, envName, dbs, ttl)
	case "restore":
		grant, err = s.Pg.CreateRestoreAccess(ctx, envName, dbs, ttl)
	default:
		return apigen.BackupDatabaseAccessGrant{}, domain.BadRequest(`mode must be "backup" or "restore"`)
	}
	if err != nil {
		return apigen.BackupDatabaseAccessGrant{}, err
	}
	apiDBs := make([]apigen.BackupDatabaseSize, 0, len(grant.Databases))
	for _, d := range grant.Databases {
		apiTables := make([]apigen.BackupTableSize, 0, len(d.ExcludedTables))
		for _, t := range d.ExcludedTables {
			apiTables = append(apiTables, apigen.BackupTableSize{
				Schema:    t.Schema,
				Table:     t.Table,
				SizeBytes: t.SizeBytes,
			})
		}
		apiDBs = append(apiDBs, apigen.BackupDatabaseSize{
			Database:       d.Database,
			SizeBytes:      d.SizeBytes,
			ExcludedTables: apiTables,
		})
	}
	return apigen.BackupDatabaseAccessGrant{
		GrantID:         grant.GrantID,
		EnvironmentName: grant.EnvironmentName,
		Host:            grant.Host,
		Port:            int32(grant.Port),
		RoleName:        grant.RoleName,
		Password:        grant.Password,
		ExpiresAt:       grant.ExpiresAt.UTC(),
		Databases:       apiDBs,
	}, nil
}

// RevokeDatabaseAccess revokes and drops a short-lived backup Postgres role.
func (s *Service) RevokeDatabaseAccess(ctx context.Context, grantID, environmentName string) error {
	if s.Pg == nil || !s.Pg.Configured() {
		return &domain.HTTPError{Status: 503, Message: "postgres admin credentials are not configured"}
	}
	envName := strings.TrimSpace(environmentName)
	if envName == "" {
		envName = cmp.Or(s.Environment, domain.PlatformProject)
	}
	return s.Pg.RevokeBackupAccess(ctx, envName, grantID)
}

// RunSweep periodically drops expired qits_backup_* roles until ctx is cancelled.
func (s *Service) RunSweep(ctx context.Context, every time.Duration) {
	if s.Pg == nil || !s.Pg.Configured() || every <= 0 {
		return
	}
	envName := cmp.Or(s.Environment, domain.PlatformProject)
	sweep := func() {
		dropped, err := s.Pg.SweepExpiredBackupRoles(ctx, envName)
		if err != nil {
			if ctx.Err() == nil {
				s.log().Warn("failed to sweep expired backup roles", "environment", envName, "error", err)
			}
			return
		}
		if dropped > 0 {
			s.log().Info("dropped expired backup roles", "environment", envName, "count", dropped)
		}
	}
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sweep()
		}
	}
}

func (s *Service) loadSpec(ctx context.Context, prepared []byte, ref peers.RepositoryRef, rev, variant string) spec.Spec {
	if len(prepared) > 0 {
		var parsed spec.Spec
		if err := json.Unmarshal(prepared, &parsed); err == nil {
			return parsed
		}
	}
	if s.GitHost == nil || rev == "" || (ref.RepoID == "" && ref.RepoName == "") {
		return spec.Defaults()
	}
	path := ".config/qits/deployments.yml"
	if variant != "" {
		path = ".config/qits/deployments." + variant + ".yml"
	}
	blob, err := s.GitHost.ReadBlob(ctx, ref, rev, path)
	if err != nil || !blob.Found {
		return spec.Defaults()
	}
	var parsed spec.Spec
	if variant != "" {
		parsed, err = spec.ParseVariant(blob.Content, path)
	} else {
		parsed, err = spec.Parse(blob.Content, path)
	}
	if err != nil {
		return spec.Defaults()
	}
	return parsed
}

func (s *Service) readDeclaration(ctx context.Context, ref peers.RepositoryRef, rev, variant string) (Declaration, string) {
	if s.GitHost == nil || rev == "" || (ref.RepoID == "" && ref.RepoName == "") {
		return Declaration{}, ""
	}
	path := PathOf(variant)
	blob, err := s.GitHost.ReadBlob(ctx, ref, rev, path)
	if err != nil {
		return Declaration{}, fmt.Sprintf("could not read %s: %v", path, err)
	}
	if !blob.Found {
		return Declaration{}, ""
	}
	decl, err := Parse(blob.Content, path)
	if err != nil {
		return Declaration{}, err.Error()
	}
	return decl, ""
}

func (s *Service) readExcludedTables(ctx context.Context, ref peers.RepositoryRef, rev string) []apigen.BackupExcludedTable {
	if s.GitHost == nil || rev == "" || (ref.RepoID == "" && ref.RepoName == "") {
		return []apigen.BackupExcludedTable{}
	}
	blob, err := s.GitHost.ReadBlob(ctx, ref, rev, EntitiesPath)
	if err != nil || !blob.Found {
		return []apigen.BackupExcludedTable{}
	}
	tables, err := ParseExcludedTables(blob.Content)
	if err != nil {
		s.log().Warn("could not parse docs/entities.json for backup plan", "repo", cmp.Or(ref.RepoName, ref.RepoID), "rev", rev, "error", err)
		return []apigen.BackupExcludedTable{}
	}
	return tables
}

func buildDatabasePlans(
	appName, envName string,
	claims []store.ListDatabaseClaimsRow,
	declared []spec.ResourceSpec,
	eff EffectiveTarget,
	excludedTables []apigen.BackupExcludedTable,
) []apigen.BackupDatabasePlan {
	type dbEntry struct {
		resourceName string
		database     string
	}
	byDB := map[string]dbEntry{}
	for _, c := range claims {
		if c.DatabaseName == nil || *c.DatabaseName == "" {
			continue
		}
		byDB[*c.DatabaseName] = dbEntry{resourceName: c.ResourceName, database: *c.DatabaseName}
	}
	if resolved, err := resources.Resolve(appName, envName, declared); err == nil {
		for _, r := range resolved {
			if r.Type != spec.ResourcePostgres || r.Database == "" {
				continue
			}
			if _, exists := byDB[r.Database]; !exists {
				byDB[r.Database] = dbEntry{resourceName: r.Name, database: r.Database}
			}
		}
	}
	entries := make([]dbEntry, 0, len(byDB))
	for _, e := range byDB {
		entries = append(entries, e)
	}
	slices.SortFunc(entries, func(a, b dbEntry) int {
		if c := strings.Compare(a.resourceName, b.resourceName); c != 0 {
			return c
		}
		return strings.Compare(a.database, b.database)
	})

	out := make([]apigen.BackupDatabasePlan, 0, len(entries))
	for _, e := range entries {
		var copies *apigen.BackupCopies
		if eff.Copies != nil {
			copies = eff.Copies.ToAPI()
		}
		// Attach docs/entities.json excluded tables to the primary application database ("db")
		// or to the single database when the component has only one.
		tables := []apigen.BackupExcludedTable{}
		if len(excludedTables) > 0 && (e.resourceName == "db" || len(entries) == 1) {
			tables = slices.Clone(excludedTables)
		}
		out = append(out, apigen.BackupDatabasePlan{
			ResourceName:   e.resourceName,
			Database:       e.database,
			BackedUp:       eff.BackedUp,
			Copies:         copies,
			Source:         eff.Source,
			Reason:         eff.Reason,
			ExcludedTables: tables,
		})
	}
	return out
}

func buildDirectoryPlans(projectSlug, component, node string, volumes []spec.VolumeSpec, decl Declaration) []apigen.BackupDirectoryPlan {
	private := make([]spec.VolumeSpec, 0)
	for _, v := range volumes {
		if v.Scope == spec.VolumePrivate {
			private = append(private, v)
		}
	}
	slices.SortFunc(private, func(a, b spec.VolumeSpec) int {
		return strings.Compare(a.Name, b.Name)
	})
	out := make([]apigen.BackupDirectoryPlan, 0, len(private))
	for _, v := range private {
		eff := decl.EffectiveDirectory(v.Name)
		var copies *apigen.BackupCopies
		if eff.Copies != nil {
			copies = eff.Copies.ToAPI()
		}
		out = append(out, apigen.BackupDirectoryPlan{
			Name:          v.Name,
			ContainerPath: v.Target,
			HostPath:      fmt.Sprintf("/srv/%s/%s/%s", projectSlug, component, v.Name),
			Node:          node,
			BackedUp:      eff.BackedUp,
			Copies:        copies,
			Source:        eff.Source,
			Reason:        eff.Reason,
		})
	}
	return out
}

func isDifferentRelease(deployedVer, deployedSha, latestVer, latestSha string) bool {
	if latestSha != "" && deployedSha != "" {
		return latestSha != deployedSha
	}
	return latestVer != "" && latestVer != deployedVer
}

func refOfVersion(version string) string {
	if version == "" {
		return ""
	}
	return "refs/tags/" + version
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return strings.TrimSpace(*s)
}
