package contracts_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/api"
	"qits.wohlben.eu/qits-deployments-goservice/internal/backups"
	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/egress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/feed"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/hostclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/names"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicedge"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/reads"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/splitcheck"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

type staticToken string

func (s staticToken) Token(context.Context) (string, error) { return string(s), nil }

const contractBackupGrantID = "00000000-0000-4000-8000-000000000001"

type fakeBackupPg struct{}

func (*fakeBackupPg) Configured() bool { return true }
func (*fakeBackupPg) CreateBackupAccess(_ context.Context, envName string, dbs []resources.BackupDatabaseRequest, ttl time.Duration) (resources.BackupAccessGrant, error) {
	if len(dbs) == 0 {
		return resources.BackupAccessGrant{}, domain.BadRequest("at least one database is required")
	}
	if ttl == 0 {
		ttl = resources.DefaultBackupAccessTTL
	}
	outDBs := make([]resources.BackupDatabaseSize, 0, len(dbs))
	for _, d := range dbs {
		tables := make([]resources.BackupTableSize, 0, len(d.ExcludedTables))
		for _, tbl := range d.ExcludedTables {
			tables = append(tables, resources.BackupTableSize{Schema: tbl.Schema, Table: tbl.Table, SizeBytes: 1024})
		}
		outDBs = append(outDBs, resources.BackupDatabaseSize{Database: d.Database, SizeBytes: 65536, ExcludedTables: tables})
	}
	return resources.BackupAccessGrant{
		GrantID:         contractBackupGrantID,
		EnvironmentName: envName,
		Host:            resources.ServerHost(envName),
		Port:            resources.PostgresPort,
		RoleName:        resources.BackupRoleName(contractBackupGrantID),
		Password:        "contract-backup-password",
		ExpiresAt:       time.Now().UTC().Add(ttl).Truncate(time.Second),
		Databases:       outDBs,
	}, nil
}
func (*fakeBackupPg) CreateRestoreAccess(ctx context.Context, envName string, dbs []resources.BackupDatabaseRequest, ttl time.Duration) (resources.BackupAccessGrant, error) {
	return (&fakeBackupPg{}).CreateBackupAccess(ctx, envName, dbs, ttl)
}
func (*fakeBackupPg) RevokeBackupAccess(_ context.Context, _, grantID string) error {
	return resources.ValidateBackupGrantID(grantID)
}
func (*fakeBackupPg) SweepExpiredBackupRoles(_ context.Context, _ string) (int, error) {
	return 0, nil
}

// runs puts services that nodes-control has into the swarm.
func (b *stateBackend) runs(services ...domain.LabelledService) {
	for _, s := range services {
		b.docker.Put(s.Service, &swarmtest.Service{Image: "x/contract:1", Tasks: "Running", Labels: s.Labels})
	}
}

type stateBackend struct {
	pool       *db.Pool
	srv        *httptest.Server
	docker     *swarmtest.Docker
	driver     *swarm.Driver
	splitCheck *splitcheck.Checker
	githostSrv *httptest.Server
	blobs      map[string]string
	engine     *deploy.Engine
	owners     *criteriaOwners // what a held deployment can wait for
	events     *eventRecorder  // what the service published
	announcer  *bus.Announcer  // what publishes to it
	edge       *publicedge.Service
}

// newStateBackend is the REST surface on an empty database. With a validator it checks the bearer
// of each request as the running service does; without one the claims come from the request's context.
func newStateBackend(t testing.TB, validator *auth.Validator) *stateBackend {
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := db.Migrate(ctx, pool, migrations.FS, db.MigrateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE TABLE
		pd_service_link, pd_service, pd_environment, pd_deployment, pd_deployment_request,
		pd_owed_release, pd_setting, pd_resource, pd_decommission,
		pd_egress_declaration, pd_egress_grant_table, pd_publish_owner,
		pd_public_declaration, pd_public_claim_table, pd_project, pd_endpoint_declaration, pd_service_home, pd_pending_verdict, pd_move, pd_prepared_spec CASCADE`); err != nil {
		t.Fatal(err)
	}

	b := &stateBackend{
		pool:   pool,
		docker: swarmtest.New(),
		blobs:  map[string]string{},
	}

	b.githostSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for suffix, content := range b.blobs {
			if strings.HasSuffix(r.URL.Path, suffix) {
				w.Header().Set("Git-Commit-Sha", "0123456789abcdef0123456789abcdef01234567")
				_, _ = w.Write([]byte(content))
				return
			}
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(b.githostSrv.Close)

	artSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"removed":[{"type":"oci","repository":"contract-repo","name":"qits/contract-app","versions":["2026.1.1"]}]}`))
	}))
	t.Cleanup(artSrv.Close)

	swarmCfg := swarm.DefaultConfig()
	swarmCfg.PlatformDomain = "wohlben.eu"
	loaded, err := homes.Load(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	driver := b.docker.Driver(t, swarmCfg, loaded)
	b.driver = driver

	githostClient := &peers.GitHostClient{BaseURL: b.githostSrv.URL, Tokens: staticToken("tok")}
	artClient := &peers.ArtifactsClient{BaseURL: artSrv.URL, Tokens: staticToken("tok")}

	b.events = newEventRecorder(t)
	b.announcer = b.events.announcer(t, pool)

	topoSvc := &topology.Service{Pool: pool}
	settingsSvc := &settings.Service{Pool: pool}
	readsSvc := &reads.Service{Pool: pool}
	hostChecker := &hostclaims.Checker{Pool: pool, Reader: driver}
	b.splitCheck = &splitcheck.Checker{Driver: driver, FlatNetwork: "qits-net", PrivateNetwork: "qits-private"}
	egressSvc := &egress.Service{Pool: pool, GitHost: githostClient}

	endpointsSvc := &endpoints.Service{Pool: pool, GitHost: githostClient}

	b.edge = &publicedge.Service{Declared: endpointsSvc.PlatformPaths, Domain: "wohlben.eu"}

	b.owners = newCriteriaOwners(t)
	eng := deploy.NewEngine(&deploy.Engine{
		Pool: pool, Driver: driver, Topology: topoSvc, Settings: settingsSvc,
		HostClaims: hostChecker, SplitCheck: b.splitCheck,
		Egress: egressSvc, Endpoints: endpointsSvc, GitHost: githostClient, Artifacts: artClient,
		Release: b.owners.client(), Toggles: b.owners,
		Announcer: b.announcer, PlatformDomain: "wohlben.eu",
	})
	b.engine = eng
	settingsSvc.Driver = eng
	readsSvc.Projects = eng.ProjectDirectory

	handlers := &api.Handlers{
		Validator:    validator,
		DisableAuth:  validator == nil,
		Topology:     topoSvc,
		Settings:     settingsSvc,
		Reads:        readsSvc,
		HostChecker:  hostChecker,
		SplitChecker: b.splitCheck,
		Deploy:       eng,
		Egress:       egressSvc,
		Endpoints:    endpointsSvc,
		Driver:       driver,
		Names:        &names.Deployed{Pool: pool, Projects: eng.ProjectDirectory, Domain: "wohlben.eu"},
		PublicNames:  &publicingress.Service{Pool: pool, Projects: eng.ProjectDirectory, Domain: "wohlben.eu", Served: endpointsSvc.Served},
		PublicEdge:   b.edge,
		Backups: &backups.Service{
			Pool:        pool,
			GitHost:     githostClient,
			Projects:    eng.ProjectDirectory,
			NodesOf:     driver.NodesOf,
			Pg:          &fakeBackupPg{},
			Environment: "platform",
		},
		Live: feed.New(t.Context(), pool, eng.ProjectSlugs.SlugOf, nil),
	}
	mux, _ := handlers.RouteSet()
	if validator != nil {
		b.srv = httptest.NewServer(mux)
		t.Cleanup(b.srv.Close)
		return b
	}
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Preserve claims injected by providerFront if running in-process, else derive from path.
		if auth.ClaimsFrom(r.Context()) == nil {
			r = r.WithContext(auth.WithClaims(r.Context(), defaultClaimsFor(r.Method, r.URL.Path)))
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(b.srv.Close)
	return b
}

func allStateNames() map[string]bool {
	return map[string]bool{
		"an environment":                                                             true,
		"the platform environment exists":                                            true,
		"no environment of the name":                                                 true,
		"an environment to tear down":                                                true,
		"a service linked into an environment":                                       true,
		"an application deployed in an environment":                                  true,
		"an application running in an environment":                                   true,
		"an application serving with a rollback version":                             true,
		"an application with a rollback floor":                                       true,
		"a deployed application with backup declarations":                            true,
		"an application whose only deployment failed":                                true,
		"an application that was never deployed":                                     true,
		"an application decommissioned with its artifacts purged":                    true,
		"an application with settings in an environment":                             true,
		"an application whose settings changed since its deployment":                 true,
		"an application holding a database":                                          true,
		"an application holding a service client":                                    true,
		"a deployment request held for approval":                                     true,
		"a deployment request held for decline":                                      true,
		"a deployment request that deployed":                                         true,
		"a project with deployment requests":                                         true,
		"a project with no deployment requests":                                      true,
		"a release with a variant deployed":                                          true,
		"a release with no deployment requests":                                      true,
		"a release with one deployment request":                                      true,
		"a released version of a deployable repository":                              true,
		"the machine gate is on":                                                     true,
		"a host another application claims":                                          true,
		"a host no application claims":                                               true,
		"a bridged service":                                                          true,
		"a clean split":                                                              true,
		"a private service whose resolvers drift":                                    true,
		"services at home in Docker and at nodes-control":                            true,
		"a service whose move to nodes-control would replace its tasks":              true,
		"a service that can move to another node":                                    true,
		"a service that can move to another node asked for by its name":              true,
		"a service that can move to another node, only asked":                        true,
		"a service that can move to another node, only asked, asked for by its name": true,
		"a service that keeps data on its node":                                      true,
		"a service that keeps data on its node asked for by its name":                true,
		"services that were moved":                                                   true,
		"an egress grant table with one route":                                       true,
		"an egress grant table with a project route":                                 true,
		"an empty egress grant table":                                                true,
		"an application asked for by its name":                                       true,
		"a retired application asked for by its name":                                true,
		"no application of that name":                                                true,
		"a project with names":                                                       true,
		"a project with a served public endpoint":                                    true,
		"a project with no names":                                                    true,
		"a project whose names are not all known":                                    true,
		"no project of that slug":                                                    true,
		"an application name without its environment":                                true,
		"the egress grants of one application":                                       true,
		"an application with declared endpoints":                                     true,
		"a public ingress with a path that is down":                                  true,
		"a public ingress with a path that opens on demand":                          true,
		"an environment asked for by its name":                                       true,
		"the deployments of an environment asked for by its name":                    true,
		"an application to roll back asked for by its name":                          true,
		"an application that was never deployed asked for by its name":               true,
		"a project with deployment requests asked for by its slug":                   true,
		"a project with no deployment requests asked for by its slug":                true,
		"a release with a variant asked for by its repository name":                  true,
		"a release with one deployment request asked for by its repository name":     true,
		"a release with no deployment requests asked for by its repository name":     true,
		"a held deployment request that can wait for a release request":              true,
		"a held deployment request that can wait for a toggle":                       true,
		"a held deployment request that waits for a release request":                 true,
		"a held deployment request that waits for a toggle":                          true,
		"a held deployment request that waits for a successor":                       true,
		"a held deployment request whose criterion could not be read":                true,
		"a held deployment request whose criterion can no longer be met":             true,
		"a deployment request started by its criterion":                              true,
		"a held deployment request whose own release request is asked for":           true,
		"a held deployment request that another one waits for":                       true,
		"a held deployment request and a release request nobody knows":               true,
		"a held deployment request asked for with every held one":                    true,
		"no deployment is held for manual deployment":                                true,
		"a toggle a held deployment waits for":                                       true,
		"no held deployment waits for a toggle":                                      true,

		"a held deployment request that waits for a release request of another project": true,
	}
}

func seedProviderState(t testing.TB, b *stateBackend, state string) (map[string]string, bool) {
	ctx := context.Background()
	q := store.New(b.pool)
	now := time.Now().UTC().Truncate(time.Millisecond)
	str := func(s string) *string { return &s }

	seedEnv := func(name string, designated bool) string {
		id := ids.New().String()
		_, err := q.InsertEnvironment(ctx, store.InsertEnvironmentParams{
			ID: id, Name: name, Network: "qits-env-" + name, Designated: designated, CreatedAt: now,
		})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}

	seedContractProject := func() *string {
		id := ids.New().String()
		if _, err := q.UpsertProject(ctx, store.UpsertProjectParams{
			Slug: "contract-project", ProjectID: id, Present: true, EventID: ids.New().String(), OccurredAt: now,
		}); err != nil {
			t.Fatal(err)
		}
		return &id
	}

	seedActiveApp := func(envID, envName, app, repoID, repoName, ver string) (depID, reqID string) {
		depID = ids.New().String()
		reqID = ids.New().String()
		cname := envName + "-" + app
		port := int32(8080)
		_, err := q.InsertDeployment(ctx, store.InsertDeploymentParams{
			ID: depID, ApplicationName: app, EnvironmentID: &envID, CommitSha: str("0123456789abcdef"), RunID: str("run-contract"),
			Status: "ACTIVE", ContainerName: &cname, CreatedAt: now, FinishedAt: &now,
			Routes: str("/" + app), UpstreamPort: &port, BrowserHost: str(app), Version: &ver,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
			ID: reqID, ApplicationName: app, Version: ver, EnvironmentID: &envID,
			RepoID: &repoID, RepoName: &repoName, ProjectID: seedContractProject(),
			QualityGate: "MET", DeploymentID: &depID, CreatedAt: now, GateSettledAt: &now,
		})
		if err != nil {
			t.Fatal(err)
		}
		svcID := ids.New().String()
		_, _ = q.InsertService(ctx, store.InsertServiceParams{
			ID: svcID, Name: app, AvailableOnEnv: true, HealthPath: str("/q/health/ready"), CreatedAt: now,
		})
		_ = q.InsertServiceLink(ctx, store.InsertServiceLinkParams{
			ID: ids.New().String(), ServiceID: svcID, EnvironmentID: envID, CreatedAt: now,
		})
		return depID, reqID
	}

	// seedSettledRequest is the request of a deployment. It names the project whose artifacts a
	// decommission purges (qits-5116).
	seedSettledRequest := func(envID, app, depID string) {
		if _, err := q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
			ID: ids.New().String(), ApplicationName: app, Version: "2026.1.1", EnvironmentID: &envID,
			ProjectID: seedContractProject(), QualityGate: "MET", DeploymentID: &depID, CreatedAt: now, GateSettledAt: &now,
		}); err != nil {
			t.Fatal(err)
		}
	}

	seedProject := func(slug string, present bool) {
		if _, err := q.UpsertProject(ctx, store.UpsertProjectParams{
			Slug: slug, ProjectID: ids.New().String(), Present: present, SupportsEnvironments: false, EventID: ids.New().String(), OccurredAt: now,
		}); err != nil {
			t.Fatal(err)
		}
	}
	// seedNamed deploys an application of a project, as its release did.
	seedNamed := func(envID, project, app, host, exposure string, publicName bool) {
		depID, cname := ids.New().String(), "dev-"+app
		if _, err := q.InsertDeployment(ctx, store.InsertDeploymentParams{
			ID: depID, ApplicationName: app, EnvironmentID: &envID, Status: "ACTIVE", ContainerName: &cname,
			CreatedAt: now, FinishedAt: &now, Routes: str("/"), BrowserHost: &host, Version: str("2026.1.1"),
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
			ID: ids.New().String(), ApplicationName: app, Version: "2026.1.1", EnvironmentID: &envID,
			ProjectID: &project, QualityGate: "MET", DeploymentID: &depID, CreatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
		if exposure == "" {
			return
		}
		if err := q.RecordDeploymentAccess(ctx, store.RecordDeploymentAccessParams{DeploymentID: depID, Exposure: exposure, PublicName: publicName}); err != nil {
			t.Fatal(err)
		}
	}

	// seedRelease deploys version 2026.1.1 of a repository with a name and an id of its own.
	seedRelease := func(variant bool) map[string]string {
		envID, repoID := seedEnv("dev", true), ids.New().String()
		_, reqID := seedActiveApp(envID, "dev", "contract-app", repoID, "contract-repo", "2026.1.1")
		if variant {
			if _, err := b.pool.Exec(ctx, "UPDATE pd_deployment_request SET declared_variants = 'private' WHERE id = $1", reqID); err != nil {
				t.Fatal(err)
			}
			depID := ids.New().String()
			if _, err := q.InsertDeployment(ctx, store.InsertDeploymentParams{
				ID: depID, ApplicationName: "contract-app-private", EnvironmentID: &envID, Status: "ACTIVE", CreatedAt: now, FinishedAt: &now, Version: str("2026.1.1"),
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
				ID: ids.New().String(), ApplicationName: "contract-app-private", Version: "2026.1.1", EnvironmentID: &envID,
				RepoID: &repoID, RepoName: str("contract-repo"), ProjectID: str("contract-project"),
				QualityGate: "MET", DeploymentID: &depID, CreatedAt: now, GateSettledAt: &now, Variant: str("private"),
			}); err != nil {
				t.Fatal(err)
			}
		}
		return map[string]string{
			"applicationName": "contract-app", "deploymentRequestId": reqID,
			"projectSlug": "contract-project", "repositoryName": "contract-repo", "version": "2026.1.1",
		}
	}
	// only leaves out the ids of a state that is asked for by names.
	only := func(params map[string]string, gateOn bool) (map[string]string, bool) {
		delete(params, "environmentId")
		delete(params, "applicationId")
		delete(params, "repoId")
		return params, gateOn
	}

	if params, ok := seedCriterionState(t, b, state); ok {
		return params, false
	}
	switch state {
	case "a project with names":
		envID := seedEnv("dev", true)
		seedProject("contract", true)
		seedProject("another", true)
		seedNamed(envID, "contract", "contract-landing", "landing", "private", false)
		seedNamed(envID, "contract", "contract-app", "app", "private", false)
		seedNamed(envID, "contract", "contract-public", "public", "isolated", true)
		seedNamed(envID, "another", "another-app", "other", "private", false)
		return map[string]string{"project": "contract"}, false

	case "a project with a served public endpoint":
		envID := seedEnv("dev", true)
		seedProject("public", true)
		id := ids.New().String()
		if err := q.UpsertEndpoint(ctx, store.UpsertEndpointParams{ID: id, EnvironmentID: envID, ProjectSlug: "contract", ApplicationName: "contract-app",
			Kind: "https", Target: "/join", Cookies: []string{}, Deployed: true, DeclaredAt: now, Access: "open"}); err != nil {
			t.Fatal(err)
		}
		return map[string]string{"project": "public"}, false

	case "a project with no names":
		seedEnv("dev", true)
		seedProject("contract", true)
		return map[string]string{"project": "contract"}, false

	case "a project whose names are not all known":
		envID := seedEnv("dev", true)
		seedProject("contract", true)
		seedNamed(envID, "contract", "contract-landing", "landing", "private", false)
		seedNamed(envID, "contract", "contract-app", "app", "", false)
		return map[string]string{"project": "contract"}, false

	case "no project of that slug":
		seedEnv("dev", true)
		seedProject("contract", false)
		return map[string]string{"project": "contract"}, false

	case "an environment":
		envID := seedEnv("contract-env", false)
		return map[string]string{"environmentId": envID}, false

	case "the platform environment exists":
		envID := seedEnv("dev", true)
		return map[string]string{"environmentId": envID, "environmentName": "dev"}, false

	case "no environment of the name":
		return map[string]string{"environmentName": "contract-fresh", "network": "qits-env-contract-fresh"}, false

	case "an environment to tear down":
		envID := seedEnv("contract-teardown", false)
		return map[string]string{"environmentId": envID}, false

	case "a service linked into an environment":
		envID := seedEnv("dev", true)
		svcID := ids.New().String()
		_, _ = q.InsertService(ctx, store.InsertServiceParams{ID: svcID, Name: "contract-svc", AvailableOnEnv: true, CreatedAt: now})
		_ = q.InsertServiceLink(ctx, store.InsertServiceLinkParams{ID: ids.New().String(), ServiceID: svcID, EnvironmentID: envID, CreatedAt: now})
		return map[string]string{"environmentId": envID, "serviceName": "contract-svc"}, false

	case "an application deployed in an environment":
		envID := seedEnv("dev", true)
		seedActiveApp(envID, "dev", "contract-app", "contract-repo-id", "contract-app", "2026.1.1")
		return map[string]string{
			"applicationName": "contract-app", "environmentId": envID, "environmentName": "dev",
			"repoId": "contract-repo-id", "version": "2026.1.1",
		}, false

	case "an environment asked for by its name":
		return only(seedProviderState(t, b, "the platform environment exists"))

	case "the deployments of an environment asked for by its name":
		return only(seedProviderState(t, b, "an application deployed in an environment"))

	case "an application asked for by its name":
		_, _ = seedProviderState(t, b, "an application running in an environment")
		return map[string]string{"applicationName": "contract-app", "environmentName": "dev"}, false

	case "a retired application asked for by its name":
		envID, depID := seedEnv("dev", true), ids.New().String()
		_, _ = q.InsertDeployment(ctx, store.InsertDeploymentParams{
			ID: depID, ApplicationName: "contract-old", EnvironmentID: &envID,
			Status: "DECOMMISSIONED", CreatedAt: now, FinishedAt: &now, Version: str("2026.1.1"),
		})
		seedSettledRequest(envID, "contract-old", depID)
		_ = q.InsertDecommission(ctx, store.InsertDecommissionParams{
			ID: ids.New().String(), ApplicationName: "contract-old", EnvironmentID: &envID,
			Actor: str("an-operator"), DecommissionedAt: now, Repositories: []byte(`["contract-old"]`),
			PurgeOutcome: "PURGED", Removed: []byte(`[{"type":"oci","repository":"contract-old","name":"qits/contract-old","versions":["2026.1.1"]}]`),
		})
		return map[string]string{"applicationName": "contract-old", "environmentName": "dev"}, false

	case "no application of that name":
		seedEnv("dev", true)
		return map[string]string{"applicationName": "contract-nobody", "environmentName": "dev"}, false

	case "an application name without its environment":
		seedActiveApp(seedEnv("dev", true), "dev", "contract-app", "contract-repo-id", "contract-app", "2026.1.1")
		seedActiveApp(seedEnv("live", false), "live", "contract-app", "contract-repo-id", "contract-app", "2026.1.1")
		return map[string]string{"applicationName": "contract-app"}, false

	case "the egress grants of one application":
		_, _ = seedProviderState(t, b, "an egress grant table with one route")
		return map[string]string{"application": "qits-edge"}, false

	case "an application running in an environment":
		envID := seedEnv("dev", true)
		seedActiveApp(envID, "dev", "contract-app", "contract-repo-id", "contract-app", "2026.1.1")
		// A retirement says when it is deleted.
		if _, err := q.InsertResource(ctx, store.InsertResourceParams{
			ID: ids.New().String(), ApplicationName: "contract-app", EnvironmentName: str("dev"), ResourceName: "db",
			ResourceType: "postgresql", DatabaseName: str("contract_app"), RoleName: str("contract_app"),
			Password: "pw", CreatedAt: now, Server: "private",
		}); err != nil {
			t.Fatal(err)
		}
		// It is running, so swarm lists its service: a retirement reads the access off its labels.
		b.runs(
			domain.LabelledService{
				Service: "dev-contract-app",
				Labels: map[string]string{
					domain.LabelEnvironment: envID,
					domain.LabelAppName:     "contract-app",
					domain.LabelExposure:    string(spec.ExposurePublic),
					domain.LabelHosts:       "contract-app",
				},
			},
		)
		return map[string]string{
			"applicationId": envID + ":contract-app", "applicationName": "contract-app", "environmentId": envID,
		}, false

	case "an application serving with a rollback version":
		envID := seedEnv("dev", true)
		oldID := ids.New().String()
		cname := "dev-contract-app"
		_, _ = q.InsertDeployment(ctx, store.InsertDeploymentParams{
			ID: oldID, ApplicationName: "contract-app", EnvironmentID: &envID, Status: "DECOMMISSIONED",
			ContainerName: &cname, CreatedAt: now.Add(-time.Hour), FinishedAt: &now, Version: str("2026.1.1"),
		})
		seedActiveApp(envID, "dev", "contract-app", "contract-repo-id", "contract-app", "2026.1.2")
		b.blobs[".config/qits/deployments.yml"] = "routes: /contract-app\nupdate_order: start-first\n"
		return map[string]string{
			"applicationId": envID + ":contract-app", "applicationName": "contract-app",
			"environmentId": envID, "version": "2026.1.1",
		}, false

	case "an application with a rollback floor":
		envID := seedEnv("dev", true)
		oldID := ids.New().String()
		cname := "dev-contract-app"
		_, _ = q.InsertDeployment(ctx, store.InsertDeploymentParams{
			ID: oldID, ApplicationName: "contract-app", EnvironmentID: &envID, Status: "DECOMMISSIONED",
			ContainerName: &cname, CreatedAt: now.Add(-time.Hour), FinishedAt: &now, Version: str("2026.1.1"),
		})
		depID, _ := seedActiveApp(envID, "dev", "contract-app", "contract-repo-id", "contract-app", "2026.1.3")
		if _, err := b.pool.Exec(ctx,
			"UPDATE pd_deployment SET rollback_floor = $2, rollback_floor_reason = $3 WHERE id = $1",
			depID, "2026.1.2", "V0045 dropped the old project ids",
		); err != nil {
			t.Fatal(err)
		}
		b.blobs[".config/qits/deployments.yml"] = "routes: /contract-app\nupdate_order: start-first\n"
		return map[string]string{
			"applicationId": envID + ":contract-app", "applicationName": "contract-app",
			"environmentId": envID, "environmentName": "dev", "version": "2026.1.1",
		}, false

	case "an application whose only deployment failed":
		envID, depID := seedEnv("dev", true), ids.New().String()
		_, _ = q.InsertDeployment(ctx, store.InsertDeploymentParams{
			ID: depID, ApplicationName: "contract-failed", EnvironmentID: &envID,
			Status: "FAILED", Detail: str("[failed]"), CreatedAt: now, FinishedAt: &now, Version: str("2026.1.1"),
		})
		seedSettledRequest(envID, "contract-failed", depID)
		return map[string]string{
			"applicationId": envID + ":contract-failed", "applicationName": "contract-failed", "environmentId": envID,
		}, false

	case "an application that was never deployed":
		envID := seedEnv("dev", true)
		// Its release is in the ledger, so its project is known (qits-5116).
		if _, err := q.UpsertOwedRelease(ctx, store.UpsertOwedReleaseParams{
			ID: ids.New().String(), EventID: ids.New().String(), ApplicationName: "contract-never", Version: "2026.1.1",
			PackageName: str("qits/contract-never"), ProjectID: seedContractProject(), RepoName: str("contract-never-repo"), AcceptedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
		return map[string]string{
			"applicationId": envID + ":contract-never", "applicationName": "contract-never",
			"environmentId": envID, "repositoryName": "contract-never-repo",
		}, false

	case "an application that was never deployed asked for by its name":
		params, _ := only(seedProviderState(t, b, "an application that was never deployed"))
		params["environmentName"] = "dev"
		return params, false

	case "an application to roll back asked for by its name":
		params, _ := only(seedProviderState(t, b, "an application serving with a rollback version"))
		params["environmentName"] = "dev"
		return params, false

	case "an application decommissioned with its artifacts purged":
		envID := seedEnv("dev", true)
		_ = q.InsertDecommission(ctx, store.InsertDecommissionParams{
			ID: ids.New().String(), ApplicationName: "contract-old", EnvironmentID: &envID,
			Actor: str("an-operator"), DecommissionedAt: now, Repositories: []byte(`["contract-old"]`),
			PurgeOutcome: "PURGED", Removed: []byte(`[{"type":"oci","repository":"contract-old","name":"qits/contract-old","versions":["2026.1.1"]}]`),
		})
		return map[string]string{
			"applicationId": envID + ":contract-old", "applicationName": "contract-old", "environmentId": envID,
		}, false

	case "an application with settings in an environment":
		envID := seedEnv("dev", true)
		_, _ = q.UpsertSetting(ctx, store.UpsertSettingParams{
			ID: ids.New().String(), ApplicationName: "contract-app", EnvironmentName: "dev",
			SettingKey: "LOG_LEVEL", Value: "info", Secret: false, UpdatedAt: now, UpdatedBy: str("an-operator"),
		})
		_, _ = q.UpsertSetting(ctx, store.UpsertSettingParams{
			ID: ids.New().String(), ApplicationName: "contract-app", EnvironmentName: "dev",
			SettingKey: "API_TOKEN", Value: "contract-secret-value", Secret: true, UpdatedAt: now, UpdatedBy: str("an-operator"),
		})
		_ = envID
		return map[string]string{"application": "contract-app", "environment": "dev", "key": "LOG_LEVEL"}, false

	case "an application whose settings changed since its deployment":
		envID := seedEnv("dev", true)
		seedActiveApp(envID, "dev", "contract-app", "contract-repo-id", "contract-app", "2026.1.1")
		b.blobs[".config/qits/deployments.yml"] = "routes: /contract-app\n"
		if _, err := b.pool.Exec(ctx, "UPDATE pd_deployment_request SET project_id = 'qits'"); err != nil {
			t.Fatal(err)
		}
		otelAttrs := "service.version=0123456789abcdef0123456789abcdef01234567,deployment.environment.name=dev,service.instance.id=dev-contract-app,qits.repository.id=contract-repo-id"
		b.docker.Put("dev-contract-app", &swarmtest.Service{Tasks: "Running", Env: []string{
			"QITS_APPLICATION=contract-app",
			"QITS_ENVIRONMENT=dev",
			"QITS_DOMAIN=wohlben.eu",
			"OTEL_SERVICE_NAME=contract-app",
			"QUARKUS_OTEL_SERVICE_NAME=contract-app",
			"OTEL_RESOURCE_ATTRIBUTES=" + otelAttrs,
			"QUARKUS_OTEL_RESOURCE_ATTRIBUTES=" + otelAttrs,
			"GREETING=hello",
			"LOG_LEVEL=info",
			"LEGACY_FLAG=on",
		}})
		_, _ = q.UpsertSetting(ctx, store.UpsertSettingParams{
			ID: ids.New().String(), ApplicationName: "contract-app", EnvironmentName: "dev",
			SettingKey: "GREETING", Value: "hello", Secret: false, UpdatedAt: now, UpdatedBy: str("an-operator"),
		})
		_, _ = q.UpsertSetting(ctx, store.UpsertSettingParams{
			ID: ids.New().String(), ApplicationName: "contract-app", EnvironmentName: "dev",
			SettingKey: "LOG_LEVEL", Value: "debug", Secret: false, UpdatedAt: now, UpdatedBy: str("an-operator"),
		})
		_, _ = q.UpsertSetting(ctx, store.UpsertSettingParams{
			ID: ids.New().String(), ApplicationName: "contract-app", EnvironmentName: "dev",
			SettingKey: "NEW_FLAG", Value: "off", Secret: false, UpdatedAt: now, UpdatedBy: str("an-operator"),
		})
		return map[string]string{"application": "contract-app", "environment": "dev"}, false

	case "an application holding a database":
		envID := seedEnv("dev", true)
		seedActiveApp(envID, "dev", "contract-db-app", "contract-repo-id", "contract-db-app", "2026.1.1")
		_, _ = q.InsertResource(ctx, store.InsertResourceParams{
			ID: ids.New().String(), ApplicationName: "contract-db-app", EnvironmentName: str("dev"),
			ResourceName: "db", ResourceType: "postgresql", DatabaseName: str("qits_contract_db_app"),
			RoleName: str("qits_contract_db_app"), Password: "secret", CreatedAt: now, Server: "private",
		})
		b.blobs[".config/qits/deployments.yml"] = "resources: postgresql:db\n"
		b.docker.Put("dev-qits-oci-postgresql-private", &swarmtest.Service{Image: "postgres:18", Tasks: "Running"})
		return map[string]string{"application": "contract-db-app", "environmentName": "dev", "resource": "db"}, false

	case "an application holding a service client":
		seedEnv("dev", true)
		_, _ = q.InsertResource(ctx, store.InsertResourceParams{
			ID: ids.New().String(), ApplicationName: "contract-idp-app", EnvironmentName: str("dev"),
			ResourceName: "idp", ResourceType: "idp-client", ClientID: str("dev-contract-idp-app"),
			Password: "secret", CreatedAt: now, Server: "private",
		})
		return map[string]string{"applicationName": "contract-idp-app", "environmentName": "dev"}, false

	case "a deployment request held for approval":
		envID := seedEnv("dev", true)
		reqID := ids.New().String()
		_, _ = q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
			ID: reqID, ApplicationName: "contract-held", Version: "2026.1.1", EnvironmentID: &envID,
			RepoID: str("contract-repo-id"), RepoName: str("contract-held"), ProjectID: seedContractProject(), QualityGate: "UNMET",
			GateDetail: str("held for manual approval on qits-rr-1"), CreatedAt: now,
			DeployHold: true, ReleaseRequestQualifiedID: str("qits-rr-1"),
		})
		b.blobs[".config/qits/deployments.yml"] = "routes: /contract-held\n"
		return map[string]string{"applicationName": "contract-held", "environmentId": envID, "id": reqID}, false

	case "a deployment request held for decline":
		envID := seedEnv("dev", true)
		reqID := ids.New().String()
		_, _ = q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
			ID: reqID, ApplicationName: "contract-decline", Version: "2026.1.1", EnvironmentID: &envID,
			RepoID: str("contract-repo-id"), RepoName: str("contract-decline"), ProjectID: seedContractProject(), QualityGate: "UNMET",
			GateDetail: str("held for manual approval on qits-rr-2"), CreatedAt: now,
			DeployHold: true, ReleaseRequestQualifiedID: str("qits-rr-2"),
		})
		return map[string]string{"applicationName": "contract-decline", "environmentId": envID, "id": reqID}, false

	case "a deployment request that deployed":
		envID := seedEnv("dev", true)
		_, reqID := seedActiveApp(envID, "dev", "contract-app", "contract-repo-id", "contract-app", "2026.1.1")
		return map[string]string{"applicationName": "contract-app", "environmentId": envID, "id": reqID}, false

	case "a project with deployment requests":
		envID := seedEnv("dev", true)
		projID := *seedContractProject()
		depID := ids.New().String()
		_, _ = q.InsertDeployment(ctx, store.InsertDeploymentParams{
			ID: depID, ApplicationName: "contract-app", EnvironmentID: &envID, Status: "ACTIVE",
			CreatedAt: now, FinishedAt: &now, Version: str("2026.1.1"),
		})
		_, _ = q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
			ID: ids.New().String(), ApplicationName: "contract-app", Version: "2026.1.1", EnvironmentID: &envID,
			RepoID: str("repo-1"), ProjectID: &projID, QualityGate: "MET", DeploymentID: &depID,
			CreatedAt: now, GateSettledAt: &now, Priority: str("HIGH"),
		})
		_, _ = q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
			ID: ids.New().String(), ApplicationName: "contract-held", Version: "2026.1.2", EnvironmentID: &envID,
			RepoID: str("repo-2"), ProjectID: &projID, QualityGate: "UNMET", GateDetail: str("held for manual approval"),
			CreatedAt: now, DeployHold: true, ReleaseRequestQualifiedID: str("qits-rr-3"),
		})
		return map[string]string{"projectId": projID}, false

	case "a project with deployment requests asked for by its slug":
		_, _ = seedProviderState(t, b, "a project with deployment requests")
		return map[string]string{"projectSlug": "contract-project"}, false

	case "a project with no deployment requests asked for by its slug":
		seedContractProject()
		return map[string]string{"projectSlug": "contract-project"}, false

	case "a release with a variant asked for by its repository name":
		return seedRelease(true), false

	case "a release with one deployment request asked for by its repository name":
		return seedRelease(false), false

	case "a release with no deployment requests asked for by its repository name":
		seedContractProject()
		return map[string]string{"projectSlug": "contract-project", "repositoryName": "no-such-repo", "version": "2026.0.0"}, false

	case "a project with no deployment requests":
		return map[string]string{"projectId": ids.New().String()}, false

	case "a release with a variant deployed":
		envID := seedEnv("dev", true)
		dep1 := ids.New().String()
		dep2 := ids.New().String()
		_, _ = q.InsertDeployment(ctx, store.InsertDeploymentParams{ID: dep1, ApplicationName: "contract-app", EnvironmentID: &envID, Status: "ACTIVE", CreatedAt: now, FinishedAt: &now, Version: str("2026.1.1")})
		_, _ = q.InsertDeployment(ctx, store.InsertDeploymentParams{ID: dep2, ApplicationName: "contract-app-private", EnvironmentID: &envID, Status: "ACTIVE", CreatedAt: now, FinishedAt: &now, Version: str("2026.1.1")})
		_, _ = q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
			ID: ids.New().String(), ApplicationName: "contract-app", Version: "2026.1.1", EnvironmentID: &envID,
			RepoID: str("repo-var"), QualityGate: "MET", DeploymentID: &dep1, CreatedAt: now, GateSettledAt: &now,
			DeclaredVariants: str("private"),
		})
		_, _ = q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
			ID: ids.New().String(), ApplicationName: "contract-app-private", Version: "2026.1.1", EnvironmentID: &envID,
			RepoID: str("repo-var"), QualityGate: "MET", DeploymentID: &dep2, CreatedAt: now, GateSettledAt: &now,
			Variant: str("private"),
		})
		return map[string]string{"applicationName": "contract-app", "environmentId": envID, "repoId": "repo-var", "version": "2026.1.1"}, false

	case "a release with no deployment requests":
		return map[string]string{"repoId": "no-such-repo", "version": "2026.0.0"}, false

	case "a release with one deployment request":
		envID := seedEnv("dev", true)
		_, reqID := seedActiveApp(envID, "dev", "contract-app", "repo-one", "contract-app", "2026.1.1")
		return map[string]string{"deploymentRequestId": reqID, "repoId": "repo-one", "version": "2026.1.1"}, false

	case "a released version of a deployable repository":
		seedEnv("dev", true)
		return map[string]string{
			"application": "contract-app", "projectId": ids.New().String(),
			"repoId": "contract-repo", "repoName": "contract-app", "version": "2026.1.1",
			"idempotencyKey": "contract-rr-1/deploy/" + ids.New().String(),
		}, false

	case "the machine gate is on":
		return map[string]string{}, true

	case "a host another application claims":
		envID := seedEnv("dev", true)
		b.runs(
			domain.LabelledService{
				Service: "dev-incumbent",
				Labels: map[string]string{
					domain.LabelEnvironment: envID,
					domain.LabelAppName:     "incumbent",
					domain.LabelExposure:    string(spec.ExposurePublic),
					domain.LabelHosts:       "taken",
				},
			},
		)
		return map[string]string{"repository": "newcomer", "declaration": "host: taken\nroutes: /newcomer\n"}, false

	case "a host no application claims":
		seedEnv("dev", true)
		return map[string]string{"repository": "newcomer", "declaration": "host: freehost\nroutes: /newcomer\n"}, false

	case "a bridged service":
		b.runs(
			domain.LabelledService{Service: "dev-bridged", Labels: map[string]string{domain.LabelPlacement: "qits-private", domain.LabelExposure: string(spec.ExposurePrivate)}},
		)
		b.docker.Service("dev-bridged").Networks = []string{"qits-net", "qits-private"}
		b.splitCheck.Run(ctx, now)
		return map[string]string{}, false

	case "a clean split":
		b.runs(
			domain.LabelledService{Service: "dev-clean", Labels: map[string]string{domain.LabelPlacement: "qits-private", domain.LabelExposure: string(spec.ExposurePrivate)}},
		)
		b.docker.Service("dev-clean").Networks = []string{"qits-private"}
		b.splitCheck.Run(ctx, now)
		return map[string]string{}, false

	case "a private service whose resolvers drift":
		b.driver.Cfg.ResolverApplications = []string{"qits-edge-overlay", "qits-edge-private"}
		b.docker.Put("dev-qits-edge-private", &swarmtest.Service{Tasks: "Running", Networks: []string{"qits-private"},
			Addresses: map[string]string{"qits-private": "10.231.0.9"}, Labels: map[string]string{domain.LabelAppName: "qits-edge-private"}})
		b.runs(
			domain.LabelledService{Service: "dev-contract-drift", Labels: map[string]string{domain.LabelAppName: "contract-drift", domain.LabelExposure: string(spec.ExposurePrivate)}},
			domain.LabelledService{Service: "dev-contract-match", Labels: map[string]string{domain.LabelAppName: "contract-match", domain.LabelExposure: string(spec.ExposurePrivate)}},
		)
		b.docker.Service("dev-contract-drift").DNS = []string{"10.231.0.5", "185.12.64.1"}
		b.docker.Service("dev-contract-match").DNS = []string{"10.231.0.9", "185.12.64.1"}
		return map[string]string{}, false

	case "services at home in Docker and at nodes-control", "a service whose move to nodes-control would replace its tasks":
		blocked := state == "a service whose move to nodes-control would replace its tasks"
		envID := seedEnv("dev", true)
		depID, _ := seedActiveApp(envID, "dev", "contract-app", "contract-repo-id", "contract-app", "2026.1.1")
		b.blobs[".config/qits/deployments.yml"] = "routes: /contract-app\n"
		label := func(app string) domain.LabelledService {
			return domain.LabelledService{Service: "dev-" + app, Labels: map[string]string{
				domain.LabelEnvironment: envID, domain.LabelAppName: app, domain.LabelApplication: envID + ":" + app}}
		}
		yes := true
		b.docker.Put("dev-contract-app", &swarmtest.Service{Image: "registry.qits.wohlben.eu/qits/contract-app:2026.1.1", DeploymentID: depID, ByHand: true,
			Tasks: "Running", Labels: label("contract-app").Labels})
		b.runs(label("contract-moved"))
		// The worker, which moves the service, does not run.
		nodes := b.docker.Control
		nodes.Set(func() {
			nodes.Comparison = &nodescontrol.Comparison{Swarm: swarmtest.SwarmID, Name: "dev-contract-app", Found: &yes, ReplacesTasks: &blocked, Changes: []nodescontrol.Change{
				{Field: "labels", Name: str("qits.platform.deployments.hosts"), Change: "changed"},
				{Field: "environment", Name: str("LOG_LEVEL"), Change: "changed", ReplacesTasks: blocked}}}
		})
		return map[string]string{"applicationId": envID + ":contract-app", "environmentId": envID}, false

	case "a service that can move to another node", "a service that can move to another node, only asked", "a service that keeps data on its node":
		envID := seedEnv("dev", true)
		depID, _ := seedActiveApp(envID, "dev", "contract-app", "contract-repo-id", "contract-app", "2026.1.1")
		b.blobs[".config/qits/deployments.yml"] = "host: contract-app\nroutes: /contract-app\nexposure: private\ningress: direct\ntls: wildcard\n"
		b.docker.Elsewhere("swarm-2", "workstation")
		runs := &swarmtest.Service{Image: "registry.qits.wohlben.eu/qits/contract-app:2026.1.1", DeploymentID: depID, Tasks: "Running", Replicas: 1,
			Labels: map[string]string{domain.LabelEnvironment: envID, domain.LabelAppName: "contract-app", domain.LabelApplication: envID + ":contract-app"}}
		if state == "a service that keeps data on its node" {
			runs.Mounts = []string{"contract-data|/data"}
		}
		b.docker.Put("dev-contract-app", runs)
		dns := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`[{"fqdn":"contract-app.qits.wohlben.eu","environment":"dev","application":"contract-app","target":"service",
				"answers":{"zone":"A 10.0.0.9","tunnel":"A 10.0.0.9","overlay":"A 10.0.0.9"}}]`))
		}))
		t.Cleanup(dns.Close)
		b.engine.DNS = &peers.DNSClient{BaseURL: dns.URL, Tokens: staticToken("tok")}
		// The worker, which moves the service, does not run.
		return map[string]string{"applicationId": envID + ":contract-app", "node": "workstation"}, false

	case "a service that can move to another node asked for by its name",
		"a service that can move to another node, only asked, asked for by its name",
		"a service that keeps data on its node asked for by its name":
		byID := strings.TrimSuffix(strings.TrimSuffix(state, " asked for by its name"), ",")
		params, _ := only(seedProviderState(t, b, byID))
		params["applicationName"], params["environmentName"] = "contract-app", "dev"
		return params, false

	case "services that were moved":
		for i, m := range []struct{ app, step, result, reason string }{
			{"contract-moved", "done", "moved", ""},
			{"contract-failed", "done", "failed", "contract-failed did not answer on workstation: it answered 502"},
			{"contract-app", "testing", "", ""},
		} {
			at := now.Add(time.Duration(i-3) * time.Minute)
			move := store.InsertMoveParams{ID: ids.New().String(), ApplicationName: m.app, EnvironmentID: "env", EnvironmentName: "dev", Service: "dev-" + m.app,
				Node: "node-2", FromNode: "n1", ToNode: "workstation", Step: m.step, StepSince: at, CreatedAt: at, CreatedBy: "an-operator",
				Kind: "service", FromKind: "node", ToKind: "node"}
			if err := q.InsertMove(ctx, move); err != nil {
				t.Fatal(err)
			}
			var err error
			if m.result == "" { // its node does not answer now
				_, err = b.pool.Exec(ctx, `UPDATE pd_move SET silent_since = $2 WHERE id = $1`, move.ID, at)
			} else {
				_, err = b.pool.Exec(ctx, `UPDATE pd_move SET result = $2, reason = $3 WHERE id = $1`, move.ID, m.result, m.reason)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		return map[string]string{}, false

	case "an egress grant table with one route":
		envID := seedEnv("dev", true)
		seedActiveApp(envID, "dev", "qits-edge", "repo-edge", "qits-edge", "2026.1.1")
		_ = q.UpsertEgressDeclaration(ctx, store.UpsertEgressDeclarationParams{
			ID: "qits-edge@2026.1.1", ApplicationName: "qits-edge", Version: "2026.1.1",
			Routes: []byte(`[{"name":"hetzner","target":"https://api.hetzner.cloud","secret":"HETZNER_DNS","inject":"bearer","methods":["DELETE","GET","POST","PUT"]}]`),
			ReadAt: now,
		})
		return map[string]string{}, false

	case "an egress grant table with a project route":
		return map[string]string{"projectId": ids.New().String()}, false

	case "an empty egress grant table":
		return map[string]string{}, false

	case "an application with declared endpoints":
		envID := seedEnv("dev", true)
		for _, ep := range []store.UpsertEndpointParams{
			{Kind: "https", Target: "/join", Cookies: []string{"state"}, Deployed: true},
			{Kind: "port", Target: "27812/udp", Cookies: []string{}, Refused: str("27812/udp is already published by the service dev-another-app, and a port has one service")},
		} {
			ep.ID, ep.EnvironmentID, ep.ProjectSlug, ep.ApplicationName, ep.DeclaredAt, ep.Access = ids.New().String(), envID, "contract", "contract-app", now, "open"
			if err := q.UpsertEndpoint(ctx, ep); err != nil {
				t.Fatal(err)
			}
		}
		if err := q.UpsertEndpointDeclaration(ctx, store.UpsertEndpointDeclarationParams{
			ApplicationName: "contract-other", Version: "2026.1.1", Endpoints: []byte("[]"), ReadAt: now,
			Refused: str(".config/qits/endpoints.yml of contract-other@2026.1.1: missing required `version: 1`"),
		}); err != nil {
			t.Fatal(err)
		}
		return map[string]string{}, false

	case "a public ingress with a path that is down": // beside one with traffic, a refused one, an undeclared one and one that two services claim
		envID := seedEnv("dev", true)
		for _, target := range []string{"/closed", "/down", "/join"} {
			id := ids.New().String()
			var refused *string
			if target == "/closed" {
				refused = str("public cookies over the limit: with /closed the old public host and the new ones would have 32 cookie names together, at most 31")
			}
			if err := q.UpsertEndpoint(ctx, store.UpsertEndpointParams{ID: id, EnvironmentID: envID, ProjectSlug: "contract", ApplicationName: "contract-app",
				Kind: "https", Target: target, Cookies: []string{}, Deployed: true, DeclaredAt: now, Access: "open", Refused: refused}); err != nil {
				t.Fatal(err)
			}
		}
		clock, requests := now, 0
		b.edge.SetClock(func() time.Time { return clock })
		b.edge.Running = func(context.Context) (string, bool, error) { return "contract.public.wohlben.eu", true, nil }
		b.edge.SetAsk(func(context.Context, string) ([]byte, error) {
			requests += 12
			at := clock.Format(time.RFC3339)
			path := func(path string, live bool, more string) string {
				return fmt.Sprintf(`{"host":"contract.public.wohlben.eu","path":%q,"principal":"application:contract-app","live":%v%s}`, path, live, more)
			}
			traffic := fmt.Sprintf(`,"liveSince":%q,"requests":%d,"lastRequestAt":%q`, at, requests, at)
			return fmt.Appendf(nil, `{"startedAt":%q,"paths":[%s,%s,%s],"conflicts":[{"host":"contract.public.wohlben.eu","path":"/join",`+
				`"holder":"application:contract-app","claimant":"application:contract-other","since":%q}]}`, now.Format(time.RFC3339),
				path("/down", false, ""), path("/join", true, traffic), path("/old", true, traffic), now.Format(time.RFC3339)), nil
		})
		b.edge.Poll(ctx)
		clock = clock.Add(30 * time.Second)
		b.edge.Poll(ctx)
		return map[string]string{}, false

	case "a public ingress with a path that opens on demand": // which is closed
		envID := seedEnv("dev", true)
		if err := q.UpsertEndpoint(ctx, store.UpsertEndpointParams{ID: ids.New().String(), EnvironmentID: envID, ProjectSlug: "contract", ApplicationName: "contract-app",
			Kind: "https", Target: "/connect", Cookies: []string{}, Deployed: true, DeclaredAt: now, Access: "key", Issuer: true, OnDemand: true}); err != nil {
			t.Fatal(err)
		}
		b.edge.SetClock(func() time.Time { return now })
		b.edge.Running = func(context.Context) (string, bool, error) { return "contract.public.wohlben.eu", true, nil }
		b.edge.SetAsk(func(context.Context, string) ([]byte, error) {
			return fmt.Appendf(nil, `{"startedAt":%q,"paths":[],"conflicts":[]}`, now.Format(time.RFC3339)), nil
		})
		b.edge.Poll(ctx)
		return map[string]string{}, false

	case "a deployed application with backup declarations":
		envID := seedEnv("platform", true)
		depID := ids.New().String()
		if _, err := b.pool.Exec(ctx, `INSERT INTO pd_deployment (id, application_name, environment_id, commit_sha, status, created_at, version)
			VALUES ($1, 'qits-contract', $2, 'sha-backup-1', 'ACTIVE', $3, '2026.1.1')`, depID, envID, now); err != nil {
			t.Fatal(err)
		}
		if _, err := b.pool.Exec(ctx, `INSERT INTO pd_prepared_spec (deployment_id, commit_sha, spec, stored_at)
			VALUES ($1, 'sha-backup-1', $2, $3)`, depID,
			`{"Declared":true,"Resources":[{"Type":"postgresql","Name":"db","Database":"qits_contract"}],"Volumes":[{"Scope":"private","Name":"data","Target":"/data"}]}`, now); err != nil {
			t.Fatal(err)
		}
		if _, err := b.pool.Exec(ctx, `INSERT INTO pd_deployment_request (id, application_name, version, environment_id, repo_id, repo_name, project_id, quality_gate, deployment_id, created_at, commit_sha)
			VALUES ($1, 'qits-contract', '2026.1.1', $2, 'repo-contract', 'qits-contract-service', 'qits', 'PASSED', $3, $4, 'sha-backup-1')`,
			ids.New().String(), envID, depID, now); err != nil {
			t.Fatal(err)
		}
		if _, err := b.pool.Exec(ctx, `INSERT INTO pd_resource (id, application_name, environment_name, resource_name, resource_type, database_name, role_name, password, created_at, server)
			VALUES ($1, 'qits-contract', 'platform', 'db', 'postgresql', 'qits_contract', 'qits_contract', 'pw', $2, 'private')`,
			ids.New().String(), now); err != nil {
			t.Fatal(err)
		}
		b.blobs["/githost/api/projects/qits/repositories"] = `{"repositories":[{"id":"repo-contract","name":"qits-contract-service","component":"qits-contract"}]}`
		b.blobs["/qits/qits-contract-service/blob/sha-backup-1/.config/qits/backup.yml"] = "copies: { daily: 7, weekly: 4 }\ndatabases: true\nfiles:\n  data: { copies: { daily: 7, monthly: 12 } }\n"
		b.blobs["/qits/qits-contract-service/blob/sha-backup-1/docs/entities.json"] = `{"formatVersion":3,"entities":[{"table":"ephemeral_log","backedUp":false,"backupExcludedReason":"ephemeral logs"}]}`
		return map[string]string{"grantId": contractBackupGrantID}, false
	}

	t.Fatalf("unknown provider state %q", state)
	return nil, false
}
