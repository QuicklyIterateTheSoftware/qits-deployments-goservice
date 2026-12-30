// Command qits-deployments-goservice is qits-deployments in Go (epic qits-4273).
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"go.opentelemetry.io/otel"

	"qits.wohlben.eu/qits-deployments-goservice/docs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/api"
	"qits.wohlben.eu/qits-deployments-goservice/internal/apidocs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/backups"
	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/certificate"
	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/config"
	"qits.wohlben.eu/qits-deployments-goservice/internal/dbdrops"
	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/egress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/feed"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/hostclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/ingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/names"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicedge"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicmgmt"
	"qits.wohlben.eu/qits-deployments-goservice/internal/reads"
	"qits.wohlben.eu/qits-deployments-goservice/internal/repositorynames"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
	"qits.wohlben.eu/qits-deployments-goservice/internal/splitcheck"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/health"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-integrations-golib/telemetry"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	"qits.wohlben.eu/qits-integrations-golib/tlsserve"
	"qits.wohlben.eu/qits-integrations-golib/toggles"
	"qits.wohlben.eu/qits-integrations-golib/trust"
)

// Publisher names this service on every event it publishes.
const Publisher = "qits-deployments-goservice"

// Seams for tests; the values are what the service runs with.
var (
	// databaseServer is where an environment's Postgres listens; nil is its wire alias.
	databaseServer func(envName string) (host string, port uint16)
)

// selfService is the name of the service that this process runs as.
func selfService(environment string) string {
	return domain.WireAlias(environment, cmp.Or(strings.TrimSpace(os.Getenv(domain.EnvApplication)), "qits-deployments-goservice"))
}

func main() { os.Exit(start(nil)) }

// start runs the service until SIGINT or SIGTERM and returns its exit code.
// listening, when set, is told the bound addresses.
func start(listening func(plain, secure net.Addr)) int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	stopHangups := ignoreHangups(slog.Default())
	err := run(ctx, listening)
	stopHangups()
	stop()
	if err != nil {
		slog.Error("qits-deployments-goservice stopped", "error", err)
		return 1
	}
	return 0
}

func ignoreHangups(log *slog.Logger) func() {
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range hup {
			log.Warn("ignored a SIGHUP: only SIGINT and SIGTERM stop this service")
		}
	}()
	return func() {
		signal.Stop(hup)
		close(hup)
		<-done
	}
}

func run(ctx context.Context, listening func(plain, secure net.Addr)) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	tokens, err := auth.FromEnv()
	if err != nil {
		return err
	}
	certHolder, err := certificateFromEnv(cfg, tokens)
	if err != nil {
		return err
	}
	shutdown, err := telemetry.Setup(ctx, telemetry.Options{Tokens: tokens})
	switch {
	case errors.Is(err, telemetry.ErrNoEndpoint):
		shutdown = func(context.Context) error { return nil }
	case err != nil:
		return err
	}
	defer shutdown(context.Background())
	log := telemetry.Logger("qits-deployments-goservice")
	slog.SetDefault(log)

	pool, err := db.OpenFromEnv(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	pool.Patience = cfg.DBRetryDeadline
	pgServer := &resources.PgServer{
		User: cfg.PostgresAdminUser, Password: cfg.PostgresAdminPass, Address: databaseServer, Log: log,
	}
	if err := signInAsAdmin(ctx, pgServer, cfg.Environment, cfg.DBRetryDeadline); err != nil {
		return err
	}
	if _, err := db.Migrate(ctx, pool, migrations.FS, db.MigrateOptions{}); err != nil {
		return err
	}

	esCfg, err := db.ConfigFromPrefix("QITS_RESOURCE_EVENTSTREAM")
	if err != nil {
		return err
	}
	esdb, err := db.Open(ctx, esCfg)
	if err != nil {
		return err
	}
	defer esdb.Close()
	esdb.Patience = cfg.DBRetryDeadline
	if _, err := db.Migrate(ctx, esdb, eventstream.Migrations, db.MigrateOptions{}); err != nil {
		return err
	}

	// Swarm driver.
	swarmCfg := swarm.DefaultConfig()
	swarmCfg.Self = selfService(cfg.Environment)
	swarmCfg.PlatformDomain = cfg.Domain
	swarmCfg.PostgresAdminPass = cfg.PostgresAdminPass
	swarmCfg.Log = telemetry.Logger("swarm")
	driver := swarm.NewDriver(swarmCfg)
	// Before anything can write a service. Without this table it is not known who may, so it is needed to start.
	serviceHomes, err := homes.Load(ctx, pool)
	if err != nil {
		return err
	}
	_, pullUser, pullPassword := idpPair(cfg)
	// Of its own, so that no other client is without a token when no new one is to be had.
	nodesTokens, err := auth.FromEnv()
	if err != nil {
		return err
	}
	driver.UseNodes(&swarm.NodesHome{
		NewToken: func(ctx context.Context) error {
			nodesTokens.Invalidate()
			_, err := nodesTokens.Token(ctx)
			return err
		},
		Homes: serviceHomes, Client: nodescontrol.New(cfg.NodesURL, cfg.NodesAlias, nodesTokens), Swarm: cfg.NodesSwarm,
		Username: pullUser, Password: nodescontrol.Secret(pullPassword),
		// Both are needed while a copy is removed: the homes are stored in the one, and the other removes it.
		KeepCopies: []string{resources.PrivatePostgresApp, "nodes-control"},
	})

	// Peer HTTP clients.
	httpClient := httpx.NewClient(nil)
	if host, err := domain.RegistryHost(cfg.Domain); err == nil {
		driver.Registry = &swarm.Registry{BaseURL: "https://" + host, HTTP: httpClient, Username: pullUser, Password: nodescontrol.Secret(pullPassword)}
	}
	githostClient := &peers.GitHostClient{
		BaseURL: cfg.GithostURL, Environment: cfg.Environment, Tokens: tokens, HTTP: httpClient, Log: log,
	}
	artifactsClient := &peers.ArtifactsClient{BaseURL: cfg.ArtifactsURL, Tokens: tokens, HTTP: httpClient}
	egressClient := &peers.EgressClient{BaseURL: cfg.EgressURL, Tokens: tokens, HTTP: httpClient}
	certsClient := &peers.CertificatesClient{PublicCertURL: cfg.CertificatesURL, Tokens: tokens, HTTP: httpClient}
	projectsClient := &peers.ProjectsClient{BaseURL: cfg.ProjectsURL, Tokens: tokens, HTTP: httpClient}
	releaseClient := &peers.ReleaseClient{BaseURL: cfg.ReleaseURL, Tokens: tokens, HTTP: httpClient}
	toggleValues, err := toggleReader(cfg, tokens)
	if err != nil {
		log.Warn("no toggle can be read, so a deployment that waits for one stays held", "error", err)
	}
	idpBaseURL, idpClientID, idpClientSecret := idpPair(cfg)
	idpClient := &peers.IdpServiceClient{
		BaseURL:      idpBaseURL + "/api/service-clients",
		ClientID:     idpClientID,
		ClientSecret: idpClientSecret,
		Environment:  cfg.Environment,
		HTTP:         httpClient,
		Log:          log,
	}

	// Domain services.
	announcer := bus.NewAnnouncer(nil)
	topoSvc := &topology.Service{Pool: pool, Driver: driver, Log: log}
	settingsSvc := &settings.Service{Pool: pool}
	readsSvc := &reads.Service{Pool: pool}
	hostChecker := &hostclaims.Checker{Pool: pool, Reader: driver, Log: log}
	splitChecker := &splitcheck.Checker{
		Driver: swarm.InReach{Driver: driver}, FlatNetwork: swarmCfg.FlatNetwork, PrivateNetwork: swarmCfg.PrivateNetwork,
		Every: 10 * time.Minute, Log: log,
	}
	resProv := &resources.Provisioner{
		Pool: pool, Pg: pgServer, Idp: idpClient, PlatformDomain: cfg.Domain,
		OwnClientID:   idpClientID,
		AdminPassword: cfg.PostgresAdminPass, Log: log,
	}
	dbDropsSvc := &dbdrops.Service{
		Pool: pool, Server: pgServer, Log: log,
		DropHold: cfg.DatabaseDropHold,
	}
	egressSvc := &egress.Service{
		Pool: pool, GitHost: githostClient, Projects: projectsClient, Egress: egressClient, Log: log,
	}
	endpointsSvc := &endpoints.Service{Pool: pool, GitHost: githostClient, Published: driver.PublishedPorts, Domain: cfg.Domain, Log: log}
	workloadCert := &trust.Workload{URL: trust.WorkloadURL(), Tokens: tokens}
	publicIngress := &publicingress.Service{
		Pool: pool, Served: endpointsSvc.Served, Domain: cfg.Domain, Driver: driver,
		Artifacts:    artifactsClient,
		Mgmt:         &publicmgmt.Client{Certificate: workloadCert.GetClientCertificate},
		TrustAnchors: func() string { return os.Getenv(domain.EnvTrustAnchors) },
		Log:          log,
	}
	publicEdge := &publicedge.Service{
		Declared: endpointsSvc.PlatformPaths, Running: publicIngress.Running, Domain: cfg.Domain,
		Certificate: workloadCert,
		Log:         telemetry.Logger("public-edge"),
	}
	endpointsSvc.Live = publicEdge.Live
	if err := publicEdge.RegisterGauges(otel.Meter("qits-deployments-goservice/publicedge")); err != nil {
		log.Warn("no alarm for the public paths: their gauges could not be registered", "error", err)
	}
	certMgr := &certs.Manager{
		Pool: pool, Client: certsClient, Driver: driver, PlatformDomain: cfg.Domain,
		CertificatesApp: strings.TrimSpace(os.Getenv("QITS_DEPLOYMENTS_CERTIFICATES_APPLICATION")),
		Log:             log,
	}
	publicIngress.Certs = certMgr
	certMgr.OnPublicIngressCertIssued = publicIngress.CheckPublicEndpoint

	engine := deploy.NewEngine(&deploy.Engine{
		Pool: pool, Driver: driver,
		Topology: topoSvc, Settings: settingsSvc, HostClaims: hostChecker, SplitCheck: splitChecker,
		Resources: resProv, DBDrops: dbDropsSvc, Egress: egressSvc, Endpoints: endpointsSvc, PublicIngress: publicIngress,
		Certs: certMgr, Announcer: announcer, GitHost: githostClient, Artifacts: artifactsClient,
		Projects: projectsClient, Release: releaseClient, Toggles: toggleValues, DNS: &peers.DNSClient{BaseURL: cfg.DNSURL, Tokens: tokens, HTTP: httpClient}, PlatformDomain: cfg.Domain, NodesControl: cfg.NodesControl(),
		AskPublicStatus: publicEdge.AskAtAddress,
		ImageRepository: cfg.ImageRepository, PullRetryDelays: cfg.PullRetryDelays, ObserveEvery: cfg.ObserveInterval,
		OwedSweepEvery: cfg.OwedSweepInterval, HoldSweepEvery: cfg.HoldSweepInterval,
		DropSweepEvery: cfg.DatabaseDropSweepInterval, CrashCheckEvery: 20 * time.Second, NodesCheckEvery: 10 * time.Second, Log: log,
	})
	if err := engine.RegisterGauges(otel.Meter("qits-deployments-goservice/deploy")); err != nil {
		log.Warn("no alarm for stuck verdicts: their gauge could not be registered", "error", err)
	}
	readsSvc.Projects = engine.ProjectDirectory
	repositoryNames := &repositorynames.Service{Pool: pool, GitHost: githostClient, Log: telemetry.Logger("repository-names")}
	githostClient.NameOf = repositoryNames.NameOf
	backupsSvc := &backups.Service{
		Pool:        pool,
		GitHost:     githostClient,
		Projects:    engine.ProjectDirectory,
		NodesOf:     driver.NodesOf,
		Pg:          pgServer,
		Environment: cfg.Environment,
		Log:         telemetry.Logger("backups"),
	}

	// Wire cross-service rollout callbacks.
	settingsSvc.Driver = engine
	settingsSvc.OnEgressSecret = egressSvc.NotifySettingChanged
	egressSvc.QueueRedeploy = engine.QueueRedeployLive
	publicIngress.QueueRedeploy = engine.QueueRedeployLive
	certMgr.QueueRedeploy = engine.QueueRedeployLive

	// Build eventstream bus with TLS cert listener + 5 durable listeners.
	listeners := bus.Subscribers(pool, engine, repositoryNames, certMgr, engine.AutoResolve, telemetry.Logger("subscribers"))
	if certHolder != nil {
		listeners = append(listeners, certificate.Listener(certHolder))
	}
	eventBus, err := eventstream.New(eventstream.Options{
		Tokens:        tokens,
		Client:        httpx.NewClient(nil),
		DB:            esdb,
		Causation:     func(ctx context.Context) string { return httpx.From(ctx).CausationID },
		WithCausation: httpx.WithCausation,
		OnBehalfOf:    func(ctx context.Context) string { return httpx.From(ctx).OnBehalfOf },
		Logger:        telemetry.Logger("eventstream"),
		Publisher:     Publisher,
		Listeners:     listeners,
	})
	if err != nil {
		return err
	}
	announcer.Bus = eventBus
	go eventBus.Run(ctx)
	engine.Run(ctx)
	go publicIngress.KeepTarget(ctx, time.Minute)
	go publicEdge.Run(ctx)
	go repositoryNames.Run(ctx, repositorynames.CompareEvery)
	go backupsSvc.RunSweep(ctx, 10*time.Minute)

	var probes health.Registry
	probes.AddReadiness("database", pool.Ping)
	probes.AddReadiness("eventstream database", esdb.Ping)
	if certHolder != nil {
		probes.AddReadiness("public-certificate", func(context.Context) error {
			if !certHolder.Ready() {
				return errors.New("no public certificate yet")
			}
			return nil
		})
	}

	validator := auth.NewValidator()
	apiHandlers := &api.Handlers{
		Validator:    validator,
		Topology:     topoSvc,
		Settings:     settingsSvc,
		Reads:        readsSvc,
		HostChecker:  hostChecker,
		SplitChecker: splitChecker,
		Deploy:       engine,
		Egress:       egressSvc,
		Endpoints:    endpointsSvc,
		Driver:       driver,
		Names:        &names.Deployed{Pool: pool, Projects: engine.ProjectDirectory, Domain: cfg.Domain, NodesControl: cfg.NodesControl()},
		PublicNames:  publicIngress,
		PublicEdge:   publicEdge,
		Backups:      backupsSvc,
		Live:         feed.New(ctx, pool, engine.ProjectSlugs.SlugOf, log),
		ReadPatience: api.ReadPatience{Deadline: cfg.DBRetryDeadline},
		Log:          log,
	}
	nativeAPI, _ := apiHandlers.RouteSet()

	handler := ingress.Wrap(newMux(&probes, nativeAPI), ingressOptions(cfg, certHolder, validator, tokens, log))

	plain, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return err
	}
	opts := tlsserve.Options{
		PlainListener: plain,
		Log:           log,
		Linger:        30 * time.Second,
		ShutdownDelay: -1,
	}
	var secure net.Addr
	if certHolder != nil {
		tl, err := net.Listen("tcp", cfg.TLSAddr)
		if err != nil {
			plain.Close()
			return err
		}
		opts.Source, opts.TLSListener, secure = certHolder, tl, tl.Addr()
	}
	log.Info("qits-deployments-goservice listening",
		"addr", plain.Addr().String(),
		"tls", secure != nil,
		"gate", certHolder != nil && cfg.Ingress.Gate)
	if listening != nil {
		listening(plain.Addr(), secure)
	}
	err = tlsserve.Serve(ctx, handler, opts)
	if ctx.Err() != nil {
		engine.WaitStopped(10 * time.Second)
	}
	return err
}

// signInAsAdmin keeps a version from starting that cannot sign in to the database server as the admin
// (qits-5766). It could deploy no application with a database, so not its own repair either. It ends before it
// changes or deploys anything, and Swarm rolls it back. A server that is away is waited for as long as the
// service's own database is. Without an admin password there is nothing to check.
func signInAsAdmin(ctx context.Context, server *resources.PgServer, environment string, patience time.Duration) error {
	if !server.Configured() {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, max(patience, time.Second))
	defer cancel()
	var before error
	for {
		err := server.SignIn(ctx, environment)
		if err == nil {
			return nil
		}
		if before != nil && ctx.Err() != nil {
			err = before // the last try knows only that its time was up
		}
		before = err
		if domain.IsNotReached(err) {
			select {
			case <-ctx.Done():
			case <-time.After(250 * time.Millisecond):
				continue
			}
		}
		return fmt.Errorf("this version cannot sign in to the database server as its admin, so it could deploy no application with a database: %w", err)
	}
}

// toggleReader reads the toggles that held deployments wait for. It keeps no answer: each read has to
// see the value of now. Without qits-toggles' address the service runs all the same.
func toggleReader(cfg config.Config, tokens toggles.TokenSource) (deploy.ToggleReader, error) {
	if cfg.TogglesURL == "" {
		return nil, errors.New("neither QITS_DEPLOYMENTS_TOGGLES_URL nor QITS_DOMAIN is set")
	}
	client, err := toggles.New(toggles.Options{
		URL: cfg.TogglesURL, Tokens: tokens, HTTP: httpx.NewClient(nil), CacheFor: -1, AllowedHosts: []string{cfg.TogglesURL},
	})
	if err != nil {
		return nil, err
	}
	return &peers.Toggles{Client: client}, nil
}

// idpPair is the idp's service-clients base (QITS_RESOURCE_IDP_URL, else the platform domain's idp)
// and this service's own client pair.
func idpPair(cfg config.Config) (baseURL, clientID, clientSecret string) {
	baseURL = strings.TrimRight(strings.TrimSpace(os.Getenv("QITS_RESOURCE_IDP_URL")), "/")
	if baseURL == "" && cfg.Domain != "" {
		baseURL = "https://idp.qits." + cfg.Domain + "/idp"
	}
	return baseURL, strings.TrimSpace(os.Getenv("QITS_RESOURCE_IDP_CLIENT_ID")),
		strings.TrimSpace(os.Getenv("QITS_RESOURCE_IDP_CLIENT_SECRET"))
}

// newMux serves the health probes under /deployments/q/health, the API document and swagger-ui under
// /deployments/q, and everything else on the native API.
func newMux(probes *health.Registry, nativeAPI http.Handler) *http.ServeMux {
	healthMux := http.NewServeMux()
	probes.Register(healthMux)

	mux := http.NewServeMux()
	mux.Handle("/deployments/q/health", http.StripPrefix("/deployments", healthMux))
	mux.Handle("/deployments/q/health/", http.StripPrefix("/deployments", healthMux))
	apidocs.Register(mux, "/deployments/q", "/deployments/q", docs.OpenAPI)
	mux.Handle("/", nativeAPI)
	return mux
}

func certificateFromEnv(cfg config.Config, tokens tlscert.TokenSource) (*tlscert.Holder, error) {
	if !cfg.Ingress.TLS {
		return nil, nil
	}
	return certificate.FromEnv(tlscert.Options{Tokens: tokens})
}

func ingressOptions(cfg config.Config, certHolder *tlscert.Holder, validator *auth.Validator,
	tokens *auth.ClientCredentials, log *slog.Logger) ingress.Options {
	if certHolder == nil {
		return ingress.Options{}
	}
	o := ingress.Options{CORS: cfg.Ingress.CORS, Domain: cfg.Domain}
	if cfg.Ingress.Gate {
		o.Gate = &auth.Normalizer{Validator: validator, Client: tokens, Domain: cfg.Domain, Log: log}
		o.Sessions = &auth.SessionGate{Client: tokens, Domain: cfg.Domain, Log: log}
	}
	return o
}
