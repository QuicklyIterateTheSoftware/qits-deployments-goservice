// Command qits-deployments-goservice is qits-deployments in Go (epic qits-4273).
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/docs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/api"
	"qits.wohlben.eu/qits-deployments-goservice/internal/apidocs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/certificate"
	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/config"
	"qits.wohlben.eu/qits-deployments-goservice/internal/dbmoves"
	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/egress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/hostclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/ingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/lock"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/proxy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/reads"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
	"qits.wohlben.eu/qits-deployments-goservice/internal/splitcheck"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/toggle"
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
)

// Publisher names this service on every event it publishes.
const Publisher = "qits-deployments-goservice"

func main() { os.Exit(start()) }

func start() int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	stopHangups := ignoreHangups(slog.Default())
	err := run(ctx, nil)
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

	// Write private registry Docker credentials before spawning any docker children.
	credFile := swarm.CredentialFile{Dir: swarm.DefaultCredentialDir}
	if err := credFile.WriteFromEnv(); err != nil {
		log.Warn("could not write docker registry credentials file", "error", err)
	}

	pool, err := db.OpenFromEnv(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	pool.Patience = cfg.DBRetryDeadline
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

	var toggleReader toggle.Reader = &toggle.Static{}
	if cfg.TogglesEnabled && cfg.TogglesURL != "" {
		tc, err := toggles.New(toggles.Options{
			URL:        cfg.TogglesURL,
			Tokens:     tokens,
			HTTP:       httpx.NewClient(nil),
			OnBehalfOf: func(ctx context.Context) string { return httpx.From(ctx).OnBehalfOf },
			CacheFor:   -1,
			Logger:     telemetry.Logger("toggles"),
		})
		if err != nil {
			return err
		}
		toggleReader = toggle.NewFromClient(tc, cfg.TogglesPollEvery, telemetry.Logger("toggles"))
	}

	execLock := &lock.ExecutionLock{Pool: pool, Log: log}

	// Swarm driver.
	swarmCfg := swarm.DefaultConfig()
	swarmCfg.Binary = cfg.ContainerRuntime
	swarmCfg.RegistryAuth = cfg.RegistryAuth
	swarmCfg.PlatformDomain = cfg.Domain
	swarmCfg.PostgresAdminPass = cfg.PostgresAdminPass
	swarmCfg.Credentials = credFile
	swarmCfg.Log = telemetry.Logger("swarm")
	driver := swarm.NewDriver(swarmCfg, nil)

	// Peer HTTP clients.
	httpClient := httpx.NewClient(nil)
	githostClient := &peers.GitHostClient{
		BaseURL: cfg.GithostURL, Environment: cfg.Environment, Tokens: tokens, HTTP: httpClient, Log: log,
	}
	artifactsClient := &peers.ArtifactsClient{BaseURL: cfg.ArtifactsURL, Tokens: tokens, HTTP: httpClient}
	egressClient := &peers.EgressClient{BaseURL: cfg.EgressURL, Tokens: tokens, HTTP: httpClient}
	certsClient := &peers.CertificatesClient{PublicCertURL: cfg.CertificatesURL, Tokens: tokens, HTTP: httpClient}
	projectsClient := &peers.ProjectsClient{BaseURL: cfg.ProjectsURL, Tokens: tokens, HTTP: httpClient}
	releaseClient := &peers.ReleaseClient{BaseURL: cfg.ReleaseURL, Tokens: tokens, HTTP: httpClient}
	idpClient := &peers.IdpServiceClient{
		BaseURL:      "https://idp.qits." + cfg.Domain + "/idp/api/service-clients",
		ClientID:     strings.TrimSpace(os.Getenv("QITS_RESOURCE_IDP_CLIENT_ID")),
		ClientSecret: strings.TrimSpace(os.Getenv("QITS_RESOURCE_IDP_CLIENT_SECRET")),
		Environment:  cfg.Environment,
		HTTP:         httpClient,
		Log:          log,
	}

	// Domain services.
	announcer := bus.NewAnnouncer(nil)
	topoSvc := &topology.Service{Pool: pool, Driver: driver, Announcer: announcer, Log: log}
	settingsSvc := &settings.Service{Pool: pool}
	readsSvc := &reads.Service{Pool: pool}
	hostChecker := &hostclaims.Checker{Pool: pool, Reader: driver, Log: log}
	splitChecker := &splitcheck.Checker{
		Driver: driver, FlatNetwork: swarmCfg.FlatNetwork, PrivateNetwork: swarmCfg.PrivateNetwork,
		Every: 10 * time.Minute, Log: log,
	}
	pgAdmin := &resources.ContainerPgAdmin{
		Driver: driver, AdminUser: cfg.PostgresAdminUser, AdminPassword: cfg.PostgresAdminPass,
		FlatNetwork: swarmCfg.FlatNetwork, PrivateNetwork: swarmCfg.PrivateNetwork,
	}
	resProv := &resources.Provisioner{
		Pool: pool, Pg: pgAdmin, Idp: idpClient, PlatformDomain: cfg.Domain,
		OwnClientID: strings.TrimSpace(os.Getenv("QITS_RESOURCE_IDP_CLIENT_ID")),
		AdminPassword: cfg.PostgresAdminPass, Log: log,
	}
	dbMovesSvc := &dbmoves.Service{
		Pool: pool, Driver: driver, GitHost: githostClient,
		AdminUser: cfg.PostgresAdminUser, AdminPassword: cfg.PostgresAdminPass,
		FlatNetwork: swarmCfg.FlatNetwork, PrivateNetwork: swarmCfg.PrivateNetwork,
		Stream: true, Log: log,
	}
	egressSvc := &egress.Service{
		Pool: pool, GitHost: githostClient, Projects: projectsClient, Egress: egressClient, Log: log,
	}
	publicSvc := &publicclaims.Service{
		Pool: pool, GitHost: githostClient, Driver: driver,
		TrustAnchors: func() string { return os.Getenv(domain.EnvTrustAnchors) },
		Log:          log,
	}
	certMgr := &certs.Manager{
		Pool: pool, Client: certsClient, Driver: driver, PlatformDomain: cfg.Domain,
		CertificatesApp: strings.TrimSpace(os.Getenv("QITS_DEPLOYMENTS_CERTIFICATES_APPLICATION")),
		Log:             log,
	}

	engine := deploy.NewEngine(&deploy.Engine{
		Pool: pool, Driver: driver, Toggle: toggleReader, Lock: execLock,
		Topology: topoSvc, Settings: settingsSvc, HostClaims: hostChecker, SplitCheck: splitChecker,
		Resources: resProv, DBMoves: dbMovesSvc, Egress: egressSvc, PublicClaims: publicSvc,
		Certs: certMgr, Announcer: announcer, GitHost: githostClient, Artifacts: artifactsClient,
		Projects: projectsClient, Release: releaseClient, PlatformDomain: cfg.Domain,
		ImageRepository: cfg.ImageRepository, ObserveEvery: cfg.ObserveInterval,
		OwedSweepEvery: cfg.OwedSweepInterval, HoldSweepEvery: cfg.HoldSweepInterval, Log: log,
	})

	// Wire cross-service rollout callbacks.
	settingsSvc.Driver = engine
	settingsSvc.OnEgressSecret = egressSvc.NotifySettingChanged
	egressSvc.QueueRedeploy = engine.QueueRedeployLive
	publicSvc.QueueRedeploy = engine.QueueRedeployLive
	certMgr.QueueRedeploy = engine.QueueRedeployLive
	dbMovesSvc.EnqueueMove = engine.Enqueue
	dbMovesSvc.RedeployLive = func(rctx context.Context, app, envID string) error {
		_, err := engine.Redeploy(rctx, domain.ApplicationKeyOf(&envID, app))
		return err
	}

	// Build eventstream bus with TLS cert listener + 3 toggle-gated durable listeners.
	listeners := bus.Subscribers(pool, toggleReader, engine, certMgr, telemetry.Logger("subscribers"))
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

	legacyProxy, err := proxy.NewLegacyProxy(cfg.LegacyURL, nil, log)
	if err != nil {
		return err
	}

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
		DBMoves:      dbMovesSvc,
		Egress:       egressSvc,
		PublicClaims: publicSvc,
		Driver:       driver,
	}
	nativeAPI, isImplemented := apiHandlers.RouteSet()

	strangler := &proxy.Strangler{
		Toggle:      toggleReader,
		Native:      nativeAPI,
		Legacy:      legacyProxy,
		Implemented: isImplemented,
	}

	healthMux := http.NewServeMux()
	probes.Register(healthMux)

	mux := http.NewServeMux()
	mux.Handle("/deployments/q/health", http.StripPrefix("/deployments", healthMux))
	mux.Handle("/deployments/q/health/", http.StripPrefix("/deployments", healthMux))
	apidocs.Register(mux, "/deployments/q", "/deployments/q", docs.OpenAPI)
	mux.Handle("/", strangler)

	handler := ingress.Wrap(mux, ingressOptions(cfg, certHolder, validator, tokens, log))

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
		opts.Source, opts.TLSListener, opts.ShutdownDelay, secure = certHolder, tl, 0, tl.Addr()
	}
	log.Info("qits-deployments-goservice listening",
		"addr", plain.Addr().String(),
		"tls", secure != nil,
		"gate", certHolder != nil && cfg.Ingress.Gate,
		"legacy", cfg.LegacyURL)
	if listening != nil {
		listening(plain.Addr(), secure)
	}
	return tlsserve.Serve(ctx, handler, opts)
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
