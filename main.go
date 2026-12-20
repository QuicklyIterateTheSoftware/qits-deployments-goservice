// Command qits-deployments-goservice is qits-deployments in Go (epic qits-4273).
//
// In Feature 2 (qits-4276) it boots as the strangler front door at deployments.qits.<domain>,
// connecting to the shared qits_deployments database and its own watermark-seeded eventstream
// database, reading deployments-go-active fail-steady from qits-toggles, and reverse-proxying
// verbatim to qits-deployments-service (Java) whenever deployments-go-active is false or a route is
// not yet ported to Go.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/api"
	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/certificate"
	"qits.wohlben.eu/qits-deployments-goservice/internal/config"
	"qits.wohlben.eu/qits-deployments-goservice/internal/ingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/lock"
	"qits.wohlben.eu/qits-deployments-goservice/internal/proxy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/reads"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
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

	var listeners []eventstream.Listener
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
	go eventBus.Run(ctx)
	announcer := bus.NewAnnouncer(eventBus)

	var toggleReader toggle.Reader = &toggle.Static{}
	if cfg.TogglesEnabled && cfg.TogglesURL != "" {
		tc, err := toggles.New(toggles.Options{
			URL:        cfg.TogglesURL,
			Tokens:     tokens,
			HTTP:       httpx.NewClient(nil),
			OnBehalfOf: func(ctx context.Context) string { return httpx.From(ctx).OnBehalfOf },
			CacheFor:   -1, // FailSteady owns the poll interval and fail-steady cache.
			Logger:     telemetry.Logger("toggles"),
		})
		if err != nil {
			return err
		}
		toggleReader = toggle.NewFromClient(tc, cfg.TogglesPollEvery, telemetry.Logger("toggles"))
	}

	// Shared execution lock ready for Features 4-6 worker/observer/sweeps.
	_ = &lock.ExecutionLock{Pool: pool, Log: log}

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
		Validator: validator,
		Topology: &topology.Service{
			Pool:      pool,
			Announcer: announcer,
			Log:       log,
		},
		Settings: &settings.Service{
			Pool: pool,
		},
		Reads: &reads.Service{
			Pool: pool,
		},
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
		o.Gate = &auth.Normalizer{Validator: validator, Client: tokens, Log: log}
	}
	return o
}
