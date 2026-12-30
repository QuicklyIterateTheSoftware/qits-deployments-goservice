package swarm

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// Config configures the Driver.
type Config struct {
	// Self is the name of the service that this process runs as.
	Self                 string
	PlatformDomain       string
	FlatNetwork          string
	PrivateNetwork       string
	PrivateNetworkSubnet string
	ResolverApplications []string
	HealthInterval       time.Duration
	HealthRetries        int
	HealthStartPeriod    time.Duration
	UpdateMonitor        time.Duration
	HealthTimeout        time.Duration
	PostgresAdminPass    string
	Log                  *slog.Logger
}

// DefaultConfig is what every deployment is made with.
func DefaultConfig() Config {
	return Config{
		FlatNetwork:          "qits-net",
		PrivateNetwork:       "qits-private",
		PrivateNetworkSubnet: "10.231.0.0/20",
		ResolverApplications: []string{"qits-dns"},
		HealthInterval:       3 * time.Second,
		HealthRetries:        3,
		HealthStartPeriod:    60 * time.Second,
		// Docker counts it from when the new task is healthy; one that never gets
		// there is rolled back by its health check, whatever is set here. The next
		// deployment waits for it, so it is short (qits-5570).
		UpdateMonitor: 30 * time.Second,
		HealthTimeout: 180 * time.Second,
	}
}

// Driver deploys services through nodes-control.
type Driver struct {
	Cfg Config
	// Nodes is nodes-control. UseNodes sets it. Without it nothing is known and nothing can be changed.
	Nodes *NodesHome
	// Registry says whether an image is there, before a deployment changes anything. Nil asks nobody.
	Registry *Registry
}

// NewDriver constructs a Driver with defaults applied.
func NewDriver(cfg Config) *Driver {
	def := DefaultConfig()
	if cfg.FlatNetwork == "" {
		cfg.FlatNetwork = def.FlatNetwork
	}
	if cfg.PrivateNetwork == "" {
		cfg.PrivateNetwork = def.PrivateNetwork
	}
	if cfg.PrivateNetworkSubnet == "" {
		cfg.PrivateNetworkSubnet = def.PrivateNetworkSubnet
	}
	if len(cfg.ResolverApplications) == 0 {
		cfg.ResolverApplications = def.ResolverApplications
	}
	if cfg.HealthInterval <= 0 {
		cfg.HealthInterval = def.HealthInterval
	}
	if cfg.HealthRetries <= 0 {
		cfg.HealthRetries = def.HealthRetries
	}
	if cfg.HealthStartPeriod <= 0 {
		cfg.HealthStartPeriod = def.HealthStartPeriod
	}
	if cfg.UpdateMonitor <= 0 {
		cfg.UpdateMonitor = def.UpdateMonitor
	}
	if cfg.HealthTimeout <= 0 {
		cfg.HealthTimeout = def.HealthTimeout
	}
	return &Driver{Cfg: cfg}
}

func (d *Driver) log() *slog.Logger {
	if d.Cfg.Log != nil {
		return d.Cfg.Log
	}
	return slog.Default()
}

// Standing is what a service has of the deployment that a failed one replaced.
type Standing int

const (
	// StandingFailed is that the service has the failed deployment, or that there is no service.
	StandingFailed Standing = iota
	// StandingReturns is that nodes-control was asked for the deployment before: ResumeConverged waits for it.
	StandingReturns
	// StandingBefore is that the service still has the deployment before, or has it again, and nobody asked for that.
	StandingBefore
	// StandingOther is that the service has neither.
	StandingOther
)

// StandingOf tells whether a service has the deployment before again, or is on the way to it. nodes-control offers no
// version before once that one is back, so that does not tell a service that was put back from one that cannot be.
// An error is that it is not known.
func (d *Driver) StandingOf(ctx context.Context, name, before, failed string) (Standing, error) {
	home, away := d.away(name)
	if !away {
		return StandingFailed, nil
	}
	if home.State != homes.Nodes {
		return StandingFailed, moving(home)
	}
	var svc nodescontrol.Service
	found := false
	if err := d.ask(ctx, d.Nodes.Pace, func() (err error) { svc, found, err = d.Nodes.Client.Get(ctx, home.ID); return err }); err != nil || !found {
		return StandingFailed, err
	}
	asked := nodescontrol.Result{}
	if r := svc.Result; r != nil && r.Operation == nodescontrol.OperationDeploy && r.Deployment != nil && *r.Deployment == before {
		asked = *r
	}
	switch {
	case asked.Outcome == nodescontrol.OutcomePending: // also while the swarm does not have the service yet
		return StandingReturns, nil
	case notThere(svc):
		return StandingFailed, nil
	case asked.Outcome == nodescontrol.OutcomeHealthy:
		return StandingReturns, nil
	case svc.State == nodescontrol.StateSwarmAway || svc.Live == nil:
		return StandingFailed, notKnown{fmt.Errorf("nodes-control does not say what %s runs", home.Service)}
	}
	switch svc.Live.Labels[domain.LabelDeployment] {
	case before:
		return StandingBefore, nil
	case failed:
		return StandingFailed, nil
	}
	return StandingOther, nil
}

// RevertTo has nodes-control put back the version that a service had before its present one, when that is deployment
// id's. It has the whole definition, so this needs no other service. ResumeConverged waits for it. False when it has
// no such version or refuses. An error is that it is not known whether nodes-control does it.
func (d *Driver) RevertTo(ctx context.Context, name, id string) (bool, error) {
	home, away := d.away(name)
	if !away {
		return false, nil
	}
	unknown := func(err error) error {
		if errors.Is(err, ErrNotKnown) || ctx.Err() != nil {
			return err
		}
		return nil
	}
	var svc nodescontrol.Service
	if err := d.ask(ctx, d.Nodes.Pace, func() (err error) { svc, _, err = d.Nodes.Client.Get(ctx, home.ID); return err }); err != nil {
		return false, unknown(err)
	}
	if v := svc.VersionBefore; v == nil || v.Deployment == nil || *v.Deployment != id {
		return false, nil
	}
	err := d.leverNodes(ctx, home, "roll back", id, func(deployment string) error {
		_, err := d.Nodes.Client.Rollback(ctx, home.ID, deployment)
		return err
	})
	return err == nil, unknown(err)
}

// refuseSelf refuses to do what stops a service to this process's own one, and to any while it
// cannot be told which that is.
func (d *Driver) refuseSelf(ctx context.Context, do, name string) error {
	switch self, err := d.IsSelf(ctx, name); {
	case err != nil:
		return fmt.Errorf("refusing to %s %s, which may be this deployer's own: %w", do, name, err)
	case self:
		return fmt.Errorf("refusing to %s own service %s", do, name)
	}
	return nil
}

// Scale changes how many tasks a service has (refusing 0 on self).
func (d *Driver) Scale(ctx context.Context, name string, replicas int) error {
	if replicas == 0 {
		if err := d.refuseSelf(ctx, "scale to 0", name); err != nil {
			return err
		}
	}
	home, err := d.homeOfLive(ctx, name)
	if err != nil {
		return fmt.Errorf("could not scale %s: %w", name, err)
	}
	return d.leverNodes(ctx, home, "scale", "", func(deployment string) error {
		_, err := d.Nodes.Client.Scale(ctx, home.ID, replicas, deployment)
		return err
	})
}

// Restart replaces the tasks of a service with the same version (refusing self).
func (d *Driver) Restart(ctx context.Context, name string) error {
	if err := d.refuseSelf(ctx, "restart", name); err != nil {
		return err
	}
	home, err := d.homeOfLive(ctx, name)
	if err != nil {
		return fmt.Errorf("could not restart %s: %w", name, err)
	}
	return d.leverNodes(ctx, home, "restart", "", func(deployment string) error {
		_, err := d.Nodes.Client.Restart(ctx, home.ID, deployment)
		return err
	})
}

// RemoveService removes a service (refusing self), and returns once its tasks have ended. A service that is not there
// is removed already.
func (d *Driver) RemoveService(ctx context.Context, name string) error {
	if err := d.refuseSelf(ctx, "remove", name); err != nil {
		return err
	}
	if d.Nodes == nil {
		return notKnown{fmt.Errorf("nodes-control is not configured, so %s was not removed", name)}
	}
	home := d.Nodes.Homes.Of(name)
	if home.State == homes.Docker {
		if _, _, err := d.lookPatiently(ctx, name); err != nil {
			return fmt.Errorf("%s was not removed: %w", name, err)
		}
		if d.serviceMissing(ctx, name) {
			d.Nodes.replacing.Delete(name)
			return nil
		}
		var err error
		if home, err = d.homeOfLive(ctx, name); err != nil {
			return fmt.Errorf("%s was not removed: %w", name, err)
		}
	}
	return d.removeAtNodes(ctx, home)
}

// RemoveEnvironmentContainers implements topology.Driver (refusing an environment that holds self).
// It stops at the first service that could not be removed, and names it.
func (d *Driver) RemoveEnvironmentContainers(ctx context.Context, environmentID string) error {
	if own, err := d.OwnServiceIn(ctx, environmentID); err != nil {
		return err
	} else if own != "" {
		return fmt.Errorf("refusing to remove the services of environment %s: own service %s is one of them", environmentID, own)
	}
	services, dark, ok := d.ServicesInReach(ctx)
	if !ok {
		return notKnown{fmt.Errorf("it is not known which services environment %s has", environmentID)}
	}
	for _, u := range dark {
		if u.MayBeIn(environmentID) {
			return notKnown{fmt.Errorf("it is not known whether environment %s still has the service %s, as its swarm says nothing", environmentID, u.Service)}
		}
	}
	for _, s := range services {
		if s.Label(domain.LabelEnvironment) != environmentID {
			continue
		}
		if err := d.RemoveService(ctx, s.Service); err != nil {
			return fmt.Errorf("service %s was not removed: %w", s.Service, err)
		}
	}
	return nil
}

// KeptByDeployer reports whether an environment variable is one that the deployer hands a service.
func KeptByDeployer(key string) bool {
	switch key {
	case domain.EnvEnvironment,
		domain.EnvApplication,
		domain.EnvVariant,
		domain.EnvDomain,
		domain.EnvTrustAnchors,
		domain.EnvPublicClaimTable,
		"OTEL_RESOURCE_ATTRIBUTES",
		"QUARKUS_OTEL_RESOURCE_ATTRIBUTES",
		"OTEL_SERVICE_NAME",
		"QUARKUS_OTEL_SERVICE_NAME":
		return true
	}
	return strings.HasPrefix(key, domain.EnvResourcePrefix) && !strings.HasSuffix(key, "_MOVE")
}

func formatNavigationLabel(entries []spec.NavigationEntry) string {
	parts := make([]string, 0, len(entries))
	for _, e := range entries {
		s := fmt.Sprintf("%s.%s:%d", e.Slot, e.Label, e.Position)
		if e.Subpath != "" {
			s += "=" + e.Subpath
		}
		parts = append(parts, s)
	}
	return strings.Join(parts, ",")
}

// IsResolver reports whether appName is one of the resolver applications (qits-dns).
func (d *Driver) IsResolver(appName string) bool {
	return slices.Contains(d.Cfg.ResolverApplications, appName)
}

func isResolverApp(appName string, dnsResolver bool, list []string) bool {
	if dnsResolver {
		return true
	}
	return slices.Contains(list, appName)
}
