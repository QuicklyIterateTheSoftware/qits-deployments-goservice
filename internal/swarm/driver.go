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

// Standing is what a service has after a deployment of it has failed, and so what a restore of the deployment before has
// to do.
type Standing int

const (
	// StandingFailed is that what is there has failed and does not run, or that there is no service: the deployment
	// before is restored.
	StandingFailed Standing = iota
	// StandingUsedUp is StandingFailed when the last result is one of the deployment before, such as of a restore after
	// an earlier failure. nodes-control does not take it again by its own name, so it is restored by RestoreName.
	StandingUsedUp
	// StandingReturns is that nodes-control was asked for the deployment before since the failure, whatever became of
	// it: ResumeConverged has the result.
	StandingReturns
	// StandingBefore is that the service runs the deployment before, and nobody asked for that.
	StandingBefore
	// StandingRuns is that it runs the failed deployment after all, or an older one than that.
	StandingRuns
	// StandingLater is that a later deployment has come.
	StandingLater
)

// RestoreName is what nodes-control is told as the name of a deployment that is restored after failed, when it does not
// take that by its own. It is the same at each try, so nodes-control restores it once for each failure.
func RestoreName(before, failed string) string { return before + "~" + failed }

// StandingOf tells what a restore has to do. An error is that it is not known: then nothing is sent, and it is to be
// asked again. The rule, by what nodes-control says:
//
//	last result (of)                        the service has       it runs   standing
//	no answer, or not what runs             -                     -         not known
//	pending, of the deployment before       -                     -         StandingReturns
//	pending, of a later deployment          -                     -         StandingLater
//	pending, of anything else               -                     -         not known
//	failed, of this restore                 -                     -         StandingReturns
//	failed, of an earlier restore           -                     -         as below, StandingUsedUp for StandingFailed
//	any that is decided                     no service            -         StandingFailed, or StandingUsedUp when it
//	                                                                        is of the deployment before
//	healthy, of the deployment before       -                     -         StandingReturns
//	any that is decided                     a later one           -         StandingLater
//	any that is decided                     the one before        yes       StandingBefore
//	failed                                  the failed one        -         StandingFailed
//	any that is decided                     the failed, an older  yes       StandingRuns
//	failed                                  any but a later one   no        StandingFailed
//	healthy or rolled back                  any but a later one   no        not known
//
// Failed is also rolled back for a restore. It runs when one of its own tasks does. The label alone does not
// tell that: Swarm may have put the version before back, and that need not run either. Nor does the version before that
// nodes-control offers, as there is none once that one is back.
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
	if r := svc.Result; r != nil && namesOne(*r, before) && r.Outcome != nodescontrol.OutcomePending && r.Outcome != nodescontrol.OutcomeHealthy {
		// By its own name it was restored after this failure or after an earlier one: the order of the two tells.
		var last nodescontrol.Result
		requested := false
		if err := d.ask(ctx, d.Nodes.Pace, func() error {
			results, _, err := d.Nodes.Client.Results(ctx, home.ID, failed)
			last, requested = deployResult(results, failed)
			return err
		}); err != nil {
			return StandingFailed, err
		}
		if !requested || last.Generation > r.Generation {
			now, err := standing(svc, before, failed)
			if now == StandingFailed && err == nil {
				now = StandingUsedUp
			}
			return now, err
		}
		return StandingReturns, nil
	}
	return standing(svc, before, failed)
}

// standing is StandingOf without the question which failure a restore by the own name was for: it takes an earlier one.
func standing(svc nodescontrol.Service, before, failed string) (Standing, error) {
	unknown := func(why string) (Standing, error) {
		return StandingFailed, notKnown{fmt.Errorf("nodes-control does not say what %s runs: %s", svc.ID, why)}
	}
	r := svc.Result
	if r == nil {
		return unknown("it has no result")
	}
	restores, decided := namesOne(*r, before, RestoreName(before, failed)), r.Outcome != nodescontrol.OutcomePending
	switch {
	case restores && (!decided || namesOne(*r, RestoreName(before, failed))): // also while the swarm does not have the service yet
		return StandingReturns, nil
	case !decided && r.Operation == nodescontrol.OperationDeploy && r.Deployment != nil && *r.Deployment > failed: // both begin with the time
		return StandingLater, nil
	case !decided:
		return unknown("something is under way")
	case notThere(svc) && restores:
		return StandingUsedUp, nil
	case notThere(svc):
		return StandingFailed, nil
	case restores && r.Outcome == nodescontrol.OutcomeHealthy:
		return StandingReturns, nil
	case svc.State == nodescontrol.StateSwarmAway || svc.Live == nil:
		return unknown("its swarm is silent")
	}
	has, broke := svc.Live.Labels[domain.LabelDeployment], r.Outcome == nodescontrol.OutcomeFailed
	runs := slices.ContainsFunc(svc.Tasks, func(t nodescontrol.Task) bool {
		return t.Wanted == "running" && t.State == "running" && sameImage(t.Image, svc.Live.Image)
	})
	switch {
	case has == before && runs:
		return StandingBefore, nil
	case has != before && has > failed:
		return StandingLater, nil
	case has == failed && broke:
		return StandingFailed, nil
	case runs:
		return StandingRuns, nil
	case broke:
		return StandingFailed, nil
	}
	return unknown("none of its tasks runs, and it has not failed")
}

// namesOne reports whether a result is that of a definition with one of these names.
func namesOne(r nodescontrol.Result, names ...string) bool {
	return r.Operation == nodescontrol.OperationDeploy && r.Deployment != nil && slices.Contains(names, *r.Deployment)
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
	if v := svc.VersionBefore; v == nil || v.Deployment == nil {
		return false, nil
	} else if own, _, _ := strings.Cut(*v.Deployment, "~"); own != id { // it may have been restored by a RestoreName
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
