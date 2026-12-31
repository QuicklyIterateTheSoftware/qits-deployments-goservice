package swarm

// A service as nodes-control is told it (qits-5343). A definition is complete: what it does not state is gone after it,
// and so is stated here where it has to stay.

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// secretFileMode is 0440, as for the secrets that this deployer mounts itself.
const secretFileMode = 0o440

// volatileEnv and volatileLabels differ with every deployment, and no program reads them for what it does: a
// version that differs in nothing else keeps its tasks.
var (
	volatileEnv    = []string{"OTEL_RESOURCE_ATTRIBUTES", "QUARKUS_OTEL_RESOURCE_ATTRIBUTES"}
	volatileLabels = []string{domain.LabelDeployment}
)

// defined is a definition, and what is known of the service that it is for.
type defined struct {
	req    nodescontrol.Request
	mounts map[string]mount // of the live service, nil when there is none or they are not known
	byHand bool             // no deployment made the live service
	// lost says that the service is there, and that only a comparison says what it has.
	lost bool
}

// definition is s as the service live, which is the name that Docker holds it under. It reads the live service, and
// changes nothing. Of a service that nodes-control does not have it is not known what it mounts, nor which aliases it
// has: a comparison says what would change.
func (d *Driver) definition(ctx context.Context, s ServiceSpec, live string) (out defined, _ error) {
	all, where, err := d.lookPatiently(ctx, live)
	if err != nil {
		return out, err
	}
	return d.definitionIn(ctx, s, live, target{all: all, where: where, elsewhere: d.elsewhere(live, all.swarm.ID),
		inspected: func() (nodescontrol.Service, error) { return d.inspected(ctx, live) }})
}

// target is where a definition is for, which is not always where the service is at home (move.go).
type target struct {
	all       *facts
	where     *place
	elsewhere bool // where is another swarm than the platform's own
	// inspected is what docker service inspect says of the service there.
	inspected func() (nodescontrol.Service, error)
	// environment is that of the service that this one is a copy of, while this one is not there.
	environment map[string]string
}

func (d *Driver) definitionIn(ctx context.Context, s ServiceSpec, live string, at target) (out defined, _ error) {
	if err := spec.CheckPublishes(s.Publishes); err != nil {
		return out, err
	}
	ports, err := portsOf(s)
	if err != nil {
		return out, err
	}
	all, where, elsewhere := at.all, at.where, at.elsewhere
	f, exists := where.services[live]
	out.lost = exists && f.orphan
	liveLabels, liveEnv := map[string]string{}, map[string]string{}
	var in *nodescontrol.Inspect
	var liveSecrets map[string]string
	if exists && !f.orphan {
		if liveLabels = f.labels(); liveLabels == nil {
			return out, notKnown{fmt.Errorf("the labels of the live service %s are not known; it was not changed", live)}
		}
		out.byHand = liveLabels[domain.LabelDeployment] == ""
	}
	if f.svc != nil {
		svc, err := at.inspected()
		if err != nil {
			return out, fmt.Errorf("the live service %s was not changed: %w", live, err)
		}
		in, liveEnv = svc.Inspect, svc.Environment
		out.mounts, liveSecrets = mountsIn(in), secretsIn(in)
		if !s.ResourcesComplete {
			d.warnOfSecrets(s, svc.SecretNames)
		}
	} else if at.environment != nil {
		liveEnv = at.environment
	} else if serial := CanonicalSerial(liveLabels[domain.LabelCertificateSerial]); serial != "" {
		pair := certSecretsOfSerial(serial)
		liveSecrets = map[string]string{pair.CertSecret: "qits-tls.crt", pair.KeySecret: "qits-tls.key"}
	}

	wantsDNS := s.Exposure == spec.ExposurePrivate && !isResolverApp(s.ApplicationName, s.Access.DNSResolver, d.Cfg.ResolverApplications)
	files, hasCert := certificateFiles(s, liveSecrets)
	var servers []string // for one in another swarm; nodes-control finds out those of the platform's own
	if elsewhere {
		// Without its content a file is stated only when the live service there has it, and so its swarm.
		if s.Access.ServesTLS() && !hasCert {
			return out, fmt.Errorf("there is no certificate for %s, and %s has none; it was not changed", live, where.swarm.NodeName())
		}
		for _, rb := range s.Resources {
			if strings.HasPrefix(rb.Values["URL"], "jdbc:postgresql://") && rb.Elsewhere["URL"] == "" {
				if _, err := domain.PostgresHost(d.Cfg.PlatformDomain); err != nil {
					return out, fmt.Errorf("%s was not changed: %w", live, err)
				}
			}
		}
		if s.Exposure != spec.ExposureIsolated && s.PlacementNetwork != "" {
			shares, err := d.shares(ctx)
			if err != nil {
				return out, fmt.Errorf("the network for %s is not known; it was not changed: %w", live, err)
			}
			if s.PlacementNetwork, err = networkThere(where.swarm, shares); err != nil {
				return out, fmt.Errorf("%s was not changed: %w", live, err)
			}
			if wantsDNS {
				if servers, err = d.serversThere(all.swarm, where.swarm, shares); err != nil {
					return out, fmt.Errorf("%s was not changed: %w", live, err)
				}
			}
		}
	}
	req := nodescontrol.Request{
		Consumer: nodescontrol.Consumer, Swarm: where.swarm.ID, Name: live, Deployment: s.DeploymentID,
		Replicas: s.Replicas, Image: s.ImageRef, RegistryLogin: d.registryLogin(s.ImageRef), Init: true,
		Labels: map[string]string{}, ContainerLabels: map[string]string{},
		Capabilities: s.CapAdd, SecretFiles: files,
		Volatile: nodescontrol.Volatile{Environment: volatileEnv, ContainerLabels: volatileLabels},
	}
	if req.Replicas <= 0 {
		req.Replicas = spec.DefaultReplicas
	}
	if req.MemoryMb, err = memoryMb(s.Memory); err != nil {
		return out, err
	}
	for _, kv := range s.Sysctls {
		k, v, _ := strings.Cut(kv, "=")
		if req.Sysctls == nil {
			req.Sysctls = map[string]string{}
		}
		req.Sysctls[k] = v
	}

	for _, kv := range bookkeepingLabels(s) {
		k, v, _ := strings.Cut(kv, "=")
		req.Labels[k], req.ContainerLabels[k] = v, v
	}
	for _, kv := range serviceOnlyLabels(s) {
		k, v, _ := strings.Cut(kv, "=")
		req.Labels[k] = v
	}
	// Which certificate it has stays known also when s does not say it.
	if serial := liveLabels[domain.LabelCertificateSerial]; s.Access.ServesTLS() && s.CertificateSerial == "" && serial != "" {
		req.Labels[domain.LabelCertificateSerial] = serial
	}

	req.Environment, req.Secrets = d.definedEnv(s, hasCert, elsewhere, liveEnv)

	if s.Exposure != spec.ExposureIsolated && s.PlacementNetwork != "" {
		aliases := networkAliases(s)
		if in != nil {
			if aliases, err = keptAliases(f, in, s); err != nil {
				return out, err
			}
		}
		network := nodescontrol.Network{Name: s.PlacementNetwork, Aliases: aliases}
		if !elsewhere {
			network.Create = d.networkOf(s)
		}
		req.Networks = []nodescontrol.Network{network}
	}
	if len(servers) > 0 {
		req.DNS = &nodescontrol.DNS{Servers: servers}
	} else if wantsDNS {
		req.DNS = &nodescontrol.DNS{Resolver: &nodescontrol.Resolver{Service: d.resolverService(all, s), Network: d.Cfg.PrivateNetwork}}
	} else if f.live != nil && len(f.live.DNS) > 0 {
		// The servers stay of a service that is to have none, such as one that was private once.
		req.DNS = &nodescontrol.DNS{Servers: f.live.DNS}
	}
	for _, p := range ports {
		req.Ports = append(req.Ports, nodescontrol.Port{Target: p.target, Published: p.published, Protocol: strings.ToLower(p.protocol), Mode: p.mode})
	}
	liveSources := sourcesOf(out.mounts)
	if len(liveSources) == 0 && !exists {
		if twin, hasTwin := where.services[copyOf(live)]; hasTwin && twin.live != nil {
			for _, m := range twin.live.Mounts {
				if m.Source != "" && m.Target != "" {
					liveSources[m.Target] = m.Source
				}
			}
		}
	}
	sources, err := d.resolvePrivateVolumes(ctx, s, liveSources)
	if err != nil {
		return out, err
	}
	mounted := map[string]bool{}
	for _, v := range s.Volumes {
		if mounted[v.Target] {
			continue
		}
		mounted[v.Target] = true
		if v.Scope == spec.VolumePrivate {
			src := privateMountSource(s, v, sources)
			if strings.HasPrefix(src, "/srv/") {
				req.Project = s.ProjectSlug
				req.Component = s.Component
				req.Directories = append(req.Directories, nodescontrol.Directory{
					Name: v.Name, Path: v.Target, ReadOnly: v.ReadOnly,
				})
				continue
			}
			// Preserve an existing live legacy Docker volume (including from a hand-started copy)
			// until explicit cutover, but never create a new Docker named volume (qits-5999 AC 3).
			liveSrc := liveSources[v.Target]
			hasLegacyLive := liveSrc != "" && !strings.HasPrefix(liveSrc, "/") && !s.CutoverStorage
			hasPinnedLegacy := s.PrivateVolumeSources[v.Target] != "" && !strings.HasPrefix(s.PrivateVolumeSources[v.Target], "/")
			if !hasLegacyLive && !hasPinnedLegacy {
				if s.ProjectSlug == "" {
					return out, fmt.Errorf("%s declares private volume %s at %s, but its project is unknown (new Docker named volumes are not allowed)", s.ApplicationName, v.Name, v.Target)
				}
				return out, fmt.Errorf("%s declares private volume %s at %s, but its repository has no catalog component", s.ApplicationName, v.Name, v.Target)
			}
			req.Volumes = append(req.Volumes, nodescontrol.Volume{Name: src, Path: v.Target, ReadOnly: v.ReadOnly})
			continue
		}
		// Shared volumes: preserve only if the live service already mounts that Docker volume;
		// creating new shared Docker named volumes is refused (qits-5999 AC 3).
		if liveSrc := liveSources[v.Target]; liveSrc != "" && !strings.HasPrefix(liveSrc, "/") {
			req.Volumes = append(req.Volumes, nodescontrol.Volume{Name: v.Name, Path: v.Target, ReadOnly: v.ReadOnly})
			continue
		}
		return out, fmt.Errorf("%s declares shared Docker volume %s at %s, which is not allowed: component data and caches must use /srv/<project>/<component>/<name> directories", s.ApplicationName, v.Name, v.Target)
	}
	for _, b := range s.Binds { // the agent adds the group of Docker's socket itself
		if !mounted[b.Target] {
			mounted[b.Target] = true
			req.Binds = append(req.Binds, nodescontrol.Bind{Source: b.Source, Path: b.Target, ReadOnly: b.ReadOnly})
		}
	}

	policy := d.policyOf(s)
	req.Health = &nodescontrol.Health{
		Command: d.buildHealthCmd(s, hasCert), IntervalSeconds: seconds(d.Cfg.HealthInterval),
		Retries: d.Cfg.HealthRetries, StartPeriodSeconds: seconds(d.Cfg.HealthStartPeriod),
	}
	req.Update = nodescontrol.Update{Order: string(policy.order), MonitorSeconds: seconds(policy.monitor)}
	req.StopGraceSeconds = seconds(policy.grace)
	timeout := d.Cfg.HealthTimeout
	if policy.order == spec.UpdateOrderStopFirst {
		timeout += max(2*policy.grace, policy.grace+30*time.Second)
	}
	req.TimeoutSeconds = seconds(timeout)
	out.req = req
	return out, nil
}

// keptAliases are the aliases of s in its network when its service runs already: those that it has, unless a declared
// one is missing. So a service from before every create wrote its own name as an alias goes on without: Swarm answers to
// the name of a service anyway, and to add it would replace the tasks.
func keptAliases(f fact, in *nodescontrol.Inspect, s ServiceSpec) ([]string, error) {
	nets, known := networksOf(f.live)
	if !known {
		return nil, notKnown{fmt.Errorf("the networks of the live service %s are not known; it was not changed", f.name)}
	}
	if len(nets) != 1 || !nets[s.PlacementNetwork] {
		return networkAliases(s), nil
	}
	has := aliasesIn(in)
	if slices.ContainsFunc(neededAliases(s, f.name), func(a string) bool { return !slices.Contains(has, a) }) {
		return networkAliases(s), nil
	}
	return has, nil
}

// networkOf is how the network of s is made when it is not there.
func (d *Driver) networkOf(s ServiceSpec) *nodescontrol.NetworkCreate {
	if s.PlacementNetwork == d.Cfg.PrivateNetwork {
		return &nodescontrol.NetworkCreate{Encrypted: true, Subnet: d.Cfg.PrivateNetworkSubnet, Labels: map[string]string{domain.LabelNetwork: "private"}}
	}
	labels := map[string]string{domain.LabelNetwork: "bundle"}
	if s.EnvironmentID != "" {
		labels[domain.LabelEnvironment] = s.EnvironmentID
	}
	return &nodescontrol.NetworkCreate{Labels: labels}
}

// warnOfSecrets says which secrets a service has that this version will lose, since nobody says their values. A restore
// may not know every resource.
func (d *Driver) warnOfSecrets(s ServiceSpec, live []string) {
	known := map[string]bool{}
	for _, kv := range d.deployerEnvVars(s, true, false) {
		k, _, _ := strings.Cut(kv, "=")
		known[k] = true
	}
	var lost []string
	for _, k := range live {
		if _, set := s.ExtraEnv[k]; !set && !known[k] && KeptByDeployer(k) {
			lost = append(lost, k)
		}
	}
	if len(lost) > 0 {
		d.log().Warn("a service loses secrets whose values are not on record; its next deployment brings them", "service", s.ServiceName, "names", lost)
	}
}

// definedEnv is the environment of s, and of it what is secret.
func (d *Driver) definedEnv(s ServiceSpec, hasCert, elsewhere bool, liveEnv map[string]string) (env map[string]string, secrets map[string]nodescontrol.Secret) {
	env, secrets = map[string]string{}, map[string]nodescontrol.Secret{}
	all := map[string]string{}
	for _, kv := range d.deployerEnvVars(s, hasCert, elsewhere) {
		k, v, _ := strings.Cut(kv, "=")
		all[k] = v
	}
	for k, v := range s.ExtraEnv {
		all[k] = v
	}
	// A restore may not know every resource, so what else the service has stays.
	for k, v := range liveEnv {
		if _, stated := all[k]; stated || !KeptByDeployer(k) || slices.Contains(domain.RetiredCertificateKeys, k) ||
			s.ResourcesComplete && domain.LeavesWithItsResource(k) {
			continue
		}
		all[k] = v
	}
	for k, v := range all {
		if slices.Contains(s.SecretEnvKeys, k) || domain.LooksSecret(k) && !isSwitch(v) {
			secrets[k] = nodescontrol.Secret(v)
		} else {
			env[k] = v
		}
	}
	return env, secrets
}

// certificateFiles are the files of the certificate: those of the one that s has, else those that the live
// service has, whose content nobody needs to know.
func certificateFiles(s ServiceSpec, live map[string]string) (files []nodescontrol.SecretFile, has bool) {
	if !s.Access.ServesTLS() {
		return nil, false
	}
	if names, cert, serial := certificateSecretsOf(s); cert != nil {
		crt, key := nodescontrol.Secret(cert.CertPEM), nodescontrol.Secret(cert.CertKey)
		var labels map[string]string
		if serial != "" {
			labels = map[string]string{domain.LabelCertificateSerial: serial}
		}
		return []nodescontrol.SecretFile{
			{Secret: names.CertSecret, Path: "qits-tls.crt", Content: &crt, Mode: secretFileMode, Labels: labels},
			{Secret: names.KeySecret, Path: "qits-tls.key", Content: &key, Mode: secretFileMode, Labels: labels},
		}, true
	}
	for _, name := range sortedKeys(live) {
		if strings.HasPrefix(name, "qits-tls-") {
			files = append(files, nodescontrol.SecretFile{Secret: name, Path: live[name], Mode: secretFileMode})
		}
	}
	return files, len(files) > 0
}

// updatePolicy is how Swarm replaces the tasks of a service.
type updatePolicy struct {
	order          spec.UpdateOrder
	monitor, grace time.Duration
}

// resolverService is the name of the service that private services have as their DNS server. While there is none it is
// the one that this environment gives it: nodes-control then says that it is not there.
func (d *Driver) resolverService(all *facts, s ServiceSpec) string {
	if f, _, _, ok := d.resolver(all); ok {
		return f.name
	}
	return domain.WireAlias(s.EnvironmentName, d.Cfg.ResolverApplications[len(d.Cfg.ResolverApplications)-1])
}

// registryLogin is what the node pulls an image of the platform's registry with. No other registry gets it.
func (d *Driver) registryLogin(image string) *nodescontrol.RegistryLogin {
	host, err := domain.RegistryHost(d.Cfg.PlatformDomain)
	if err != nil || d.Nodes == nil || d.Nodes.Username == "" || !strings.HasPrefix(image, host+"/") {
		return nil
	}
	return &nodescontrol.RegistryLogin{Username: d.Nodes.Username, Password: string(d.Nodes.Password)}
}

// memoryMb is a limit of a deployments.yml (512m, 1g, 6291456) in whole MiB, 0 for none.
func memoryMb(limit string) (int, error) {
	if limit == "" {
		return 0, nil
	}
	number, unit := strings.ToLower(limit), int64(1)
	switch number[len(number)-1] {
	case 'b':
		number = number[:len(number)-1]
	case 'k':
		number, unit = number[:len(number)-1], 1<<10
	case 'm':
		number, unit = number[:len(number)-1], 1<<20
	case 'g':
		number, unit = number[:len(number)-1], 1<<30
	}
	n, err := strconv.ParseInt(number, 10, 64)
	if err != nil || n <= 0 || n > math.MaxInt64/unit {
		return 0, fmt.Errorf("the memory limit %q cannot be read", limit)
	}
	return int((n*unit + 1<<20 - 1) >> 20), nil
}

func seconds(d time.Duration) int { return int(math.Ceil(d.Seconds())) }
