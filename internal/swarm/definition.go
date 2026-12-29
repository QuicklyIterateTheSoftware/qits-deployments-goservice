package swarm

// A service as nodes-control is told it (qits-5343). It says what buildCreateArgv says with flags, from the
// same helpers, so that a service means the same in both homes. A definition is complete: what an update of
// Docker's leaves on a service unasked is gone after it, and so is stated here where it has to stay.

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

// definition is s as the service live, which is the name that Docker holds it under. It reads the live
// service, and changes nothing.
func (d *Driver) definition(ctx context.Context, s ServiceSpec, live string) (nodescontrol.Request, error) {
	req, _, err := d.definitionOver(ctx, s, live)
	return req, err
}

// definitionOver is definition, and what the live service mounts now.
func (d *Driver) definitionOver(ctx context.Context, s ServiceSpec, live string) (_ nodescontrol.Request, liveMounts map[string]string, _ error) {
	var none nodescontrol.Request
	if err := spec.CheckPublishes(s.Publishes); err != nil {
		return none, nil, err
	}
	ports, err := portsOf(s)
	if err != nil {
		return none, nil, err
	}
	swarmID, err := d.swarmID(ctx)
	if err != nil {
		return none, nil, err
	}
	exists := d.ServiceExists(ctx, live)
	gone := d.ServiceGone
	if d.newAtNodes() {
		gone = d.serviceMissing // a hand-started copy goes before the service is made
	}
	if !exists && !gone(ctx, live) {
		return none, nil, fmt.Errorf("docker did not say whether the service %s is there; nothing was changed", live)
	}
	liveLabels, liveEnv := map[string]string{}, map[string]string{}
	var liveSecrets map[string]string
	if exists {
		var read, envRead bool
		liveLabels, read = d.serviceLabels(ctx, live)
		liveEnv, envRead = d.InspectEnv(ctx, live)
		var mountsRead bool
		liveMounts, mountsRead = d.inspectMounts(ctx, live)
		liveSecrets = d.inspectSecrets(ctx, live)
		if !read || !envRead || !mountsRead || liveSecrets == nil {
			return none, nil, fmt.Errorf("the live service %s could not be read; it was not changed", live)
		}
	}

	wantsDNS, wantedDNS, _ := d.dnsFor(ctx, s)
	s.specHash = d.SpecHash(s, wantedDNS)
	files, hasCert := certificateFiles(s, liveSecrets)
	req := nodescontrol.Request{
		Consumer: nodescontrol.Consumer, Swarm: swarmID, Name: live, Deployment: s.DeploymentID,
		Replicas: s.Replicas, Image: s.ImageRef, RegistryLogin: d.registryLogin(s.ImageRef), Init: true,
		Labels: map[string]string{}, ContainerLabels: map[string]string{},
		Capabilities: s.CapAdd, SecretFiles: files,
		Volatile: nodescontrol.Volatile{Environment: volatileEnv, ContainerLabels: volatileLabels},
	}
	if req.Replicas <= 0 {
		req.Replicas = spec.DefaultReplicas
	}
	if req.MemoryMb, err = memoryMb(s.Memory); err != nil {
		return none, nil, err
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
	add, _ := serviceOnlyLabels(s)
	for _, kv := range add {
		k, v, _ := strings.Cut(kv, "=")
		req.Labels[k] = v
	}
	// An update keeps what it has no value for (serviceOnlyLabels).
	if serial := liveLabels[domain.LabelCertificateSerial]; s.Access.ServesTLS() && s.CertificateSerial == "" && serial != "" {
		req.Labels[domain.LabelCertificateSerial] = serial
	}

	req.Environment, req.Secrets = d.definedEnv(s, hasCert, liveEnv)

	if s.Exposure != spec.ExposureIsolated && s.PlacementNetwork != "" {
		aliases := networkAliases(s)
		if exists {
			if aliases, err = d.keptAliases(ctx, live, s); err != nil {
				return none, nil, err
			}
		}
		req.Networks = []nodescontrol.Network{{Name: s.PlacementNetwork, Aliases: aliases}}
	}
	if wantsDNS {
		req.DNS = &nodescontrol.DNS{Resolver: &nodescontrol.Resolver{Service: d.resolverService(ctx, s), Network: d.Cfg.PrivateNetwork}}
	} else if exists {
		// An update leaves the servers of a service that is to have none, such as one that was private once.
		servers, read := d.InspectDNS(ctx, live)
		if !read {
			return none, nil, fmt.Errorf("the DNS servers of the live service %s could not be read; it was not changed", live)
		}
		if len(servers) > 0 {
			req.DNS = &nodescontrol.DNS{Servers: servers}
		}
	}
	for _, p := range ports {
		req.Ports = append(req.Ports, nodescontrol.Port{Target: p.target, Published: p.published, Protocol: strings.ToLower(p.protocol), Mode: p.mode})
	}
	sources, err := d.resolvePrivateVolumes(ctx, s, liveMounts)
	if err != nil {
		return none, nil, err
	}
	mounted := map[string]bool{}
	for _, v := range s.Volumes {
		if mounted[v.Target] {
			continue
		}
		mounted[v.Target] = true
		name := v.Name
		if v.Scope == spec.VolumePrivate {
			name = privateVolumeSource(s, v, sources)
		}
		req.Volumes = append(req.Volumes, nodescontrol.Volume{Name: name, Path: v.Target, ReadOnly: v.ReadOnly})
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
	return req, liveMounts, nil
}

// keptAliases are the aliases of s in its network when the service live runs already. An update leaves those
// that it has, and Apply creates it again only for a declared one that is missing (missingAlias). So a
// service from before every create wrote its own name as an alias goes on without: Swarm answers to the name
// of a service anyway, and to add it would replace the tasks.
func (d *Driver) keptAliases(ctx context.Context, live string, s ServiceSpec) ([]string, error) {
	nets, read := d.AttachedNetworks(ctx, []string{live})[live]
	if !read {
		return nil, fmt.Errorf("the networks of the live service %s could not be read; it was not changed", live)
	}
	if len(nets) != 1 || !nets[s.PlacementNetwork] {
		return networkAliases(s), nil
	}
	has, read := d.liveAliases(ctx, live)
	if !read {
		return nil, fmt.Errorf("the network aliases of the live service %s could not be read; it was not changed", live)
	}
	if slices.ContainsFunc(neededAliases(s, live), func(a string) bool { return !slices.Contains(has, a) }) {
		return networkAliases(s), nil
	}
	return has, nil
}

// definedEnv is the environment of s, and of it what is secret.
func (d *Driver) definedEnv(s ServiceSpec, hasCert bool, liveEnv map[string]string) (env map[string]string, secrets map[string]nodescontrol.Secret) {
	env, secrets = map[string]string{}, map[string]nodescontrol.Secret{}
	all := map[string]string{}
	for _, kv := range d.deployerEnvVars(s, hasCert) {
		k, v, _ := strings.Cut(kv, "=")
		all[k] = v
	}
	for k, v := range s.ExtraEnv {
		all[k] = v
	}
	// A restore may not know every resource, and an update leaves what it does not know.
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

// resolverService is the name of the service that private services have as their DNS server. Without an
// answer it is the one that this environment gives it: nodes-control then says that it is not there, and an
// update keeps the servers that the service has.
func (d *Driver) resolverService(ctx context.Context, s ServiceSpec) string {
	for _, app := range d.Cfg.ResolverApplications {
		res, err := d.docker(ctx, "service", "ls", "--filter", "label="+domain.LabelAppName+"="+app, "--format", "{{.Name}}")
		if names := strings.Fields(res.Stdout); err == nil && res.ExitCode == 0 && len(names) == 1 {
			return names[0]
		}
	}
	return domain.WireAlias(s.EnvironmentName, d.Cfg.ResolverApplications[len(d.Cfg.ResolverApplications)-1])
}

// serviceLabels are the labels of a service. False when docker does not say.
func (d *Driver) serviceLabels(ctx context.Context, service string) (map[string]string, bool) {
	all, ok := d.LabelledServices(ctx)
	if !ok {
		return nil, false
	}
	for _, s := range all {
		if s.Service == service {
			return s.Labels, true
		}
	}
	return nil, false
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
