package swarm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

const dockerSocketPath = "/var/run/docker.sock"

// Test seams: the waits and the socket path stat'ed for its group. Defaults are production values.
var (
	recreateDrainMargin  = 30 * time.Second
	convergePollInterval = 2 * time.Second
	drainPollInterval    = time.Second
	socketStatPath       = dockerSocketPath
)

// Apply creates, updates, or recreates a Docker Swarm service to match s.
// Returns ApplyHandedOff when updating this process's own Swarm service. An error's text is kept
// on the deployment row and published, so it carries none of the service's secrets.
func (d *Driver) Apply(ctx context.Context, s ServiceSpec) (ApplyOutcome, error) {
	var outcome ApplyOutcome
	var err error
	home, away := d.away(s.ServiceName)
	fresh := false
	if !away {
		home, fresh, err = d.firstHome(ctx, s)
	}
	switch {
	case err != nil:
	case away || fresh:
		outcome, err = d.applyNodes(ctx, s, home, fresh)
	default:
		outcome, err = d.apply(ctx, s)
	}
	if err != nil {
		d.forgetIssued(s.ServiceName)
		err = d.redactedError(ctx, s, err)
	}
	return outcome, err
}

func (d *Driver) apply(ctx context.Context, s ServiceSpec) (ApplyOutcome, error) {
	isSelf, err := d.IsSelf(ctx, s.ServiceName)
	// Taken for another service, the own one could be removed and created again, which nobody would
	// be left to do. A service that does not exist yet cannot be the own one.
	if err != nil && !d.ServiceGone(ctx, s.ServiceName) {
		return "", fmt.Errorf("%s was not changed, since it may be this deployer's own service: %w", s.ServiceName, err)
	}
	target := s.ServiceName
	if isSelf {
		own, _ := d.SelfServiceName(ctx)
		target = own
		if s.RenamedFrom != "" {
			return "", fmt.Errorf("cannot rename own service %s from %s in-place", own, s.RenamedFrom)
		}
	}

	if err := spec.CheckPublishes(s.Publishes); err != nil {
		return "", err
	}

	wantedPorts, err := portsOf(s)
	if err != nil {
		return "", err
	}

	// Ensure certificate secrets if TLS is active and certificate binding provided.
	certSecrets, err := d.ensureCertificateSecrets(ctx, s)
	if err != nil {
		return "", err
	}

	// Compute desired DNS list for private non-resolver services.
	wantsDNS, wantedDNS, upstreamMissing := d.dnsFor(ctx, s)
	// What this Apply asks for, kept on the service so a release that would change nothing keeps
	// its task (KeepRunning).
	s.specHash = d.SpecHash(s, wantedDNS)

	// Self-deployment path: single rolling update, never recreate, returns HANDED_OFF.
	if isSelf {
		liveEnv, _ := d.InspectEnv(ctx, target)
		liveDNS, _ := d.InspectDNS(ctx, target)
		liveSecrets := d.inspectSecrets(ctx, target)
		liveMounts, _ := d.inspectMounts(ctx, target)
		liveNets, netsRead := d.AttachedNetworks(ctx, []string{target})[target]
		if !netsRead {
			return "", fmt.Errorf("the networks of the live service %s could not be read; it was not changed", target)
		}
		livePorts, portsRead := d.livePorts(ctx, target)
		if !portsRead {
			return "", fmt.Errorf("the published ports of the live service %s could not be read; it was not changed", target)
		}
		portFlags, entangled := changePorts(livePorts, wantedPorts)
		if len(entangled) > 0 {
			return "", fmt.Errorf("docker cannot close one published port of %s and keep another of the same container port, %d; it was not changed", target, entangled[0].target)
		}

		var dnsPlan ResolverMovePlan
		if wantsDNS && !upstreamMissing && len(wantedDNS) > 0 {
			dnsPlan = PlanResolverMove(liveDNS, wantedDNS)
		}
		argv := withFlags(d.buildSelfUpdateArgv(s, target, liveEnv, liveSecrets, liveMounts, liveNets, certSecrets, dnsPlan), portFlags)
		res, err := d.docker(ctx, argv...)
		if err != nil {
			return "", err
		}
		if res.ExitCode != 0 {
			return "", fmt.Errorf("self-update of %s failed: %s", target, res.Combined())
		}
		return ApplyHandedOff, nil
	}

	// Non-self deployment: check if service exists.
	exists := d.ServiceExists(ctx, target)
	if !exists {
		// The seed stack's twin of this service holds its wire alias and any host ports, so it
		// goes before the successor is created.
		if twin := "qits_" + target; d.ServiceExists(ctx, twin) {
			d.log().Info("removing the seed stack's twin before creating its successor", "twin", twin, "service", target)
			if err := d.RemoveService(ctx, twin); err != nil {
				return "", err
			}
		}
		if wantsDNS && upstreamMissing {
			return "", fmt.Errorf("private service %s has resolver VIP but no upstream DNS servers; refusing to create", target)
		}
		sources, err := d.resolvePrivateVolumes(ctx, s, nil)
		if err != nil {
			return "", err
		}
		// A recreate that was cut off after its removal is applied again as a create (qits-4722),
		// and the removed service's tasks may still be stopping.
		if err := d.waitDrained(ctx, target, s); err != nil {
			return "", err
		}
		argv := d.buildCreateArgv(s, target, certSecrets, wantedDNS, sources)
		res, err := d.docker(ctx, argv...)
		if err != nil {
			return "", err
		}
		if res.ExitCode != 0 {
			return "", fmt.Errorf("docker service create %s failed: %s", target, res.Combined())
		}
		d.rememberIssued(target, issuedUpdate{noPredecessor: true, created: true})
		return ApplyApplied, nil
	}

	// Existing service: decide update vs recreate.
	liveEnv, _ := d.InspectEnv(ctx, target)
	liveDNS, _ := d.InspectDNS(ctx, target)
	liveSecrets := d.inspectSecrets(ctx, target)
	liveMounts, mountsRead := d.inspectMounts(ctx, target)
	liveNets, netsRead := d.AttachedNetworks(ctx, []string{target})[target]
	if !mountsRead || !netsRead {
		// Read as none, they would have the service removed and created again.
		return "", fmt.Errorf("the mounts or networks of the live service %s could not be read; it was not changed", target)
	}

	livePorts, portsRead := d.livePorts(ctx, target)
	if !portsRead {
		return "", fmt.Errorf("the published ports of the live service %s could not be read; it was not changed", target)
	}
	portFlags, entangled := changePorts(livePorts, wantedPorts)

	var dnsPlan ResolverMovePlan
	if wantsDNS {
		if upstreamMissing {
			d.log().Warn("upstream DNS missing during update; keeping live DNS", "service", target)
		} else if len(wantedDNS) > 0 {
			dnsPlan = PlanResolverMove(liveDNS, wantedDNS)
		}
	}

	// An update closes the ports of one container port together.
	needsRecreate := len(entangled) > 0
	if dnsPlan.Kind == ResolverMoveRecreate {
		needsRecreate = true
	}
	if s.PlacementNetwork != "" && !liveNets[s.PlacementNetwork] {
		needsRecreate = true
	}
	if s.Exposure == spec.ExposureIsolated && len(liveNets) > 0 {
		needsRecreate = true
	}
	// Missing declared private/shared volume mounts require recreate.
	for _, v := range s.Volumes {
		if _, ok := liveMounts[v.Target]; !ok {
			needsRecreate = true
			break
		}
	}
	// A declared alias the live service lacks: an update cannot add one, so it is recreated.
	if !needsRecreate && d.missingAlias(ctx, target, s) {
		needsRecreate = true
	}

	if needsRecreate {
		if wantsDNS && upstreamMissing {
			return "", fmt.Errorf("private service %s has resolver VIP but no upstream DNS servers; refusing to recreate", target)
		}
		// Resolved before the service is removed, so a host that cannot answer leaves it running.
		sources, err := d.resolvePrivateVolumes(ctx, s, liveMounts)
		if err != nil {
			return "", err
		}
		if err := d.RemoveService(ctx, target); err != nil {
			return "", err
		}
		if err := d.waitDrained(ctx, target, s); err != nil {
			return "", err
		}
		argv := d.buildCreateArgv(s, target, certSecrets, wantedDNS, sources)
		res, err := d.docker(ctx, argv...)
		if err != nil {
			return "", err
		}
		if res.ExitCode != 0 {
			return "", fmt.Errorf("docker service create (recreate) %s failed: %s", target, res.Combined())
		}
		d.rememberIssued(target, issuedUpdate{noPredecessor: true, created: true})
		return ApplyApplied, nil
	}

	argv := withFlags(d.buildUpdateArgv(s, target, liveEnv, liveSecrets, liveMounts, liveNets, certSecrets, dnsPlan), portFlags)
	issued := issuedUpdate{at: time.Now()}
	issued.before, issued.beforeRead = d.updateStatus(ctx, target)
	if replicas, ok := d.DesiredReplicas(ctx, target); ok && replicas == 0 {
		issued.noPredecessor = true
	}
	res, err := d.docker(ctx, argv...)
	if err != nil {
		return "", err
	}
	if res.ExitCode != 0 {
		return "", fmt.Errorf("docker service update %s failed: %s", target, res.Combined())
	}
	d.rememberIssued(target, issued)
	return ApplyApplied, nil
}

func (d *Driver) waitDrained(ctx context.Context, service string, s ServiceSpec) error {
	oneWriter := slices.ContainsFunc(s.Volumes, func(v spec.VolumeSpec) bool { return v.Scope == spec.VolumePrivate })
	return d.waitDrainedFor(ctx, service, s, recreateDrainMargin, oneWriter)
}

// waitDrainedFor waits until no task of service runs any more, for the stop grace period and margin. After that it
// is an error only when it has to be so.
func (d *Driver) waitDrainedFor(ctx context.Context, service string, s ServiceSpec, margin time.Duration, must bool) error {
	grace := s.StopGracePeriod
	if grace <= 0 {
		grace = spec.DefaultStopGracePeriod
	}
	deadline := time.Now().Add(grace + margin)
	for {
		res, err := d.docker(ctx, "ps", "--quiet", "--filter", "label=com.docker.swarm.service.name="+service)
		if err == nil && res.ExitCode == 0 && strings.TrimSpace(res.Stdout) == "" {
			return nil
		}
		if time.Now().After(deadline) {
			if must {
				return fmt.Errorf("previous tasks of %s did not drain within %s; refusing to start second writer on private volume", service, grace+margin)
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(drainPollInterval):
		}
	}
}

type certSecretPair struct {
	CertSecret string
	KeySecret  string
}

func (d *Driver) ensureCertificateSecrets(ctx context.Context, s ServiceSpec) (certSecretPair, error) {
	if !s.Access.ServesTLS() {
		return certSecretPair{}, nil
	}
	names, certRes, serial := certificateSecretsOf(s)
	if certRes == nil {
		return certSecretPair{}, nil
	}
	if err := d.ensureSecret(ctx, names.CertSecret, serial, certRes.CertPEM); err != nil {
		return certSecretPair{}, err
	}
	if err := d.ensureSecret(ctx, names.KeySecret, serial, certRes.CertKey); err != nil {
		return certSecretPair{}, err
	}
	return names, nil
}

// certificateSecretsOf names the swarm secrets s's certificate is handed in, without creating them:
// the binding they hold and its serial. No binding names none.
func certificateSecretsOf(s ServiceSpec) (certSecretPair, *ResourceBinding, string) {
	if !s.Access.ServesTLS() {
		return certSecretPair{}, nil, ""
	}
	var certRes *ResourceBinding
	for i := range s.Resources {
		if s.Resources[i].Name == domain.CertificateResource && s.Resources[i].CertPEM != "" && s.Resources[i].CertKey != "" {
			certRes = &s.Resources[i]
			break
		}
	}
	if certRes == nil {
		return certSecretPair{}, nil, ""
	}
	serial := certRes.Values["SERIAL"]
	if serial == "" {
		serial = s.CertificateSerial
	}
	canonical := CanonicalSerial(serial)
	if canonical == "" {
		sum := sha256.Sum256([]byte(certRes.CertPEM + "\n" + certRes.CertKey))
		canonical = hex.EncodeToString(sum[:8])
	}
	if len(canonical) > 40 {
		canonical = canonical[:40]
	}
	return certSecretPair{
		CertSecret: fmt.Sprintf("qits-tls-%s-crt", canonical),
		KeySecret:  fmt.Sprintf("qits-tls-%s-key", canonical),
	}, certRes, serial
}

func (d *Driver) ensureSecret(ctx context.Context, name, serial, content string) error {
	ins, err := d.docker(ctx, "secret", "inspect", "--format", "{{.ID}}", name)
	if err == nil && ins.ExitCode == 0 && strings.TrimSpace(ins.Stdout) != "" {
		return nil
	}
	args := []string{"secret", "create"}
	if serial != "" {
		args = append(args, "--label", domain.LabelCertificateSerial+"="+serial)
	}
	args = append(args, name, "-")
	res, err := d.dockerStdin(ctx, content, args...)
	if err != nil {
		return err
	}
	if res.ExitCode != 0 && !strings.Contains(strings.ToLower(res.Combined()), "already exists") {
		return fmt.Errorf("docker secret create %s failed: %s", name, res.Combined())
	}
	return nil
}

func (d *Driver) inspectSecrets(ctx context.Context, service string) map[string]string {
	res, err := d.docker(ctx, "service", "inspect", "--format",
		"{{range .Spec.TaskTemplate.ContainerSpec.Secrets}}{{.SecretName}}|{{.File.Name}}{{println}}{{end}}", service)
	if err != nil || res.ExitCode != 0 {
		return nil
	}
	out := map[string]string{}
	for _, line := range strings.Split(res.Stdout, "\n") {
		name, target, ok := strings.Cut(strings.TrimSpace(line), "|")
		if ok && name != "" {
			out[name] = target
		}
	}
	return out
}

// inspectMounts maps each mount's target to its source; false when they cannot be read in full.
func (d *Driver) inspectMounts(ctx context.Context, service string) (map[string]string, bool) {
	res, err := d.docker(ctx, "service", "inspect", "--format",
		"{{range .Spec.TaskTemplate.ContainerSpec.Mounts}}{{.Source}}|{{.Target}}{{println}}{{end}}", service)
	if err != nil || res.ExitCode != 0 {
		return nil, false
	}
	out := map[string]string{}
	for _, line := range strings.Split(res.Stdout, "\n") {
		if line = strings.TrimSpace(line); line == "" {
			continue
		}
		src, dst, _ := strings.Cut(line, "|")
		if dst == "" {
			return nil, false
		}
		out[dst] = src
	}
	return out, true
}

// privateVolumeSource names the docker volume a private volume mounts: the one
// resolvePrivateVolumes chose for its target, else "<ApplicationName>-<name>".
func privateVolumeSource(s ServiceSpec, v spec.VolumeSpec, sources map[string]string) string {
	if src := sources[v.Target]; src != "" {
		return src
	}
	return ownPrivateVolume(s.ApplicationName, v)
}

// buildCreateArgv renders `docker service create`. privateSources maps a private
// volume's target to the volume it mounts (resolvePrivateVolumes).
func (d *Driver) buildCreateArgv(s ServiceSpec, target string, secrets certSecretPair, dns []string, privateSources map[string]string) []string {
	args := []string{"service", "create", "--detach", "--name", target}
	replicas := s.Replicas
	if replicas <= 0 {
		replicas = spec.DefaultReplicas
	}
	args = append(args, "--replicas", strconv.Itoa(replicas))
	args = append(args, "--no-resolve-image")
	if d.Cfg.RegistryAuth {
		args = append(args, "--with-registry-auth")
	}

	if s.Exposure != spec.ExposureIsolated && s.PlacementNetwork != "" {
		if aliases := networkAliases(s); len(aliases) == 0 {
			args = append(args, "--network", s.PlacementNetwork)
		} else {
			parts := []string{"name=" + s.PlacementNetwork}
			for _, a := range aliases {
				parts = append(parts, "alias="+a)
			}
			args = append(args, "--network", strings.Join(parts, ","))
		}
	}

	for _, ns := range dns {
		args = append(args, "--dns", ns)
	}

	args = append(args, "--restart-condition", "any", "--init")
	if s.Memory != "" {
		args = append(args, "--limit-memory", s.Memory)
	}
	for _, capName := range s.CapAdd {
		args = append(args, "--cap-add", capName)
	}
	for _, sysctl := range s.Sysctls {
		args = append(args, "--sysctl", sysctl)
	}

	// Bookkeeping labels on both service and task container.
	for _, kv := range bookkeepingLabels(s) {
		args = append(args, "--label", kv, "--container-label", kv)
	}
	// Service-only labels.
	addLabels, _ := serviceOnlyLabels(s)
	for _, kv := range addLabels {
		args = append(args, "--label", kv)
	}

	// Certificate secrets.
	if secrets.CertSecret != "" && secrets.KeySecret != "" {
		args = append(args,
			"--secret", fmt.Sprintf("source=%s,target=qits-tls.crt,uid=0,gid=0,mode=0440", secrets.CertSecret),
			"--secret", fmt.Sprintf("source=%s,target=qits-tls.key,uid=0,gid=0,mode=0440", secrets.KeySecret),
		)
	}

	// Health check & update/rollback policies.
	args = append(args, d.healthAndUpdateArgs(s, secrets.CertSecret != "")...)

	// Deployer env vars in exact canonical order.
	deployerEnvs := d.deployerEnvVars(s, secrets.CertSecret != "")
	for _, kv := range deployerEnvs {
		args = append(args, "--env", kv)
	}

	// Mounts (declared volumes first, then binds, deduped by target).
	seenTarget := map[string]bool{}
	var groups []string
	for _, v := range s.Volumes {
		if seenTarget[v.Target] {
			continue
		}
		seenTarget[v.Target] = true
		src := v.Name
		if v.Scope == spec.VolumePrivate {
			src = privateVolumeSource(s, v, privateSources)
		}
		m := fmt.Sprintf("type=volume,source=%s,target=%s", src, v.Target)
		if v.ReadOnly {
			m += ",readonly"
		}
		args = append(args, "--mount", m)
	}
	for _, b := range s.Binds {
		if seenTarget[b.Target] {
			continue
		}
		seenTarget[b.Target] = true
		m := fmt.Sprintf("type=bind,source=%s,target=%s", b.Source, b.Target)
		if b.ReadOnly {
			m += ",readonly"
		}
		args = append(args, "--mount", m)
		if b.Source == dockerSocketPath {
			if gid, ok := socketGID(socketStatPath); ok {
				groups = append(groups, gid)
			}
		}
	}

	// Published ports.
	pubMode := s.PublishMode
	if pubMode == "" {
		pubMode = spec.PublishModeHost
	}
	for _, p := range s.Publishes {
		proto := p.Protocol
		if proto == "" {
			proto = "tcp"
		}
		args = append(args, "--publish", fmt.Sprintf("published=%s,target=%d,protocol=%s,mode=%s", p.Published, p.Target, proto, pubMode))
	}
	for _, g := range groups {
		args = append(args, "--group", g)
	}

	// Settings/extras env overrides (sorted by key, appended last).
	extraKeys := sortedKeys(s.ExtraEnv)
	for _, k := range extraKeys {
		args = append(args, "--env", k+"="+s.ExtraEnv[k])
	}

	args = append(args, s.ImageRef)
	return args
}

func (d *Driver) buildUpdateArgv(s ServiceSpec, target string, liveEnv, liveSecrets, liveMounts map[string]string, liveNets map[string]bool, secrets certSecretPair, dnsPlan ResolverMovePlan) []string {
	return d.buildUpdateCommon(s, target, false, liveEnv, liveSecrets, liveMounts, liveNets, secrets, dnsPlan)
}

func (d *Driver) buildSelfUpdateArgv(s ServiceSpec, target string, liveEnv, liveSecrets, liveMounts map[string]string, liveNets map[string]bool, secrets certSecretPair, dnsPlan ResolverMovePlan) []string {
	return d.buildUpdateCommon(s, target, true, liveEnv, liveSecrets, liveMounts, liveNets, secrets, dnsPlan)
}

func (d *Driver) buildUpdateCommon(s ServiceSpec, target string, isSelf bool, liveEnv, liveSecrets, liveMounts map[string]string, liveNets map[string]bool, secrets certSecretPair, dnsPlan ResolverMovePlan) []string {
	args := []string{"service", "update", "--detach"}

	// Certificate secrets delta.
	if secrets.CertSecret != "" && secrets.KeySecret != "" {
		for existing := range liveSecrets {
			if existing != secrets.CertSecret && existing != secrets.KeySecret && strings.HasPrefix(existing, "qits-tls-") {
				args = append(args, "--secret-rm", existing)
			}
		}
		if _, ok := liveSecrets[secrets.CertSecret]; !ok {
			args = append(args, "--secret-add", fmt.Sprintf("source=%s,target=qits-tls.crt,uid=0,gid=0,mode=0440", secrets.CertSecret))
		}
		if _, ok := liveSecrets[secrets.KeySecret]; !ok {
			args = append(args, "--secret-add", fmt.Sprintf("source=%s,target=qits-tls.key,uid=0,gid=0,mode=0440", secrets.KeySecret))
		}
	} else if !s.Access.ServesTLS() {
		for existing := range liveSecrets {
			if strings.HasPrefix(existing, "qits-tls-") {
				args = append(args, "--secret-rm", existing)
			}
		}
	}

	// Missing binds + docker socket group.
	for _, b := range s.Binds {
		if _, ok := liveMounts[b.Target]; !ok {
			m := fmt.Sprintf("type=bind,source=%s,target=%s", b.Source, b.Target)
			if b.ReadOnly {
				m += ",readonly"
			}
			args = append(args, "--mount-add", m)
			if b.Source == dockerSocketPath {
				if gid, ok := socketGID(socketStatPath); ok {
					args = append(args, "--group-add", gid)
				}
			}
		}
	}

	// Service-only labels.
	addLabels, rmLabels := serviceOnlyLabels(s)
	for _, kv := range addLabels {
		args = append(args, "--label-add", kv)
	}
	for _, k := range rmLabels {
		args = append(args, "--label-rm", k)
	}

	replicas := s.Replicas
	if replicas <= 0 {
		replicas = spec.DefaultReplicas
	}
	args = append(args, "--no-resolve-image", "--image", s.ImageRef, "--replicas", strconv.Itoa(replicas))
	if d.Cfg.RegistryAuth {
		args = append(args, "--with-registry-auth")
	}

	// Bookkeeping labels on service and container.
	for _, kv := range bookkeepingLabels(s) {
		args = append(args, "--label-add", kv, "--container-label-add", kv)
	}

	args = append(args, d.healthAndUpdateArgs(s, secrets.CertSecret != "" || len(liveSecrets) > 0)...)
	args = append(args, "--init")
	if s.Memory != "" {
		args = append(args, "--limit-memory", s.Memory)
	} else if s.Undoes != nil && s.Undoes.Memory != "" {
		args = append(args, "--limit-memory", "0")
	}
	for _, target := range undoneMounts(s, liveMounts) {
		args = append(args, "--mount-rm", target)
	}
	for _, capName := range s.CapAdd {
		args = append(args, "--cap-add", capName)
	}
	for _, sysctl := range s.Sysctls {
		args = append(args, "--sysctl-add", sysctl)
	}

	// Env add/rm diff.
	stated := map[string]bool{}
	for _, kv := range d.deployerEnvVars(s, secrets.CertSecret != "" || len(liveSecrets) > 0) {
		k, _, _ := strings.Cut(kv, "=")
		stated[k] = true
		args = append(args, "--env-add", kv)
	}
	for _, k := range sortedKeys(s.ExtraEnv) {
		stated[k] = true
		args = append(args, "--env-add", k+"="+s.ExtraEnv[k])
	}
	// Always remove retired certificate env vars if present.
	for _, retired := range domain.RetiredCertificateKeys {
		if _, exists := liveEnv[retired]; exists {
			args = append(args, "--env-rm", retired)
		}
	}
	for _, k := range sortedKeys(liveEnv) {
		if stated[k] {
			continue
		}
		if KeptByDeployer(k) && !(s.ResourcesComplete && domain.LeavesWithItsResource(k)) {
			continue
		}
		if slices.Contains(domain.RetiredCertificateKeys, k) {
			continue
		}
		args = append(args, "--env-rm", k)
	}

	// Extra networks removal (and self-update placement move).
	for netName := range liveNets {
		if netName != s.PlacementNetwork {
			args = append(args, "--network-rm", netName)
		}
	}
	if isSelf && s.PlacementNetwork != "" && !liveNets[s.PlacementNetwork] {
		parts := []string{"name=" + s.PlacementNetwork}
		for _, a := range networkAliases(s) {
			parts = append(parts, "alias="+a)
		}
		args = append(args, "--network-add", strings.Join(parts, ","))
	}

	// Rolling DNS updates.
	if dnsPlan.Kind == ResolverMoveRolling || (isSelf && dnsPlan.Kind != ResolverMoveNone) {
		for _, rm := range dnsPlan.Removals {
			args = append(args, "--dns-rm", rm)
		}
		for _, add := range dnsPlan.Additions {
			args = append(args, "--dns-add", add)
		}
	}

	args = append(args, target)
	return args
}

// undoneMounts are the live mounts only the failed release declared: an update adds mounts and
// never removes one by itself, so a restore names them.
func undoneMounts(s ServiceSpec, liveMounts map[string]string) []string {
	if s.Undoes == nil {
		return nil
	}
	declared := map[string]bool{}
	for _, t := range mountTargets(s) {
		declared[t] = true
	}
	var out []string
	for _, t := range mountTargets(*s.Undoes) {
		if _, live := liveMounts[t]; live && !declared[t] && !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	return out
}

func mountTargets(s ServiceSpec) []string {
	var out []string
	for _, v := range s.Volumes {
		out = append(out, v.Target)
	}
	for _, b := range s.Binds {
		out = append(out, b.Target)
	}
	return out
}

func (d *Driver) healthAndUpdateArgs(s ServiceSpec, hasCert bool) []string {
	healthCmd := d.buildHealthCmd(s, hasCert)
	startPeriod := d.Cfg.HealthStartPeriod
	policy := d.policyOf(s)
	order, monitor, grace := policy.order, policy.monitor, policy.grace
	args := []string{
		"--health-cmd", healthCmd,
		"--health-interval", formatDockerDuration(d.Cfg.HealthInterval),
		"--health-retries", strconv.Itoa(d.Cfg.HealthRetries),
		"--health-start-period", formatDockerDuration(startPeriod),
		"--update-order", string(order),
		"--update-parallelism", "1",
		"--rollback-order", string(order),
		"--update-monitor", formatDockerDuration(monitor),
		"--update-failure-action", "rollback",
		"--stop-grace-period", formatDockerDuration(grace),
	}
	return args
}

func (d *Driver) policyOf(s ServiceSpec) updatePolicy {
	order := s.UpdateOrder
	if order == "" {
		order = spec.UpdateOrderStartFirst
	}
	monitor := d.Cfg.UpdateMonitor
	if isResolverApp(s.ApplicationName, s.Access.DNSResolver, d.Cfg.ResolverApplications) && monitor < d.Cfg.HealthStartPeriod {
		monitor = d.Cfg.HealthStartPeriod
	}
	grace := s.StopGracePeriod
	if grace <= 0 {
		grace = spec.DefaultStopGracePeriod
	}
	return updatePolicy{order: order, monitor: monitor, grace: grace}
}

func (d *Driver) buildHealthCmd(s ServiceSpec, hasCert bool) string {
	if s.HealthCmd != "" {
		return s.HealthCmd
	}
	hp := s.HealthPath
	if hp == "" {
		hp = "/q/health/ready"
	}
	plain := "curl -fsS http://localhost:8080" + hp
	tlsDisabled := strings.EqualFold(s.ExtraEnv["QITS_INGRESS_TLS_ENABLED"], "false")
	probesTLS := s.Access.ServesTLS() && hasCert && len(s.Access.ServedHosts) > 0 && !tlsDisabled
	if !probesTLS {
		return plain + " || exit 1"
	}
	host := s.Access.ServedHosts[0]
	if strings.HasPrefix(host, "*.") {
		return plain + " || exit 1" // no name to ask for: which hosts there are is in the service's table
	}
	port := 443
	for _, p := range s.Publishes {
		if p.Published == "443" && (p.Protocol == "" || p.Protocol == "tcp") {
			port = p.Target
			break
		}
	}
	authority := host
	if port != 443 {
		authority = fmt.Sprintf("%s:%d", host, port)
	}
	resolve := fmt.Sprintf(" --resolve %s:%d:127.0.0.1 https://%s", host, port, authority)
	if s.Access.PublicName {
		return plain + " && curl -sSk -o /dev/null --max-time 5" + resolve + "/ || exit 1"
	}
	return plain + " && curl -fsSk --max-time 5" + resolve + hp + " || exit 1"
}

func bookkeepingLabels(s ServiceSpec) []string {
	var out []string
	if s.EnvironmentID != "" {
		out = append(out, domain.LabelEnvironment+"="+s.EnvironmentID)
	}
	out = append(out,
		domain.LabelApplication+"="+s.ApplicationID,
		domain.LabelDeployment+"="+s.DeploymentID,
		domain.LabelAvailableOnEnv+"="+strconv.FormatBool(s.AvailableOnEnv),
		domain.LabelAppName+"="+s.ApplicationName,
	)
	return out
}

func serviceOnlyLabels(s ServiceSpec) (add []string, rm []string) {
	exp := s.Exposure
	if exp == "" {
		exp = spec.ExposurePublic
	}
	add = append(add, domain.LabelExposure+"="+string(exp))
	if s.specHash != "" {
		add = append(add, domain.LabelSpecHash+"="+s.specHash)
	}
	// The tasks an Apply starts are its own deployment's.
	rm = append(rm, domain.LabelTaskDeployment)
	if exp == spec.ExposureIsolated || s.PlacementNetwork == "" {
		rm = append(rm, domain.LabelPlacement)
	} else {
		add = append(add, domain.LabelPlacement+"="+s.PlacementNetwork)
	}
	port := s.Routing.UpstreamPort
	if port <= 0 {
		port = domain.DefaultUpstreamPort
	}
	add = append(add,
		domain.LabelHosts+"="+strings.Join(s.Routing.Hosts, ","),
		domain.LabelRoutes+"="+strings.Join(s.Routing.Routes, ","),
		domain.LabelUpstreamPort+"="+strconv.Itoa(port),
	)
	if s.Routing.ApiDocs != "" {
		add = append(add, domain.LabelApiDocs+"="+s.Routing.ApiDocs)
	} else {
		rm = append(rm, domain.LabelApiDocs)
	}
	if len(s.Routing.Navigation) > 0 {
		add = append(add, domain.LabelNavigation+"="+formatNavigationLabel(s.Routing.Navigation))
	} else {
		rm = append(rm, domain.LabelNavigation)
	}
	if s.Access.Ingress == spec.IngressDirect {
		add = append(add, domain.LabelIngress+"=direct")
	} else {
		rm = append(rm, domain.LabelIngress)
	}
	if s.Access.ServesTLS() {
		add = append(add, domain.LabelTLS+"="+string(s.Access.TLS))
		if s.Access.CertificateReload != "" {
			add = append(add, domain.LabelCertificateReload+"="+string(s.Access.CertificateReload))
		} else {
			rm = append(rm, domain.LabelCertificateReload)
		}
		if len(s.Access.ServedHosts) > 0 {
			add = append(add, domain.LabelServedHosts+"="+strings.Join(s.Access.ServedHosts, ","))
		} else {
			rm = append(rm, domain.LabelServedHosts)
		}
		if s.CertificateSerial != "" {
			add = append(add, domain.LabelCertificateSerial+"="+s.CertificateSerial)
		}
		// Note: when servesTLS && serial == "", keep existing certificate-serial label!
	} else {
		rm = append(rm, domain.LabelTLS, domain.LabelCertificateReload, domain.LabelServedHosts, domain.LabelCertificateSerial)
	}
	if s.Access.PublicName {
		add = append(add, domain.LabelPublicName+"=true")
		if s.PublicClaimDigest != "" {
			add = append(add, domain.LabelPublicClaims+"="+s.PublicClaimDigest)
		}
		if s.TrustAnchorsDigest != "" {
			add = append(add, domain.LabelTrustAnchors+"="+s.TrustAnchorsDigest)
		}
	} else {
		rm = append(rm, domain.LabelPublicName, domain.LabelPublicClaims, domain.LabelTrustAnchors)
	}
	// Only the application that may be the ingress has these, so that every other service is
	// updated as before.
	switch {
	case s.Access.PublicIngress:
		add = append(add, domain.LabelPublicIngress+"=true")
		rm = append(rm, domain.LabelPublicEndpoints) // of a deployer from before qits-5263
		if s.CertificateTemporary {
			add = append(add, domain.LabelCertificateTemporary+"=true")
		} else {
			rm = append(rm, domain.LabelCertificateTemporary)
		}
		if s.TrustAnchorsDigest != "" {
			add = append(add, domain.LabelTrustAnchors+"="+s.TrustAnchorsDigest)
			rm = slices.DeleteFunc(rm, func(l string) bool { return l == domain.LabelTrustAnchors })
		}
	case s.ApplicationName == spec.PublicIngressApplication:
		rm = append(rm, domain.LabelPublicIngress, domain.LabelPublicEndpoints, domain.LabelCertificateTemporary)
	}
	if s.Access.TakesHostFrom != "" {
		add = append(add, domain.LabelTakesHostFrom+"="+s.Access.TakesHostFrom)
	} else {
		rm = append(rm, domain.LabelTakesHostFrom)
	}
	return add, rm
}

// leftoverResourceKeys are the live resource keys an update of s removes because no binding of s
// states them: none unless s.ResourcesComplete. Sorted.
func (d *Driver) leftoverResourceKeys(s ServiceSpec, liveEnv map[string]string) []string {
	if !s.ResourcesComplete {
		return nil
	}
	stated := map[string]bool{}
	for _, kv := range d.deployerEnvVars(s, true) {
		k, _, _ := strings.Cut(kv, "=")
		stated[k] = true
	}
	var out []string
	for _, k := range sortedKeys(liveEnv) {
		if _, extra := s.ExtraEnv[k]; !stated[k] && !extra && domain.LeavesWithItsResource(k) {
			out = append(out, k)
		}
	}
	return out
}

// StagedEnvVars renders the deployer-owned environment variables for a service spec
// without extras, used by GET /deployments/api/settings/preview/{app}/{env}.
func (d *Driver) StagedEnvVars(s ServiceSpec, hasCert bool) []string {
	return d.deployerEnvVars(s, hasCert)
}

func (d *Driver) deployerEnvVars(s ServiceSpec, hasCert bool) []string {
	var out []string
	if s.EnvironmentName != "" {
		out = append(out, domain.EnvEnvironment+"="+s.EnvironmentName)
	}
	out = append(out, domain.EnvApplication+"="+s.ApplicationName)
	if s.Variant != "" {
		out = append(out, domain.EnvVariant+"="+s.Variant)
	}
	if d.Cfg.PlatformDomain != "" {
		out = append(out, domain.EnvDomain+"="+d.Cfg.PlatformDomain)
	}
	if s.TrustAnchorsPEM != "" {
		out = append(out, domain.EnvTrustAnchors+"="+s.TrustAnchorsPEM)
	}
	if s.Access.PublicName && s.PublicClaimTableJSON != "" {
		out = append(out, domain.EnvPublicClaimTable+"="+s.PublicClaimTableJSON)
	}
	if s.PublicEndpointHost != "" {
		out = append(out, domain.EnvPublicEndpointHost+"="+s.PublicEndpointHost,
			domain.EnvPublicEndpointPort+"="+strconv.Itoa(s.PublicEndpointPort))
	}
	envAttr := s.EnvironmentName
	if envAttr == "" {
		envAttr = "platform"
	}
	otelAttrs := fmt.Sprintf("service.version=%s,deployment.environment.name=%s,service.instance.id=%s",
		s.CommitSha, envAttr, s.ServiceName)
	// The value is percent-encoded, as the OTel list's values are, so a comma or an equals sign
	// cannot add an attribute; a uuid passes unchanged.
	if repo := strings.TrimSpace(s.RepositoryID); repo != "" {
		otelAttrs += ",qits.repository.id=" + strings.ReplaceAll(url.QueryEscape(repo), "+", "%20")
	}
	out = append(out,
		"OTEL_RESOURCE_ATTRIBUTES="+otelAttrs,
		"QUARKUS_OTEL_RESOURCE_ATTRIBUTES="+otelAttrs,
		"OTEL_SERVICE_NAME="+s.ApplicationName,
		"QUARKUS_OTEL_SERVICE_NAME="+s.ApplicationName,
	)
	if s.ApplicationName == "qits-oci-postgresql-private" && d.Cfg.PostgresAdminPass != "" {
		out = append(out, domain.EnvServerPassword+"="+d.Cfg.PostgresAdminPass)
	}
	if s.Access.ServesTLS() && hasCert {
		out = append(out,
			domain.EnvTLSCertFile+"=/run/secrets/qits-tls.crt",
			domain.EnvTLSKeyFile+"=/run/secrets/qits-tls.key",
		)
	}
	if s.Access.ServesTLS() && len(s.Access.ServedHosts) > 0 {
		out = append(out, domain.EnvServedHosts+"="+strings.Join(s.Access.ServedHosts, ","))
	}
	for _, rb := range s.Resources {
		upper := strings.ToUpper(strings.ReplaceAll(rb.Name, "-", "_"))
		for _, k := range sortedKeys(rb.Values) {
			if rb.Name == domain.CertificateResource && (k == "PEM" || k == "KEY") {
				continue
			}
			out = append(out, fmt.Sprintf("%s%s_%s=%s", domain.EnvResourcePrefix, upper, k, rb.Values[k]))
		}
	}
	return out
}

func formatDockerDuration(d time.Duration) string {
	if d%time.Second == 0 {
		return fmt.Sprintf("%ds", int64(d/time.Second))
	}
	return d.String()
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// aliasesQuery reads every network alias a service's spec declares.
const aliasesQuery = "{{range .Spec.TaskTemplate.Networks}}{{range .Aliases}}{{println .}}{{end}}{{end}}"

// networkAliases is what the placement network attachment declares: the spec's aliases, then
// the renamed_from predecessor's wire alias, so a dialer still holding the old address reaches
// the successor once the predecessor's service is gone.
func networkAliases(s ServiceSpec) []string {
	out := slices.Clone(s.Aliases)
	if pred := renamedPredecessor(s); pred != "" && s.EnvironmentName != "" {
		if old := domain.WireAlias(s.EnvironmentName, pred); !slices.Contains(out, old) {
			out = append(out, old)
		}
	}
	return out
}

// neededAliases are those that the service target has to have: without one it is created again. Its own
// name is none of them, as Swarm answers to that without an alias.
func neededAliases(s ServiceSpec, target string) []string {
	var wanted []string
	for _, a := range s.Aliases {
		if a != s.ServiceName && a != target {
			wanted = append(wanted, a)
		}
	}
	if pred := renamedPredecessor(s); pred != "" && s.TakesOverPredecessor && s.EnvironmentName != "" {
		wanted = append(wanted, domain.WireAlias(s.EnvironmentName, pred))
	}
	return wanted
}

// liveAliases are the aliases that a service has in its networks. False when docker does not say.
func (d *Driver) liveAliases(ctx context.Context, service string) ([]string, bool) {
	res, err := d.docker(ctx, "service", "inspect", "--format", aliasesQuery, service)
	if err != nil || res.ExitCode != 0 {
		return nil, false
	}
	return strings.Fields(res.Stdout), true
}

// missingAlias reports whether the live service lacks an alias it must answer to: one the spec
// declares, or the predecessor's wire alias when it takes over a live predecessor. Only a
// declared alias that is missing counts; an alias the live service carries that nothing declares
// is no reason to recreate. A service that declares none is not asked, and an inspect that
// cannot answer recreates nothing.
func (d *Driver) missingAlias(ctx context.Context, target string, s ServiceSpec) bool {
	wanted := neededAliases(s, target)
	if len(wanted) == 0 {
		return false
	}
	live, ok := d.liveAliases(ctx, target)
	if !ok {
		return false
	}
	for _, a := range wanted {
		if !slices.Contains(live, a) {
			d.log().Info("the live service lacks a declared alias, so it is recreated to gain it", "service", target, "alias", a)
			return true
		}
	}
	return false
}
