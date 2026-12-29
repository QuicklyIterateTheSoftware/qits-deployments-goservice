package swarm

// Keeping the running task when a release would change nothing (qits-4730).
//
// A release whose inputs did not change ships an image with the layers and runtime config of the one
// that already runs. Applying it anyway replaces every task only because the deployment id and the
// commit sha are part of the task template, which cuts every connection of a stop-first service.
// Apply therefore writes a fingerprint of everything else it asks for onto the service, and a
// release whose image content and fingerprint both match a converged service keeps its tasks: only
// the service label moves to the new deployment, which no task carries. Images are compared by
// their layers and runtime config, not by manifest digest: the image config carries BuildKit's
// inline build cache, which differs per build, so two builds of identical layers have different
// manifest digests (qits-4730).

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// SpecHash fingerprints what an Apply of s asks swarm to run: the whole service as a create
// renders it, with wantedDNS, but without the deployment id, the commit sha and the image, which
// KeepRunning compares by content. Any other change of a setting, secret, resource, limit, mount,
// port, label or replica count changes it.
func (d *Driver) SpecHash(s ServiceSpec, wantedDNS []string) string {
	s.DeploymentID, s.CommitSha, s.ImageRef, s.specHash = "", "", "", ""
	s.Undoes = nil
	names, _, _ := certificateSecretsOf(s)
	argv := d.buildCreateArgv(s, s.ServiceName, names, wantedDNS, s.PrivateVolumeSources)
	h := sha256.New()
	for _, a := range argv {
		h.Write([]byte(a))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// dnsFor is whether s is given the private resolver as its DNS, the servers it is given, and
// whether the upstream servers are missing.
func (d *Driver) dnsFor(ctx context.Context, s ServiceSpec) (wants bool, wanted []string, upstreamMissing bool) {
	wants = s.Exposure == spec.ExposurePrivate && !isResolverApp(s.ApplicationName, s.Access.DNSResolver, d.Cfg.ResolverApplications)
	if wants {
		wanted, upstreamMissing = d.WantedDNS(ctx)
	}
	return wants, wanted, upstreamMissing
}

// keepState is what KeepRunning reads of a live service.
type keepState struct {
	image, updateState, deployment, taskDeployment, specHash string
}

var keepStateFormat = "{{.Spec.TaskTemplate.ContainerSpec.Image}}|{{if .UpdateStatus}}{{.UpdateStatus.State}}{{end}}" +
	"|{{index .Spec.Labels " + strconv.Quote(domain.LabelDeployment) + "}}" +
	"|{{index .Spec.Labels " + strconv.Quote(domain.LabelTaskDeployment) + "}}" +
	"|{{index .Spec.Labels " + strconv.Quote(domain.LabelSpecHash) + "}}"

func (d *Driver) readKeepState(ctx context.Context, service string) (keepState, bool) {
	res, err := d.docker(ctx, "service", "inspect", "--format", keepStateFormat, service)
	if err != nil || res.ExitCode != 0 {
		return keepState{}, false
	}
	p := strings.Split(strings.TrimSpace(res.Stdout), "|")
	if len(p) != 5 {
		return keepState{}, false
	}
	for i := range p {
		p[i] = strings.TrimSpace(p[i])
	}
	return keepState{image: p[0], updateState: p[1], deployment: p[2], taskDeployment: p[3], specHash: p[4]}, true
}

// KeepRunning keeps the tasks of s's service when applying s would change nothing but its
// deployment id and commit sha: the service converged on its last update, it carries s's
// SpecHash, and its image has the layers and runtime config of s.ImageRef
// (not the manifest digest, which the inline build cache in the config changes per build). The service label then names s's deployment,
// and LabelTaskDeployment the deployment its tasks were started for, so ServesDeployment answers
// for s. It returns the deployment the service ran. A service deployed before the fingerprint was
// written has none, so it is applied once.
func (d *Driver) KeepRunning(ctx context.Context, s ServiceSpec) (string, bool) {
	if s.DeploymentID == "" || s.ImageRef == "" {
		return "", false
	}
	if _, away := d.away(s.ServiceName); away {
		return "", false // nodes-control compares, and keeps the tasks itself
	}
	target := s.ServiceName
	// While it cannot be told, the service is looked up by its name; no task is touched here.
	if self, _ := d.IsSelf(ctx, s.ServiceName); self {
		target, _ = d.SelfServiceName(ctx)
	}
	live, ok := d.readKeepState(ctx, target)
	if !ok || live.specHash == "" || live.deployment == "" || live.deployment == s.DeploymentID {
		return "", false
	}
	// An update that is under way, paused or rolled back is swarm's to settle, not to keep.
	if live.updateState != "" && live.updateState != "completed" {
		return "", false
	}
	_, wanted, _ := d.dnsFor(ctx, s)
	if live.specHash != d.SpecHash(s, wanted) {
		return "", false
	}
	// A resource key the deployment no longer declares is not in the fingerprint, so a service
	// that still carries one is applied to lose it (qits-5000).
	if s.ResourcesComplete {
		liveEnv, ok := d.InspectEnv(ctx, target)
		if !ok || len(d.leftoverResourceKeys(s, liveEnv)) > 0 {
			return "", false
		}
	}
	// Nor are the ports a refusal closed, or an update before qits-5069 left as they were.
	if !d.portsFollow(ctx, target, s) {
		return "", false
	}
	want := d.imageContentKey(ctx, s.ImageRef)
	if want == "" || want != d.imageContentKey(ctx, live.image) {
		return "", false
	}
	if !d.ServesDeployment(ctx, ServiceSpec{ServiceName: target, DeploymentID: live.deployment, Replicas: s.Replicas}) {
		return "", false
	}
	tasks := live.taskDeployment
	if tasks == "" {
		tasks = live.deployment
	}
	// Service labels only: the task template, and with it every task, stays as it is.
	res, err := d.docker(ctx, "service", "update", "--detach", "--no-resolve-image",
		"--label-add", domain.LabelDeployment+"="+s.DeploymentID,
		"--label-add", domain.LabelTaskDeployment+"="+tasks,
		target)
	if err != nil || res.ExitCode != 0 {
		d.log().Warn("could not relabel a service whose task is kept; it is applied instead", "service", target, "output", res.Combined())
		return "", false
	}
	d.log().Info("the release changes nothing the service runs, so its task is kept", "service", target,
		"deployment", s.DeploymentID, "previous", live.deployment, "image", s.ImageRef, "content", want)
	return live.deployment, true
}

// imageContentKey fingerprints the image ref names locally by what it runs: its uncompressed
// layers (diff ids), runtime config, os, architecture and variant. The manifest digest is left
// out on purpose, as are the config's history and BuildKit cache metadata, which differ per
// build. "" when the image cannot be inspected or has no layers.
func (d *Driver) imageContentKey(ctx context.Context, ref string) string {
	res, err := d.docker(ctx, "image", "inspect", "--format",
		"{{json .RootFS.Layers}}|{{json .Config}}|{{.Os}}|{{.Architecture}}|{{.Variant}}", ref)
	if err != nil || res.ExitCode != 0 {
		return ""
	}
	out := strings.TrimSpace(res.Stdout)
	if out == "" || strings.HasPrefix(out, "null|") || strings.HasPrefix(out, "[]|") {
		return ""
	}
	sum := sha256.Sum256([]byte(out))
	return hex.EncodeToString(sum[:])
}

// repositoryOf is an image reference without its tag and digest.
func repositoryOf(ref string) string {
	repo := ref
	if idx := strings.Index(repo, "@"); idx > 0 {
		repo = repo[:idx]
	}
	if lastSlash := strings.LastIndex(repo, "/"); lastSlash >= 0 {
		if colon := strings.Index(repo[lastSlash+1:], ":"); colon >= 0 {
			repo = repo[:lastSlash+1+colon]
		}
	} else if colon := strings.Index(repo, ":"); colon >= 0 {
		repo = repo[:colon]
	}
	return repo
}

// keptTaskDeployment is the deployment whose tasks run for s's deployment, when a release that
// changed nothing kept them: "" unless the service label names s's deployment.
func (d *Driver) keptTaskDeployment(ctx context.Context, s ServiceSpec) string {
	if _, away := d.away(s.ServiceName); away {
		return d.taskTemplateDeployment(ctx, s)
	}
	res, err := d.docker(ctx, "service", "inspect", "--format",
		"{{index .Spec.Labels "+strconv.Quote(domain.LabelDeployment)+"}}|{{index .Spec.Labels "+strconv.Quote(domain.LabelTaskDeployment)+"}}",
		s.ServiceName)
	if err != nil || res.ExitCode != 0 {
		return ""
	}
	dep, tasks, _ := strings.Cut(strings.TrimSpace(res.Stdout), "|")
	if strings.TrimSpace(dep) != s.DeploymentID {
		return ""
	}
	return strings.TrimSpace(tasks)
}
