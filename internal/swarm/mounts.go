package swarm

// What an update may take from a running service (qits-5906). A volume or bind that a release does not
// declare any more is dropped when its service is created again in Docker, and by every update of
// nodes-control, whose definitions are complete. The next task then starts without the data. So such an
// update is refused, unless the deployments.yml names the path in retired-mounts.

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// mountsOf maps the path of each mount that s declares to its source.
func mountsOf(s ServiceSpec, privateSources map[string]string) map[string]string {
	out := map[string]string{}
	for _, b := range s.Binds {
		out[b.Target] = b.Source
	}
	for _, v := range s.Volumes {
		out[v.Target] = v.Name
		if v.Scope == spec.VolumePrivate {
			out[v.Target] = privateVolumeSource(s, v, privateSources)
		}
	}
	return out
}

// requestedMounts is mountsOf for a request to nodes-control.
func requestedMounts(req nodescontrol.Request) map[string]string {
	out := map[string]string{}
	for _, b := range req.Binds {
		out[b.Path] = b.Source
	}
	for _, v := range req.Volumes {
		out[v.Path] = v.Name
	}
	return out
}

// refuseDroppedMounts is an error when service, which mounts live, would lose one of those with next in their
// place. What a deployment puts back is as it was before, and is not asked.
func (d *Driver) refuseDroppedMounts(ctx context.Context, s ServiceSpec, service string, live, next map[string]string) error {
	if s.PutsBack {
		return nil
	}
	var dropped []string
	for _, path := range sortedKeys(live) {
		// Without a source it is no named volume and no bind.
		if live[path] != "" && next[path] != live[path] && !slices.Contains(s.RetiredMounts, path) {
			dropped = append(dropped, path)
		}
	}
	if len(dropped) == 0 {
		return nil
	}
	labels, read := d.serviceLabels(ctx, service)
	if !read {
		return fmt.Errorf("the labels of the live service %s could not be read; it was not changed", service)
	}
	if labels[domain.LabelDeployment] == "" {
		// Whoever started it by hand may have mounted what a deployment hands it in another way, such as its
		// certificate. What it writes to is kept here too.
		written, read := d.writableMounts(ctx, service)
		if !read {
			return fmt.Errorf("the mounts of the live service %s could not be read; it was not changed", service)
		}
		dropped = slices.DeleteFunc(dropped, func(path string) bool { return !written[path] })
	}
	if len(dropped) == 0 {
		return nil
	}
	said := make([]string, len(dropped))
	for i, path := range dropped {
		said[i] = live[path] + " at " + path
		if other := next[path]; other != "" {
			said[i] += " (for " + other + ")"
		}
	}
	return fmt.Errorf("%s would lose what it mounts now: %s. It was not changed. If that is meant, say `retired-mounts: %s` in the deployments.yml of the release",
		service, strings.Join(said, ", "), strings.Join(dropped, ", "))
}

func (d *Driver) writableMounts(ctx context.Context, service string) (map[string]bool, bool) {
	res, err := d.docker(ctx, "service", "inspect", "--format",
		"{{range .Spec.TaskTemplate.ContainerSpec.Mounts}}{{if not .ReadOnly}}{{.Target}}{{println}}{{end}}{{end}}", service)
	if err != nil || res.ExitCode != 0 {
		return nil, false
	}
	out := map[string]bool{}
	for _, path := range strings.Fields(res.Stdout) {
		out[path] = true
	}
	return out, true
}

// leavingMounts are the live mounts that an update has to name, since it never removes one by itself: those that
// the release retires, and for a restore those that only the failed release declared.
func leavingMounts(s ServiceSpec, live map[string]string) []string {
	leaving := slices.Clone(s.RetiredMounts)
	if s.Undoes != nil {
		leaving = append(leaving, mountTargets(*s.Undoes)...)
	}
	var out []string
	for _, path := range leaving {
		if _, mounted := live[path]; mounted && !slices.Contains(mountTargets(s), path) && !slices.Contains(out, path) {
			out = append(out, path)
		}
	}
	return out
}
