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

// droppedMounts reports the mounts of live that next would drop or replace, excluding paths in
// s.RetiredMounts (and read-only mounts when service was started by hand).
func (d *Driver) droppedMounts(ctx context.Context, s ServiceSpec, service string, live, next map[string]string) (said, paths []string, err error) {
	if s.PutsBack {
		return nil, nil, nil
	}
	var dropped []string
	for _, path := range sortedKeys(live) {
		// Without a source it is no named volume and no bind.
		if live[path] != "" && next[path] != live[path] && !slices.Contains(s.RetiredMounts, path) {
			dropped = append(dropped, path)
		}
	}
	if len(dropped) == 0 {
		return nil, nil, nil
	}
	labels, read := d.serviceLabels(ctx, service)
	if !read {
		return nil, nil, fmt.Errorf("the labels of the live service %s could not be read; it was not changed", service)
	}
	if labels[domain.LabelDeployment] == "" {
		// Whoever started it by hand may have mounted what a deployment hands it in another way, such as its
		// certificate. What it writes to is kept here too.
		written, read := d.writableMounts(ctx, service)
		if !read {
			return nil, nil, fmt.Errorf("the mounts of the live service %s could not be read; it was not changed", service)
		}
		dropped = slices.DeleteFunc(dropped, func(path string) bool { return !written[path] })
	}
	if len(dropped) == 0 {
		return nil, nil, nil
	}
	said = make([]string, len(dropped))
	for i, path := range dropped {
		said[i] = live[path] + " at " + path
		if other := next[path]; other != "" {
			said[i] += " (for " + other + ")"
		}
	}
	return said, dropped, nil
}

// refuseDroppedMounts is an error when service, which mounts live, would lose one of those with next in their
// place. What a deployment puts back is as it was before, and is not asked.
func (d *Driver) refuseDroppedMounts(ctx context.Context, s ServiceSpec, service string, live, next map[string]string) error {
	said, dropped, err := d.droppedMounts(ctx, s, service, live, next)
	if err != nil {
		return err
	}
	if len(dropped) == 0 {
		return nil
	}
	return fmt.Errorf("%s would lose what it mounts now: %s. It was not changed. If that is meant, say `retired-mounts: %s` in the deployments.yml of the release",
		service, strings.Join(said, ", "), strings.Join(dropped, ", "))
}

// RefuseDroppedPredecessorMounts refuses a rename whose successor s would leave behind a volume or
// bind that predecessorService still mounts.
func (d *Driver) RefuseDroppedPredecessorMounts(ctx context.Context, s ServiceSpec, predecessorService string) error {
	live := d.LiveName(ctx, predecessorService)
	if !d.ServiceExists(ctx, live) {
		if d.ServiceGone(ctx, predecessorService) {
			return nil
		}
		return fmt.Errorf("docker did not say whether the predecessor service %s is there; nothing was changed", predecessorService)
	}
	predMounts, read := d.inspectMounts(ctx, live)
	if !read {
		return fmt.Errorf("the mounts of the live service %s could not be read; it was not changed", live)
	}
	return d.refuseDroppedMounts(ctx, s, live, predMounts, mountsOf(s, s.PrivateVolumeSources))
}

// DroppedMounts reports the mounts of the live service that s would drop or replace. Empty when the
// service is gone. An error means Docker could not answer or the service's mounts or labels could not
// be read.
func (d *Driver) DroppedMounts(ctx context.Context, s ServiceSpec, service string) (said, paths []string, err error) {
	liveName := d.LiveName(ctx, service)
	if !d.ServiceExists(ctx, liveName) {
		if d.ServiceGone(ctx, service) {
			return nil, nil, nil
		}
		return nil, nil, fmt.Errorf("docker did not say whether the live service %s is there", service)
	}
	liveMounts, read := d.inspectMounts(ctx, liveName)
	if !read {
		return nil, nil, fmt.Errorf("the mounts of the live service %s could not be read", liveName)
	}
	sources, err := d.resolvePrivateVolumes(ctx, s, liveMounts)
	if err != nil {
		return nil, nil, err
	}
	return d.droppedMounts(ctx, s, liveName, liveMounts, mountsOf(s, sources))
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
