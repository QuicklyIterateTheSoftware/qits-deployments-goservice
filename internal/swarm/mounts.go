package swarm

// What an update may take from a running service (qits-5906). A volume or bind that a release does not
// declare any more is dropped by every update, as a definition at nodes-control is complete. The next task then starts without the data. So such an
// update is refused, unless the deployments.yml names the path in retired-mounts.

import (
	"context"
	"fmt"
	"maps"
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
			out[v.Target] = privateMountSource(s, v, privateSources)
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
	if req.Project != "" && req.Component != "" {
		for _, d := range req.Directories {
			out[d.Path] = directorySource(req.Project, req.Component, d.Name)
		}
	}
	return out
}

// droppedMounts reports the mounts of live that next would drop or replace, excluding paths in s.RetiredMounts. byHand
// says that live was started by hand: whoever did may have mounted what a deployment hands it in another way, such as
// its certificate, so only what it writes to is kept then.
func droppedMounts(s ServiceSpec, byHand bool, live map[string]mount, next map[string]string) (said, paths []string) {
	if s.PutsBack {
		return nil, nil
	}
	for _, path := range slices.Sorted(maps.Keys(live)) {
		had := live[path]
		// Without a source it is no named volume and no bind.
		if had.source == "" || next[path] == had.source || slices.Contains(s.RetiredMounts, path) || byHand && had.readOnly {
			continue
		}
		// An explicit storage cutover replaces a Docker named volume with a /srv managed directory at the same path.
		if s.CutoverStorage && !strings.HasPrefix(had.source, "/") && strings.HasPrefix(next[path], "/srv/") {
			continue
		}
		text := had.source + " at " + path
		if other := next[path]; other != "" {
			text += " (for " + other + ")"
		}
		said, paths = append(said, text), append(paths, path)
	}
	return said, paths
}

// refuseDroppedMounts is an error when service, which mounts live, would lose one of those with next in their
// place. What a deployment puts back is as it was before, and is not asked.
func refuseDroppedMounts(s ServiceSpec, service string, byHand bool, live map[string]mount, next map[string]string) error {
	said, paths := droppedMounts(s, byHand, live, next)
	if len(paths) == 0 {
		return nil
	}
	return wouldLose(service, said, paths)
}

func wouldLose(service string, said, paths []string) error {
	return fmt.Errorf("%s would lose what it mounts now: %s. It was not changed. If that is meant, say `retired-mounts: %s` in the deployments.yml of the release",
		service, strings.Join(said, ", "), strings.Join(paths, ", "))
}

// refuseLosses is refuseDroppedMounts for a service of which only a comparison says what it mounts: one with the label
// of nodes-control that it has no request for.
func refuseLosses(s ServiceSpec, service string, c nodescontrol.Comparison) error {
	if s.PutsBack {
		return nil
	}
	if c.Found == nil {
		return notKnown{fmt.Errorf("what %s mounts now is not known, so it was not changed", service)}
	}
	var paths []string
	for _, ch := range c.Changes {
		if (ch.Field == "volumes" || ch.Field == "binds" || ch.Field == "directories") && ch.Change != "added" && ch.Name != nil && !slices.Contains(s.RetiredMounts, *ch.Name) {
			paths = append(paths, *ch.Name)
		}
	}
	if len(paths) == 0 {
		return nil
	}
	return wouldLose(service, paths, paths)
}

// RefuseDroppedPredecessorMounts refuses a rename whose successor s would leave behind a volume or
// bind that predecessorService still mounts.
func (d *Driver) RefuseDroppedPredecessorMounts(ctx context.Context, s ServiceSpec, predecessorService string) error {
	live, byHand, there, err := d.liveMounts(ctx, predecessorService)
	if err != nil || !there {
		return err
	}
	return refuseDroppedMounts(s, d.LiveName(ctx, predecessorService), byHand, live, mountsOf(s, s.PrivateVolumeSources))
}

// DroppedMounts reports the mounts of the live service that s would drop or replace. Empty when the
// service is gone. An error means that it is not known.
func (d *Driver) DroppedMounts(ctx context.Context, s ServiceSpec, service string) (said, paths []string, err error) {
	live, byHand, there, err := d.liveMounts(ctx, service)
	if err != nil || !there {
		return nil, nil, err
	}
	sources, err := d.resolvePrivateVolumes(ctx, s, sourcesOf(live))
	if err != nil {
		return nil, nil, err
	}
	said, paths = droppedMounts(s, byHand, live, mountsOf(s, sources))
	return said, paths, nil
}

// liveMounts is what a service, or its hand-started copy, mounts, and whether no deployment made it.
func (d *Driver) liveMounts(ctx context.Context, service string) (live map[string]mount, byHand, there bool, err error) {
	if _, _, err := d.lookPatiently(ctx, service); err != nil {
		return nil, false, false, err
	}
	name := d.LiveName(ctx, service)
	f, there, err := d.find(ctx, name)
	if err != nil || !there {
		return nil, false, there, err
	}
	svc, err := d.inspected(ctx, name)
	if err != nil {
		return nil, false, true, fmt.Errorf("the mounts of the live service %s are not known: %w", name, err)
	}
	return mountsIn(svc.Inspect), f.labels()[domain.LabelDeployment] == "", true, nil
}
