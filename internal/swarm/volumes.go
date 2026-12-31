package swarm

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// VolumeState is what the machines of the swarm have of one named volume.
type VolumeState string

const (
	VolumePresent VolumeState = "PRESENT"
	VolumeAbsent  VolumeState = "ABSENT"
	// VolumeUnknown is that a machine did not say. It is never read as absent.
	VolumeUnknown VolumeState = "UNKNOWN"
)

// ownPrivateVolume is the name the Java deployer gave a private volume, and the
// one every application that was never renamed mounts: "<application>-<name>".
func ownPrivateVolume(application string, v spec.VolumeSpec) string {
	return application + "-" + v.Name
}

// directorySource is the managed host path nodes-control resolves for a service directory.
func directorySource(project, component, name string) string {
	return "/srv/" + project + "/" + component + "/" + name
}

// privateMountSource names what a private volume mounts: the source resolvePrivateVolumes chose
// for its target (either a preserved legacy Docker volume or a /srv/<project>/<component>/<name>
// path), else /srv/<project>/<component>/<name> when project and component are known, else the
// legacy "<ApplicationName>-<name>" volume.
func privateMountSource(s ServiceSpec, v spec.VolumeSpec, sources map[string]string) string {
	if src := sources[v.Target]; src != "" {
		return src
	}
	if s.ProjectSlug != "" && s.Component != "" {
		return directorySource(s.ProjectSlug, s.Component, v.Name)
	}
	return ownPrivateVolume(s.ApplicationName, v)
}

// renamedPredecessor is the application a private volume may be pinned to: the
// declared renamed_from, or "" when there is no rename to follow.
func renamedPredecessor(s ServiceSpec) string {
	from := strings.TrimSpace(s.RenamedFrom)
	if from == "" || from == s.ApplicationName {
		return ""
	}
	return from
}

// resolvePrivateVolumes decides, before a service is created or recreated, which
// source each declared private volume mounts. The result maps a target to its
// source: either a legacy Docker named volume (preserved on unmigrated services
// until explicit cutover) or /srv/<project>/<component>/<name>.
//
//   - A Docker volume the live service already mounts at the target (not a bind)
//     is kept as is unless CutoverStorage is set, so ordinary redeploys never
//     swap live data for an empty directory.
//   - Otherwise, when ProjectSlug and Component are set, new services and
//     already-migrated services default to /srv/<project>/<component>/<name>.
//   - Under a rename (renamed_from set and not the application itself), any
//     existing legacy Docker volume (own or predecessor's) is still honored so
//     an unmigrated service does not lose data on rename; if neither exists, it
//     uses /srv/<project>/<component>/<name> when project and component are set.
func (d *Driver) resolvePrivateVolumes(ctx context.Context, s ServiceSpec, liveMounts map[string]string) (map[string]string, error) {
	out := map[string]string{}
	predecessor := renamedPredecessor(s)
	hasDirIdentity := s.ProjectSlug != "" && s.Component != ""
	for _, v := range s.Volumes {
		if v.Scope != spec.VolumePrivate {
			continue
		}
		if _, done := out[v.Target]; done {
			continue
		}
		// A live Docker named volume is preserved until explicit cutover.
		if live := liveMounts[v.Target]; live != "" && !strings.HasPrefix(live, "/") && !s.CutoverStorage {
			out[v.Target] = live
			continue
		}
		if pre := s.PrivateVolumeSources[v.Target]; pre != "" && (!s.CutoverStorage || strings.HasPrefix(pre, "/")) {
			out[v.Target] = pre
			continue
		}
		if s.CutoverStorage && hasDirIdentity {
			out[v.Target] = directorySource(s.ProjectSlug, s.Component, v.Name)
			continue
		}
		own := ownPrivateVolume(s.ApplicationName, v)
		if predecessor == "" {
			if hasDirIdentity {
				out[v.Target] = directorySource(s.ProjectSlug, s.Component, v.Name)
			} else {
				out[v.Target] = own
			}
			continue
		}
		pinned := ownPrivateVolume(predecessor, v)
		state, detail := d.volumeExistsFor(ctx, s.ServiceName, own)
		if state == VolumeUnknown {
			return nil, unknownVolume(s, own, detail)
		}
		if state == VolumePresent {
			d.log().Info(fmt.Sprintf("%s (renamed from %s) mounts its own volume %s: it exists, so %s is not pinned",
				s.ApplicationName, predecessor, own, pinned))
			out[v.Target] = own
			continue
		}
		state, detail = d.volumeExistsFor(ctx, s.ServiceName, pinned)
		if state == VolumeUnknown {
			return nil, unknownVolume(s, pinned, detail)
		}
		if state == VolumePresent {
			d.log().Info(fmt.Sprintf("%s (renamed from %s) mounts %s pinned to its predecessor: its own %s does not exist and the predecessor's does",
				s.ApplicationName, predecessor, pinned, own))
			out[v.Target] = pinned
			continue
		}
		if hasDirIdentity {
			dir := directorySource(s.ProjectSlug, s.Component, v.Name)
			d.log().Info(fmt.Sprintf("%s (renamed from %s) mounts managed directory %s",
				s.ApplicationName, predecessor, dir))
			out[v.Target] = dir
			continue
		}
		d.log().Info(fmt.Sprintf("%s (renamed from %s) mounts its own volume %s: neither it nor the predecessor's %s exists",
			s.ApplicationName, predecessor, own, pinned))
		out[v.Target] = own
	}
	return out, nil
}

func unknownVolume(s ServiceSpec, volume, detail string) error {
	return fmt.Errorf("could not tell whether the volume %s exists, which decides whether %s (renamed_from: %s) mounts its own private volume or its predecessor's; nothing was deployed: %s",
		volume, s.ApplicationName, strings.TrimSpace(s.RenamedFrom), detail)
}

// ResolvePrivateVolumes is the deployment's own call of the resolution above, made once before
// anything is provisioned, pulled or stopped (qits-4310 cutover step 3): a host that cannot answer
// fails the deployment while nothing has moved. It returns the sources by target, for
// ServiceSpec.PrivateVolumeSources, and the volumes/directories shared with the renamed_from
// predecessor, which force a live rename's swap to stop the predecessor first.
func (d *Driver) ResolvePrivateVolumes(ctx context.Context, s ServiceSpec) (map[string]string, []string, error) {
	sources, err := d.resolvePrivateVolumes(ctx, s, nil)
	if err != nil {
		return nil, nil, err
	}
	var pinned []string
	if predecessor := renamedPredecessor(s); predecessor != "" {
		for _, v := range s.Volumes {
			if v.Scope != spec.VolumePrivate {
				continue
			}
			src := sources[v.Target]
			if (src == ownPrivateVolume(predecessor, v) || strings.HasPrefix(src, "/srv/")) && !slices.Contains(pinned, src) {
				pinned = append(pinned, src)
			}
		}
	}
	return sources, pinned, nil
}

// PredecessorVolumeSources maps each private volume of s to the predecessor's own
// "<predecessor>-<name>": what a restored predecessor mounts, whichever way the successor's
// volumes resolved.
func PredecessorVolumeSources(predecessor string, volumes []spec.VolumeSpec) map[string]string {
	out := map[string]string{}
	for _, v := range volumes {
		if v.Scope == spec.VolumePrivate {
			out[v.Target] = ownPrivateVolume(predecessor, v)
		}
	}
	return out
}

// ResolvePredecessorVolumeSources maps each private volume of a restored predecessor to its
// existing legacy Docker volume if one is present on the swarm, otherwise to its managed
// /srv/<project>/<component>/<name> directory when project and component are known.
func (d *Driver) ResolvePredecessorVolumeSources(ctx context.Context, service, predecessor, project, component string, volumes []spec.VolumeSpec) map[string]string {
	if project == "" || component == "" {
		return PredecessorVolumeSources(predecessor, volumes)
	}
	out := map[string]string{}
	for _, v := range volumes {
		if v.Scope != spec.VolumePrivate {
			continue
		}
		legacy := ownPrivateVolume(predecessor, v)
		if d != nil {
			if state, _ := d.volumeExistsFor(ctx, service, legacy); state == VolumePresent {
				out[v.Target] = legacy
				continue
			}
		}
		out[v.Target] = directorySource(project, component, v.Name)
	}
	return out
}
