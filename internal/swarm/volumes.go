package swarm

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// VolumeState is what the host answered about one named volume.
type VolumeState string

const (
	VolumePresent VolumeState = "PRESENT"
	VolumeAbsent  VolumeState = "ABSENT"
	// VolumeUnknown is a host that could not answer. It is never read as absent.
	VolumeUnknown VolumeState = "UNKNOWN"
)

// VolumeExists asks the host whether the named volume exists. `docker volume ls`
// filters by substring, so only an exact line is a match. A failed or refused
// call is VolumeUnknown with the host's own words as the detail.
func (d *Driver) VolumeExists(ctx context.Context, name string) (VolumeState, string) {
	res, err := d.docker(ctx, "volume", "ls", "--quiet", "--filter", "name="+name)
	if err != nil {
		return VolumeUnknown, err.Error()
	}
	if res.ExitCode != 0 {
		return VolumeUnknown, strings.TrimSpace(res.Combined())
	}
	for _, line := range strings.Split(res.Stdout, "\n") {
		if strings.TrimSpace(line) == name {
			return VolumePresent, ""
		}
	}
	return VolumeAbsent, ""
}

// ownPrivateVolume is the name the Java deployer gave a private volume, and the
// one every application that was never renamed mounts: "<application>-<name>".
func ownPrivateVolume(application string, v spec.VolumeSpec) string {
	return application + "-" + v.Name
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
// docker volume each declared private volume mounts. The result maps a target to
// its source and is what buildCreateArgv mounts.
//
//   - A volume the live service already mounts at the target (not a bind) is
//     kept as is, so a recreate never drops data for a new, empty volume.
//   - Without a rename it is "<application>-<name>", with no call to the host.
//   - Under a rename (renamed_from set and not the application itself) it follows
//     the Java deployer (qits-1772): the application's own volume if it exists;
//     else the predecessor's "<renamed_from>-<name>" if that exists (pinned, no
//     copy); else its own. A host that cannot answer fails the deployment
//     instead of guessing either way onto the wrong data.
func (d *Driver) resolvePrivateVolumes(ctx context.Context, s ServiceSpec, liveMounts map[string]string) (map[string]string, error) {
	out := map[string]string{}
	predecessor := renamedPredecessor(s)
	for _, v := range s.Volumes {
		if v.Scope != spec.VolumePrivate {
			continue
		}
		if _, done := out[v.Target]; done {
			continue
		}
		// A bind's source is an absolute path, never a volume to adopt.
		if live := liveMounts[v.Target]; live != "" && !strings.HasPrefix(live, "/") {
			out[v.Target] = live
			continue
		}
		if pre := s.PrivateVolumeSources[v.Target]; pre != "" {
			out[v.Target] = pre
			continue
		}
		own := ownPrivateVolume(s.ApplicationName, v)
		if predecessor == "" {
			out[v.Target] = own
			continue
		}
		pinned := ownPrivateVolume(predecessor, v)
		state, detail := d.VolumeExists(ctx, own)
		if state == VolumeUnknown {
			return nil, unknownVolume(s, own, detail)
		}
		if state == VolumePresent {
			d.log().Info(fmt.Sprintf("%s (renamed from %s) mounts its own volume %s: it exists, so %s is not pinned",
				s.ApplicationName, predecessor, own, pinned))
			out[v.Target] = own
			continue
		}
		state, detail = d.VolumeExists(ctx, pinned)
		if state == VolumeUnknown {
			return nil, unknownVolume(s, pinned, detail)
		}
		if state == VolumePresent {
			d.log().Info(fmt.Sprintf("%s (renamed from %s) mounts %s pinned to its predecessor: its own %s does not exist and the predecessor's does",
				s.ApplicationName, predecessor, pinned, own))
			out[v.Target] = pinned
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
// ServiceSpec.PrivateVolumeSources, and the volumes pinned to the renamed_from predecessor, which
// force a live rename's swap to stop the predecessor first.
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
			if src := sources[v.Target]; src == ownPrivateVolume(predecessor, v) && !slices.Contains(pinned, src) {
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
