package swarm

// qits-5069: the published ports of a running service follow its deployed release.

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// port is one published port of a service.
type port struct {
	published, target int
	protocol, mode    string
}

func (p port) String() string {
	return fmt.Sprintf("published=%d,target=%d,protocol=%s,mode=%s", p.published, p.target, p.protocol, p.mode)
}

// key is <published>/<protocol>, as spec.PublishSpec.PortKey.
func (p port) key() string { return strconv.Itoa(p.published) + "/" + p.protocol }

// removal is what docker's --publish-rm goes by: it takes every published port with this container
// port, protocol and mode, whatever the published port is. The mode has to be stated, since docker
// takes a removal without it, <target>/<protocol>, for one of an ingress port and leaves the host
// port open without an error (updatePorts and PortOpt of docker/cli).
func (p port) removal() string {
	return fmt.Sprintf("target=%d,protocol=%s,mode=%s", p.target, p.protocol, p.mode)
}

// endpointSpec is .Spec.EndpointSpec of a service.
type endpointSpec struct {
	Ports []struct {
		Protocol, PublishMode     string
		TargetPort, PublishedPort int
	}
}

func parsePorts(raw string) ([]port, error) {
	var ep endpointSpec
	if err := json.Unmarshal([]byte(raw), &ep); err != nil {
		return nil, err
	}
	var out []port
	for _, p := range ep.Ports {
		out = append(out, port{p.PublishedPort, p.TargetPort, cmp.Or(p.Protocol, "tcp"), cmp.Or(p.PublishMode, string(spec.PublishModeIngress))})
	}
	return out, nil
}

const portsFormat = "{{json .Spec.EndpointSpec}}"

// livePorts is what service publishes; false when docker does not say.
func (d *Driver) livePorts(ctx context.Context, service string) ([]port, bool) {
	res, err := d.docker(ctx, "service", "inspect", "--format", portsFormat, service)
	if err != nil || res.ExitCode != 0 {
		return nil, false
	}
	ports, err := parsePorts(res.Stdout)
	return ports, err == nil
}

// portsOf is what s publishes.
func portsOf(s ServiceSpec) ([]port, error) {
	var out []port
	for _, p := range s.Publishes {
		published, err := strconv.Atoi(p.Published)
		if err != nil {
			return nil, fmt.Errorf("the published port %q is not a number", p.Published)
		}
		out = append(out, port{published, p.Target, cmp.Or(p.Protocol, "tcp"), cmp.Or(string(s.PublishMode), string(spec.PublishModeHost))})
	}
	return out, nil
}

// changePorts are the flags of an update that makes have want, nil when they are the same: docker
// then leaves the ports as they are. entangled are the ports of want that docker would close with
// one that goes, and cannot open again in the same update.
func changePorts(have, want []port) (args []string, entangled []port) {
	var removals []string
	for _, h := range have {
		if !slices.Contains(want, h) && !slices.Contains(removals, h.removal()) {
			removals = append(removals, h.removal())
			args = append(args, "--publish-rm", h.removal())
		}
	}
	for _, w := range want {
		switch {
		case !slices.Contains(have, w):
			args = append(args, "--publish-add", w.String())
		case slices.Contains(removals, w.removal()):
			entangled = append(entangled, w)
		}
	}
	return args, entangled
}

// portsFollow reports whether the live service publishes exactly what s does.
func (d *Driver) portsFollow(ctx context.Context, service string, s ServiceSpec) bool {
	want, err := portsOf(s)
	have, ok := d.livePorts(ctx, service)
	if err != nil || !ok {
		return false
	}
	args, _ := changePorts(have, want)
	return len(args) == 0
}

// withFlags puts flags before the service that argv, an update, names last.
func withFlags(argv, flags []string) []string {
	return slices.Insert(argv, len(argv)-1, flags...)
}

// ClosePort stops publishing the port <published>/<protocol> of a running service, which replaces its
// task and changes nothing else. The old task goes first, and a new one that fails is not rolled back:
// either would leave the port open. The fingerprint goes, so that the next deployment is applied. The
// next update states the order and the failure action again.
func (d *Driver) ClosePort(ctx context.Context, service, key string) error {
	have, ok := d.livePorts(ctx, service)
	if !ok {
		return fmt.Errorf("the published ports of %s could not be read", service)
	}
	want := slices.DeleteFunc(slices.Clone(have), func(p port) bool { return p.key() == key })
	flags, entangled := changePorts(have, want)
	if len(flags) == 0 {
		return nil
	}
	update := func(flags []string) error {
		argv := withFlags([]string{"service", "update", "--detach", "--no-resolve-image", "--update-order", string(spec.UpdateOrderStopFirst),
			"--update-failure-action", "continue", "--label-rm", domain.LabelSpecHash, service}, flags)
		res, err := d.docker(ctx, argv...)
		if err != nil {
			return err
		}
		if res.ExitCode != 0 {
			return fmt.Errorf("docker service update %s failed: %s", service, strings.TrimSpace(res.Combined()))
		}
		return nil
	}
	if err := update(flags); err != nil || len(entangled) == 0 {
		return err
	}
	flags = nil
	for _, p := range entangled {
		flags = append(flags, "--publish-add", p.String())
	}
	return update(flags)
}
