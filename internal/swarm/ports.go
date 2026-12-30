package swarm

// The published ports of a service (qits-5069).

import (
	"cmp"
	"fmt"
	"strconv"

	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// port is one published port of a service.
type port struct {
	published, target int
	protocol, mode    string
}

// key is <published>/<protocol>, as spec.PublishSpec.PortKey.
func (p port) key() string { return strconv.Itoa(p.published) + "/" + p.protocol }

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
