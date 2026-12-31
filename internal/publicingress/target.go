package publicingress

import "qits.wohlben.eu/qits-deployments-goservice/internal/names"

// nodesProject is the project that names the machines: public.<node>.nodes.<domain> are the public
// addresses an admin recorded for one (nodes-control-goservice).
const nodesProject = "nodes"

// Target is what the public hosts point to: the public name of node, or the platform host without one.
func (s *Service) Target(node string) string {
	return s.target(node)
}

// target is what the public hosts point to: the public name of node, or the platform host without one.
func (s *Service) target(node string) string {
	if node == "" {
		return names.NodeHost + "." + s.Domain
	}
	return "public." + node + "." + nodesProject + "." + s.Domain
}
