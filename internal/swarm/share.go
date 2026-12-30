package swarm

// What a service needs in the swarm of another node (qits-5936). The network of the platform is not there, nor the service
// that answers DNS in it. Its network is the one that its node shares, and it asks the DNS of the platform over the network
// of the nodes: at the first address of the network that the platform's own node shares (nodes-control, contract, section 19).

import (
	"context"
	"fmt"
	"net/netip"
	"slices"

	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
)

// shares are the networks that the nodes share. An error is ErrNotKnown while nodes-control does not answer.
func (d *Driver) shares(ctx context.Context) (out []nodescontrol.Share, err error) {
	err = d.ask(ctx, d.Nodes.Pace, func() (err error) { out, err = d.Nodes.Client.Shares(ctx); return err })
	return out, err
}

// shareOf is the network that the nodes of a swarm share. Two are no answer.
func shareOf(swarm nodescontrol.Swarm, shares []nodescontrol.Share) (nodescontrol.Share, error) {
	var found []nodescontrol.Share
	for _, s := range shares {
		if slices.ContainsFunc(swarm.Nodes, func(n nodescontrol.SwarmNode) bool { return n.Node != nil && n.Node.ID == s.Node.ID }) {
			found = append(found, s)
		}
	}
	switch len(found) {
	case 0:
		return nodescontrol.Share{}, fmt.Errorf("%s shares no network, so nobody could reach a service there (`qits nodes shares set`)", swarm.NodeName())
	case 1:
		return found[0], nil
	}
	return nodescontrol.Share{}, fmt.Errorf("the nodes %s share several networks, and which one is meant is not known", swarm.NodeName())
}

// networkThere is the network for a service in another swarm.
func networkThere(there nodescontrol.Swarm, shares []nodescontrol.Share) (string, error) {
	share, err := shareOf(there, shares)
	return share.Network, err
}

// serversThere are the DNS servers of a private service in another swarm: the DNS of the platform, then those of the
// machine there.
func (d *Driver) serversThere(own, there nodescontrol.Swarm, shares []nodescontrol.Share) ([]string, error) {
	share, err := shareOf(own, shares)
	if err != nil {
		return nil, err
	}
	subnet, err := netip.ParsePrefix(share.Subnet)
	switch {
	case share.Network != d.Cfg.PrivateNetwork || share.DNS == nil || *share.DNS == "":
		return nil, fmt.Errorf("%s does not share %s with its DNS, so a service on %s would find no name of the platform (`qits nodes shares set`)", own.NodeName(), d.Cfg.PrivateNetwork, there.NodeName())
	case err != nil:
		return nil, fmt.Errorf("the shared network of %s has the subnet %q, which cannot be read", own.NodeName(), share.Subnet)
	}
	first := subnet.Masked().Addr().Next().String()
	upstreams := FilterUpstreams(there.UpstreamDNS, first, share.Subnet)
	if len(upstreams) == 0 {
		return nil, fmt.Errorf("the DNS servers of %s are not known", there.NodeName())
	}
	return append([]string{first}, upstreams...), nil
}
