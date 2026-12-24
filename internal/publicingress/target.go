package publicingress

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"strconv"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/names"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// nodesProject is the project that names the machines: public.<node>.nodes.<domain> are the public
// addresses an admin recorded for one (nodes-control-goservice). A node there has the name that swarm has.
const nodesProject = "nodes"

// target is what the public hosts point to: the public name of node, or the platform host without one.
func (s *Service) target(node string) string {
	if node == "" {
		return names.NodeHost + "." + s.Domain
	}
	return "public." + node + "." + nodesProject + "." + s.Domain
}

// CheckTarget points the public hosts to the node that the ingress runs on (qits-5017). It leaves what
// they point to only for a name at which the ingress answers right now. So they stay where they are
// until the node's public address is recorded and qits-dns serves it, while the ingress is dark, and
// while DNS, docker or a certificate fails.
func (s *Service) CheckTarget(ctx context.Context) error {
	if s.Driver == nil || s.Domain == "" {
		return nil
	}
	services, ok := s.ingresses(ctx)
	if !ok || len(services) != 1 {
		return nil
	}
	table, err := s.tableIn(ctx, services[0].Service)
	if err != nil || len(table.Hosts) == 0 {
		return err // without a host the ingress refuses every client, and there is no name either
	}
	host := table.Hosts[0].Host
	q := store.New(s.Pool)
	now, err := q.GetPublicIngressNode(ctx)
	if err != nil {
		return err
	}
	answers := func(node string) bool { return s.answers(ctx, s.target(node), host) }
	move := func(node, why string) error {
		if err := q.SetPublicIngressNode(ctx, node); err != nil {
			return err
		}
		s.log().Info("the public hosts point to another name", "to", s.target(node), "before", s.target(now), "why", why)
		return nil
	}
	node, ok := s.Driver.TaskNode(ctx, services[0].Service)
	node = strings.ToLower(node)
	if ok && hostLabel.MatchString(node) && node != now && answers(node) {
		return move(node, "the ingress runs on this node and answers there")
	}
	// Asked twice, since the ingress may have started in between.
	if now != "" && !answers(now) && answers("") && !answers(now) {
		return move("", "the ingress answers there, and no longer at the name before")
	}
	return nil
}

// KeepTarget does CheckTarget every so often, until ctx ends.
func (s *Service) KeepTarget(ctx context.Context, every time.Duration) {
	for {
		if err := s.CheckTarget(ctx); err != nil && ctx.Err() == nil {
			s.log().Warn("whether the public hosts point to the right node is not known; they stay", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}

// answers reports whether the ingress is at name: something there has a valid certificate for host.
func (s *Service) answers(ctx context.Context, name, host string) bool {
	if s.dial != nil {
		return s.dial(name, host)
	}
	if err := reach(ctx, net.JoinHostPort(name, strconv.Itoa(spec.PublicIngressPort)), host, nil); err != nil {
		s.log().Debug("the public ingress does not answer", "at", name, "error", err)
		return false
	}
	return true
}

func reach(ctx context.Context, address, host string, roots *x509.CertPool) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := (&tls.Dialer{Config: &tls.Config{ServerName: host, RootCAs: roots}}).DialContext(ctx, "tcp", address)
	if err != nil {
		return err
	}
	return conn.Close()
}

// SetDial is for the tests.
func (s *Service) SetDial(dial func(name, host string) bool) { s.dial = dial }
