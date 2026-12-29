package swarm

// The home of a service that Docker does not have yet, and the way of a hand-started copy (qits-5767). The
// bootstrap of a platform starts some services by hand, as qits_<name>. Where nodes-control writes new
// services, the first deployment of one has it remove that copy and make the service.
//
// The home of the service itself is stored first. So whatever breaks off after that is found again: a
// service whose home is nodes, beside which there is a copy, still has to lose the copy.

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// deployer is who changed a home when nobody asked for it.
const deployer = "qits-deployments"

// copyOf is the name of the hand-started copy of a service.
func copyOf(service string) string { return "qits_" + service }

// newAtNodes reports whether nodes-control makes the services that Docker does not have.
func (d *Driver) newAtNodes() bool { return d.HasNodes() && d.Nodes.NewServices == homes.Nodes }

// serviceMissing reports whether docker answered that it has no service of exactly this name.
func (d *Driver) serviceMissing(ctx context.Context, name string) bool {
	return noSuchService(d.docker(ctx, "service", "inspect", "--format", "{{.ID}}", name))
}

// firstHome stores nodes-control as the home of a service that Docker does not have, before anything is asked
// of nodes-control. A service that is there keeps its home, and so do this deployer's own and one that takes
// over from its predecessor, which happens in Docker.
func (d *Driver) firstHome(ctx context.Context, s ServiceSpec) (home homes.Home, away bool, err error) {
	if !d.newAtNodes() || s.TakesOverPredecessor || d.ServiceExists(ctx, s.ServiceName) {
		return home, false, nil
	}
	if !d.serviceMissing(ctx, s.ServiceName) {
		return home, false, fmt.Errorf("docker did not say whether the service %s is there; nothing was changed", s.ServiceName)
	}
	switch self, err := d.IsSelf(ctx, s.ServiceName); {
	case err != nil:
		return home, false, fmt.Errorf("%s was not changed, since it may be this deployer's own service: %w", s.ServiceName, err)
	case self:
		return home, false, nil
	}
	home = homes.Home{Service: s.ServiceName, Application: s.ApplicationID, State: homes.Nodes, ID: ids.New().String(), ChangedBy: deployer}
	return home, true, d.Nodes.Homes.Set(ctx, home)
}

// removeCopy has nodes-control take over and remove the hand-started copy of s's service, if there is one. An
// error that is not ErrNotKnown leaves the copy as it is, and with it the service without a home of its own.
func (d *Driver) removeCopy(ctx context.Context, s ServiceSpec) error {
	twin := copyOf(s.ServiceName)
	if d.Nodes.Homes.Of(twin).State == homes.Docker && d.serviceMissing(ctx, twin) {
		return nil
	}
	err := d.dropCopy(ctx, s, twin)
	if err != nil && !errors.Is(err, ErrNotKnown) && ctx.Err() == nil && d.serviceMissing(ctx, s.ServiceName) {
		return errors.Join(err, d.Nodes.Homes.Forget(ctx, s.ServiceName))
	}
	return err
}

func (d *Driver) dropCopy(ctx context.Context, s ServiceSpec, twin string) error {
	if slices.Contains(d.Nodes.KeepCopies, s.ApplicationName) {
		return fmt.Errorf("%s cannot be replaced, since its successor needs it to be made: move it to nodes first, and it keeps its name", twin)
	}
	if err := d.refuseSelf(ctx, "remove", twin); err != nil {
		return err
	}
	if d.Nodes.Homes.Of(twin).State == homes.Docker {
		labels, ok := d.serviceLabels(ctx, twin)
		if !ok {
			return fmt.Errorf("docker does not say which labels %s has; nothing was changed", twin)
		}
		if err := HandStarted(labels, s.ApplicationID, s.EnvironmentName, s.ApplicationName); err != nil {
			return fmt.Errorf("%s is in the way of %s and was not removed: %w", twin, s.ServiceName, err)
		}
		d.log().Info("nodes-control removes the hand-started copy before it makes the successor", "copy", twin, "service", s.ServiceName)
		if err := d.MoveToNodes(ctx, ServiceSpec{ServiceName: twin, ApplicationID: s.ApplicationID}, deployer); err != nil {
			return err
		}
	}
	return d.RemoveService(ctx, twin)
}

// HandStarted is nil for the labels of a service that this deployer has not made, and that says which
// application it is, so that nodes-control finds it: by the environment's id, or by its name, as the id
// does not exist yet when a bootstrap starts the first services.
func HandStarted(labels map[string]string, applicationID, environment, app string) error {
	if labels[domain.LabelDeployment] != "" {
		return errors.New("a deployment made it")
	}
	if got, byName := labels[domain.LabelApplication], environment+":"+app; got != applicationID && got != byName {
		return fmt.Errorf("its label %s is %q and not %q", domain.LabelApplication, got, byName)
	}
	return nil
}

// takeoverKey is the value of the label by which nodes-control finds the service that it is to take over.
func (d *Driver) takeoverKey(ctx context.Context, home homes.Home) string {
	labels, ok := d.serviceLabels(ctx, home.Service)
	if key := labels[domain.LabelApplication]; ok && key != "" && labels[domain.LabelDeployment] == "" {
		return key
	}
	return home.Application
}

// Retake takes over a hand-started service again whose home is nodes from an earlier life of the platform:
// nodes-control has forgotten that one. It is refused while nodes-control still has it.
func (d *Driver) Retake(ctx context.Context, s ServiceSpec, by string) error {
	if home, away := d.away(s.ServiceName); away {
		if err := d.Forgotten(ctx, home); err != nil {
			return err
		}
		if err := d.Nodes.Homes.Forget(ctx, home.Service); err != nil {
			return err
		}
	}
	return d.MoveToNodes(ctx, s, by)
}

// Forgotten is nil when nodes-control says that it has no such service.
func (d *Driver) Forgotten(ctx context.Context, home homes.Home) error {
	if home.State != homes.Nodes {
		return moving(home)
	}
	found := false
	pace := d.Nodes.Pace
	err := d.ask(ctx, pace, func() (err error) {
		_, found, err = d.Nodes.Client.Get(ctx, home.ID)
		return err
	})
	if err == nil && found {
		err = fmt.Errorf("nodes-control still has %s as %s, which is not the service that runs: remove it there, and wait until it is gone", home.Service, home.ID)
	}
	return err
}

// renew gives a service a new id at nodes-control, stored before it is used.
func (d *Driver) renew(ctx context.Context, home *homes.Home) error {
	home.ID, home.Problem, home.ChangedBy = ids.New().String(), "", deployer
	return d.Nodes.Homes.Set(ctx, *home)
}

// putNodes requests a definition. nodes-control never takes the id of a service again that ended there, and one
// that Docker does not have either is not the one that the id was for: such a service gets a new id. One that
// Docker has under the id is told again with it, as after nodes-control lost its database.
func (d *Driver) putNodes(ctx context.Context, home homes.Home, fresh bool, req nodescontrol.Request) error {
	// Who is busy with the version before is asked again beside the worker (ReadyAtNodes).
	pace := d.Nodes.Pace
	pace.Busy = pace.Patience
	put := func() error {
		return d.ask(ctx, pace, func() error { _, err := d.Nodes.Client.Put(ctx, home.ID, req); return err })
	}
	otherwise := fmt.Errorf("%s was removed or handed back at nodes-control, and Docker still has it: move its home to docker, and to nodes again if that is wanted", home.Service)
	missing := !fresh && d.serviceMissing(ctx, home.Service)
	labelled, read := true, true
	if !fresh && !missing {
		labelled, read = d.serviceLabelled(ctx, home.Service)
	}
	if missing || read && !labelled {
		found := false
		if err := d.ask(ctx, pace, func() (err error) {
			_, found, err = d.Nodes.Client.Get(ctx, home.ID)
			return err
		}); err != nil {
			return err
		}
		if !found && !missing {
			return otherwise
		}
		if !found {
			if err := d.renew(ctx, &home); err != nil {
				return err
			}
		}
	}
	err := put()
	if !nodescontrol.Is(err, nodescontrol.CodeEnded) {
		return err
	}
	// Somebody ended it there. Until that is done its name is taken.
	if err := d.awaitUnknown(ctx, home, pace.Patience); err != nil {
		return err
	}
	if !d.serviceMissing(ctx, home.Service) {
		return otherwise
	}
	if err := d.renew(ctx, &home); err != nil {
		return err
	}
	return put()
}

// AtNodes reports whether the live service, or its hand-started copy, has the label of nodes-control.
func (d *Driver) AtNodes(ctx context.Context, name string) (has, known bool) {
	return d.serviceLabelled(ctx, d.LiveName(ctx, name))
}

// StillHandStarted reports whether a service that runs without the label of a deployment is one that a bootstrap
// has started, for sure: nodes-control writes the service, or makes the new ones.
func (d *Driver) StillHandStarted(name string) bool {
	_, away := d.away(name)
	return away || d.newAtNodes()
}
