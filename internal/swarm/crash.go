package swarm

import (
	"context"
	"slices"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
)

const (
	// clockSkew is how far the clocks of the nodes, of the manager and of this process may differ.
	clockSkew = 5 * time.Second
	// nodeSettles is how long before a change of its node a task can have ended because of it.
	nodeSettles = time.Minute
)

// Crash is a task that ended by itself.
type Crash struct {
	At       time.Time
	ExitCode *int // nil when no container ran
	Reason   string
}

// Crashes are the tasks of a deployment that ended by themselves after it went live, the first one first.
// created and active are when it was asked for and when it was recorded as live. It leaves out what a
// change of the service ended, such as a restart, another scale or the next deployment, and what ended
// with its node. False while that is not known.
//
// Tasks are matched to the live deployment by their deployment label (via taskOfLive), falling back to
// image matching when nodes-control does not report a task deployment.
func (d *Driver) Crashes(ctx context.Context, service, deploymentID string, created, active time.Time) ([]Crash, bool) {
	service = d.LiveName(ctx, service)
	where, err := d.lookAt(ctx, service)
	if err != nil {
		return nil, false
	}
	svc, err := d.detail(ctx, service)
	if err != nil || svc.Live == nil {
		return nil, false
	}
	if svc.Live.Labels[domain.LabelDeployment] != deploymentID {
		return nil, true // another version is live
	}
	// Live since its tasks were healthy, which is a moment before the deployment was recorded.
	since := active
	if r := svc.Result; r != nil && r.Deployment != nil && *r.Deployment == deploymentID && r.HealthySince != nil &&
		r.HealthySince.After(created.Add(-clockSkew)) && r.HealthySince.Before(active) {
		since = *r.HealthySince
	}
	updated := svc.Live.UpdatedAt
	var crashes []Crash
	for _, t := range svc.Tasks {
		if t.Since == nil || !slices.Contains([]string{"failed", "rejected", "complete"}, t.State) || !t.Since.After(since) || !taskOfLive(svc, t) {
			continue
		}
		if updated.After(active) && t.Since.After(updated.Add(-clockSkew)) {
			continue
		}
		left, known := nodeLeft(where.swarm, t)
		if !known {
			return nil, false
		}
		if left {
			continue
		}
		c := Crash{At: *t.Since, ExitCode: t.ExitCode}
		if t.Error != nil {
			c.Reason = head(d.redactor(ServiceSpec{ServiceName: service})(*t.Error), maxTaskError)
		}
		crashes = append(crashes, c)
	}
	slices.SortFunc(crashes, func(a, b Crash) int { return a.At.Compare(b.At) })
	return crashes, true
}

// taskDeployment is the deployment id that tasks of svc's current template carry.
// For a kept deployment, svc.Live.Labels moves to the new deployment while
// ContainerSpec.Labels stays on the earlier deployment that started the tasks.
func taskDeployment(svc nodescontrol.Service) string {
	if svc.Inspect != nil {
		if dep := svc.Inspect.Spec.TaskTemplate.ContainerSpec.Labels[domain.LabelDeployment]; dep != "" {
			return dep
		}
	}
	if svc.Live != nil {
		return svc.Live.Labels[domain.LabelDeployment]
	}
	return ""
}

// taskOfLive reports whether task t belongs to svc's live deployment.
// When nodes-control reports t.Deployment and svc has a deployment id, they are compared directly.
// Otherwise (pre-nodes-135 agent or a service without deployment labels), it falls back to sameImage.
func taskOfLive(svc nodescontrol.Service, t nodescontrol.Task) bool {
	if t.Deployment != nil {
		if want := taskDeployment(svc); want != "" {
			return *t.Deployment == want
		}
	}
	return svc.Live != nil && sameImage(t.Image, svc.Live.Image)
}

// sameImage reports whether both are the same image. Swarm may have added the digest to one of them.
func sameImage(a, b string) bool {
	ra, da, _ := strings.Cut(a, "@")
	rb, db, _ := strings.Cut(b, "@")
	if da != "" && db != "" {
		return da == db
	}
	return ra == rb
}

// nodeLeft reports whether a task may have ended with its node: the node is gone, down or drained, or it changed its
// state about then or later. Swarm writes a node when it registers, goes down, or changes its description, role, labels
// or availability, and when another manager leads; a heartbeat writes nothing (swarmkit, manager/dispatcher).
func nodeLeft(swarm nodescontrol.Swarm, t nodescontrol.Task) (left, known bool) {
	if t.Node == nil {
		return false, true
	}
	i := slices.IndexFunc(swarm.Nodes, func(n nodescontrol.SwarmNode) bool { return n.ID == t.Node.ID })
	if i < 0 {
		return true, true
	}
	n := swarm.Nodes[i]
	if n.State != "ready" || n.Availability != "active" {
		return true, true
	}
	if n.ChangedAt == nil {
		return false, false
	}
	return n.ChangedAt.After(t.Since.Add(-nodeSettles)), true
}
