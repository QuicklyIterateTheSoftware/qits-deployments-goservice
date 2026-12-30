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
// nodes-control does not say which deployment a task is of. Those of the version that is live have its image and ended
// after it was live. So a task of the version before counts as one of this only when both have the same image, and it
// failed later than this one was live.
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
		if t.Since == nil || !slices.Contains([]string{"failed", "rejected", "complete"}, t.State) || !t.Since.After(since) || !sameImage(t.Image, svc.Live.Image) {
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
