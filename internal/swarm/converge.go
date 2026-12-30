package swarm

// Waiting for the verdict of nodes-control on a deployment (home.go: awaitNodes).

import (
	"context"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
)

// AwaitConverged waits for what became of the deployment that Apply requested: healthy, rolled back, failed, or not
// known. A failure names the failed tasks and leaves out the secrets that s handed the service.
func (d *Driver) AwaitConverged(ctx context.Context, s ServiceSpec, timeout time.Duration) ConvergeResult {
	return d.AwaitWatched(ctx, s, timeout, nil)
}

// AwaitWatched is AwaitConverged that also calls healthy, once, when all tasks of the version are healthy and Swarm
// goes on watching them for Cfg.UpdateMonitor. It is not called when the verdict comes first.
func (d *Driver) AwaitWatched(ctx context.Context, s ServiceSpec, timeout time.Duration, healthy func()) ConvergeResult {
	home := d.HomeOf(s.ServiceName)
	if home.State == homes.Docker {
		return notAtNodesResult(s)
	}
	return d.awaitNodes(ctx, s, home, timeout, healthy)
}

// ResumeConverged is AwaitConverged for a version that another process requested, or that RevertTo put back.
func (d *Driver) ResumeConverged(ctx context.Context, s ServiceSpec, timeout time.Duration) ConvergeResult {
	return d.AwaitWatched(ctx, s, timeout, nil)
}

// ResultNow is ResumeConverged without the wait: ConvergeUnknown when there is no result yet.
func (d *Driver) ResultNow(ctx context.Context, s ServiceSpec) ConvergeResult {
	home := d.HomeOf(s.ServiceName)
	if home.State == homes.Docker {
		return notAtNodesResult(s)
	}
	return d.awaitResult(ctx, s, home, time.Time{}, "nodes-control has no result yet", nil)
}

func notAtNodesResult(s ServiceSpec) ConvergeResult {
	why := "nodes-control does not have the service " + s.ServiceName
	return ConvergeResult{Status: ConvergeFailed, Detail: why, Event: why}
}

// RollingTime is what an update needs beyond the timeout of a single task: swarm replaces one task
// at a time, and each may take its whole start period and its failing checks.
func (d *Driver) RollingTime(replicas int) time.Duration {
	if replicas < 2 {
		return 0
	}
	return time.Duration(replicas-1) * (d.Cfg.HealthStartPeriod + time.Duration(d.Cfg.HealthRetries)*d.Cfg.HealthInterval)
}
