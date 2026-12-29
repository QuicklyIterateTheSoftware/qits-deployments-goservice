package swarm

// Waiting for swarm's verdict on an update (Java SwarmDeploymentDriver.awaitConverged).
//
// A service that was updated before can answer with the previous update's terminal state, or with
// no status while the start-first predecessor still runs. Neither says anything about the update
// just issued, so Apply remembers what it issued and the wait reads only that update's status.

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// issueSkew is how far an update's StartedAt may lie before the moment this process issued it. It
// matters only when the status before the update could not be read (issuedUpdate.covers).
const issueSkew = 5 * time.Second

// updateStatus is a service's UpdateStatus; State is empty while it has none.
type updateStatus struct {
	State, StartedAt, Message string
}

const updateStatusFormat = "{{if .UpdateStatus}}{{.UpdateStatus.State}}|{{.UpdateStatus.StartedAt}}|{{.UpdateStatus.Message}}{{else}}||{{end}}"

func (d *Driver) updateStatus(ctx context.Context, service string) (updateStatus, bool) {
	res, err := d.docker(ctx, "service", "inspect", "--format", updateStatusFormat, service)
	if err != nil || res.ExitCode != 0 {
		return updateStatus{}, false
	}
	p := append(strings.SplitN(strings.TrimSpace(res.Stdout), "|", 3), "", "")
	return updateStatus{State: strings.TrimSpace(p[0]), StartedAt: strings.TrimSpace(p[1]), Message: strings.TrimSpace(p[2])}, true
}

// parseStartedAt reads docker's two spellings of an instant: Go's time.Time.String(), which
// --format prints, and RFC 3339.
func parseStartedAt(raw string) (time.Time, bool) {
	for _, layout := range []string{"2006-01-02 15:04:05.999999999 -0700 MST", "2006-01-02 15:04:05.999999999 -0700 -0700",
		"2006-01-02 15:04:05.999999999 -0700", time.RFC3339Nano} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// issuedUpdate is what Apply knows of the update or create it issued.
type issuedUpdate struct {
	created bool
	// noPredecessor: the service was created or stood at 0 replicas, so a healthy task is this
	// deployment's. Swarm writes no update status for either.
	noPredecessor bool
	at            time.Time // this process's clock
	before        updateStatus
	beforeRead    bool
}

// covers reports whether st is the issued update's own status. StartedAt is stamped by the swarm
// manager, so it is compared with the stamp the service carried before the update, which the same
// clock wrote. Only when that could not be read is this process's clock asked, with issueSkew.
func (u issuedUpdate) covers(st updateStatus) bool {
	if u.created {
		return true
	}
	started, ok := parseStartedAt(st.StartedAt)
	if st.State == "" || !ok {
		return false
	}
	if u.beforeRead {
		if u.before.State == "" {
			return true
		}
		if before, ok := parseStartedAt(u.before.StartedAt); ok {
			return started.After(before)
		}
	}
	return !started.Before(u.at.Add(-issueSkew))
}

func (d *Driver) rememberIssued(service string, u issuedUpdate) {
	d.issuedMu.Lock()
	defer d.issuedMu.Unlock()
	if d.issued == nil {
		d.issued = map[string]issuedUpdate{}
	}
	d.issued[service] = u
}

func (d *Driver) forgetIssued(service string) {
	d.issuedMu.Lock()
	delete(d.issued, service)
	d.issuedMu.Unlock()
}

// AwaitConverged waits for swarm's verdict on the spec Apply just applied: converged, rolled back,
// failed, or out of time. A failure's detail names that image's failed tasks and leaves out the
// secrets s handed the service.
func (d *Driver) AwaitConverged(ctx context.Context, s ServiceSpec, timeout time.Duration) ConvergeResult {
	return d.AwaitWatched(ctx, s, timeout, nil)
}

// AwaitWatched is AwaitConverged that also calls healthy, once, when all tasks of the update are healthy
// and swarm goes on watching them for Cfg.UpdateMonitor. It is not called when the verdict comes first.
func (d *Driver) AwaitWatched(ctx context.Context, s ServiceSpec, timeout time.Duration, healthy func()) ConvergeResult {
	if home, away := d.away(s.ServiceName); away {
		return d.awaitNodes(ctx, s, home, timeout, healthy)
	}
	if timeout <= 0 {
		timeout = d.Cfg.HealthTimeout
	}
	d.issuedMu.Lock()
	issued, known := d.issued[s.ServiceName]
	d.issuedMu.Unlock()
	defer d.forgetIssued(s.ServiceName)
	if !known {
		issued = issuedUpdate{created: true, noPredecessor: true}
	}
	if !issued.noPredecessor {
		timeout += d.RollingTime(s.Replicas)
	}
	return d.await(ctx, s, timeout, issued.noPredecessor, issued.covers, healthy)
}

// RollingTime is what an update needs beyond the timeout of a single task: swarm replaces one task
// at a time, and each may take its whole start period and its failing checks.
func (d *Driver) RollingTime(replicas int) time.Duration {
	if replicas < 2 {
		return 0
	}
	return time.Duration(replicas-1) * (d.Cfg.HealthStartPeriod + time.Duration(d.Cfg.HealthRetries)*d.Cfg.HealthInterval)
}

// ResumeConverged waits like AwaitConverged for an update another process issued: the deployer
// before its restart, or a RevertTo. The caller has read s.DeploymentID off the service's label (empty when the
// service has none), so the live spec is this deployment's until swarm reverts it.
func (d *Driver) ResumeConverged(ctx context.Context, s ServiceSpec, timeout time.Duration) ConvergeResult {
	if home, away := d.away(s.ServiceName); away {
		return d.awaitNodes(ctx, s, home, timeout, nil)
	}
	return d.await(ctx, s, timeout, false, func(st updateStatus) bool {
		switch st.State {
		case "", "completed":
			return false // the tasks decide: ServesDeployment
		case "rollback_started", "rollback_completed":
			info, ok := d.RunningImage(ctx, s.ServiceName)
			return ok && info.DeploymentID != s.DeploymentID
		}
		return true
	}, nil)
}

func (d *Driver) await(ctx context.Context, s ServiceSpec, timeout time.Duration, noPredecessor bool, covers func(updateStatus) bool, healthy func()) ConvergeResult {
	name := s.ServiceName
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(convergePollInterval)
	defer ticker.Stop()
	extended := false

	for {
		rollingBack := false
		seen := ""
		if st, ok := d.updateStatus(ctx, name); ok {
			switch {
			case st.State == "" && noPredecessor:
				if d.Observe(ctx, name).Healthy() {
					return ConvergeResult{Status: ConvergeHealthy}
				}
			case !covers(st):
				// No verdict yet. An update that changes nothing gets no status at all, so the
				// tasks may settle a success: every one of them is this deployment's and healthy.
				if (st.State == "" || strings.HasSuffix(st.State, "completed")) && d.ServesDeployment(ctx, s) {
					return ConvergeResult{Status: ConvergeHealthy}
				}
				seen = " (swarm has reported no status for this update)"
				if st.State != "" {
					seen = " (swarm still reports " + st.State + " of the update started " + st.StartedAt + ")"
				}
			case st.State == "completed":
				if d.Observe(ctx, name).Healthy() {
					return ConvergeResult{Status: ConvergeHealthy}
				}
			case st.State == "rollback_completed":
				if st.Message == "" {
					st.Message = "the successor never went healthy"
				}
				return d.failure(ctx, s, ConvergeRolledBack, st.Message, true)
			case st.State == "paused", st.State == "rollback_paused":
				return d.failure(ctx, s, ConvergeFailed, st.Message, false)
			case st.State == "rollback_started":
				rollingBack = true
			case st.State == "updating" && healthy != nil && d.ServesDeployment(ctx, s):
				healthy()
				healthy = nil
			}
		} else if p := d.Observe(ctx, name); p.Gone != "" {
			gone := "service disappeared: " + d.redactor(ctx, s)(p.Gone)
			return ConvergeResult{Status: ConvergeFailed, Detail: gone, Event: gone}
		}

		if ctx.Err() == nil && time.Now().After(deadline) {
			// Swarm is putting the previous version back: that is waited for, once, rather than
			// applied over.
			if !rollingBack || extended {
				return d.failure(ctx, s, ConvergeFailed, fmt.Sprintf("service %s did not converge within %s%s", name, timeout, seen), true)
			}
			extended = true
			deadline = time.Now().Add(timeout)
		}
		select {
		case <-ctx.Done():
			return ConvergeResult{Status: ConvergeFailed, Detail: ctx.Err().Error(), Event: ctx.Err().Error()}
		case <-ticker.C:
		}
	}
}

// ServesDeployment reports whether every task swarm wants running is s's deployment and healthy
// (swarm holds a task in Starting until its health check passes). The deployment is read off the
// task's own container label: the service's label is replaced with the spec, while a start-first
// predecessor still runs. A task kept for s by a release that changed nothing (KeepRunning) still
// names the deployment it was started for, which the service's LabelTaskDeployment names while
// its LabelDeployment is s's. A deployment without an id is judged by its service's tasks.
func (d *Driver) ServesDeployment(ctx context.Context, s ServiceSpec) bool {
	if s.DeploymentID == "" {
		return d.Observe(ctx, s.ServiceName).Healthy()
	}
	res, err := d.docker(ctx, "service", "ps", s.ServiceName, "--filter", "desired-state=running", "--no-trunc", "--format", "{{.ID}}")
	if err != nil || res.ExitCode != 0 {
		return false
	}
	ids := strings.Fields(res.Stdout)
	want := s.Replicas
	if want <= 0 {
		want = spec.DefaultReplicas
	}
	if len(ids) < want {
		return false
	}
	args := append([]string{"inspect", "--type", "task", "--format",
		"{{.Status.State}}|{{index .Spec.ContainerSpec.Labels " + strconv.Quote(domain.LabelDeployment) + "}}"}, ids...)
	res, err = d.docker(ctx, args...)
	if err != nil || res.ExitCode != 0 {
		return false
	}
	lines := strings.Fields(res.Stdout)
	kept, keptRead := "", false
	for _, line := range lines {
		if line == "running|"+s.DeploymentID {
			continue
		}
		if !keptRead {
			kept, keptRead = d.keptTaskDeployment(ctx, s), true
		}
		if kept == "" || line != "running|"+kept {
			return false
		}
	}
	return len(lines) == len(ids)
}

// RolledBackSince reports whether swarm took back an update of service it began at since or later,
// and swarm's reason. An older rollback is another deployment's.
func (d *Driver) RolledBackSince(ctx context.Context, service string, since time.Time) (string, bool) {
	st, ok := d.updateStatus(ctx, service)
	if !ok || !strings.HasPrefix(st.State, "rollback_") {
		return "", false
	}
	started, ok := parseStartedAt(st.StartedAt)
	if !ok || started.Before(since.Add(-issueSkew)) {
		return "", false
	}
	if st.Message == "" {
		st.Message = "the successor never went healthy"
	}
	return st.Message, true
}
