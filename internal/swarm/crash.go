package swarm

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

const (
	// clockSkew is how far the clocks of the nodes, of the manager and of this process may differ.
	clockSkew = 5 * time.Second
	// nodeSettles is how long before a change of its node a task can have ended because of it.
	nodeSettles = time.Minute
	readTimeout = 20 * time.Second
)

// Crash is a task that ended by itself.
type Crash struct {
	At       time.Time
	ExitCode *int // nil when no container ran
	Reason   string
}

type taskStatus struct {
	Timestamp       time.Time
	State           string
	Message, Err    string
	ContainerStatus *struct{ ExitCode int }
}

// Crashes are the tasks of a deployment that ended by themselves after it went live, the first one first.
// created and active are when it was asked for and when it was recorded as live. It leaves out what a
// change of the service ended, such as a restart, another scale or the next deployment, and what ended
// with its node. False when docker did not answer.
func (d *Driver) Crashes(ctx context.Context, service, deploymentID string, created, active time.Time) ([]Crash, bool) {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	service = d.LiveName(ctx, service)
	res, err := d.docker(ctx, "service", "inspect", "--format", "{{json .UpdatedAt}}|{{json .UpdateStatus}}", service)
	if err != nil || res.ExitCode != 0 {
		return nil, false
	}
	updatedRaw, statusRaw, _ := strings.Cut(strings.TrimSpace(res.Stdout), "|")
	var updated time.Time
	var status struct {
		State                  string
		StartedAt, CompletedAt *time.Time
	}
	if json.Unmarshal([]byte(updatedRaw), &updated) != nil || json.Unmarshal([]byte(statusRaw), &status) != nil {
		return nil, false
	}
	// Live since swarm ended its update, which is a moment before the deployment was recorded.
	since := active
	if status.State == "completed" && status.StartedAt != nil && status.CompletedAt != nil &&
		status.StartedAt.After(created.Add(-clockSkew)) && status.CompletedAt.Before(active) {
		since = *status.CompletedAt
	}

	res, err = d.docker(ctx, "service", "ps", service, "--no-trunc", "--format", "{{.ID}}")
	if err != nil || res.ExitCode != 0 {
		return nil, false
	}
	ids := strings.Fields(res.Stdout)
	if len(ids) == 0 {
		return nil, true
	}
	res, err = d.docker(ctx, append([]string{"inspect", "--type", "task", "--format",
		"{{.NodeID}}|{{index .Spec.ContainerSpec.Labels " + strconv.Quote(domain.LabelDeployment) + "}}|{{json .Status}}"}, ids...)...)
	if err != nil || res.ExitCode != 0 {
		return nil, false
	}
	var crashes []Crash
	for line := range strings.Lines(res.Stdout) {
		p := strings.SplitN(strings.TrimSpace(line), "|", 3)
		if len(p) < 3 || p[1] != deploymentID {
			continue
		}
		var st taskStatus
		if json.Unmarshal([]byte(p[2]), &st) != nil {
			return nil, false
		}
		if !slices.Contains([]string{"failed", "rejected", "complete"}, st.State) || !st.Timestamp.After(since) {
			continue
		}
		if updated.After(active) && st.Timestamp.After(updated.Add(-clockSkew)) {
			continue
		}
		left, answered := d.nodeLeft(ctx, p[0], st.Timestamp)
		if !answered {
			return nil, false
		}
		if left {
			continue
		}
		c := Crash{At: st.Timestamp, Reason: st.Err}
		if c.Reason == "" {
			c.Reason = st.Message
		}
		c.Reason = head(d.redactor(ctx, ServiceSpec{ServiceName: service})(c.Reason), maxTaskError)
		if st.ContainerStatus != nil {
			c.ExitCode = &st.ContainerStatus.ExitCode
		}
		crashes = append(crashes, c)
	}
	slices.SortFunc(crashes, func(a, b Crash) int { return a.At.Compare(b.At) })
	return crashes, true
}

// nodeLeft reports whether a task that ended at at may have ended with its node: the node is gone, down or
// drained, or it changed its state about then or later. Swarm writes a node, and so its UpdatedAt, when the
// node registers, goes down, or changes its description, role, labels or availability, and when another
// manager leads; a heartbeat writes nothing (swarmkit, manager/dispatcher).
func (d *Driver) nodeLeft(ctx context.Context, node string, at time.Time) (left, answered bool) {
	if node == "" {
		return false, true
	}
	res, err := d.docker(ctx, "node", "inspect", "--format", "{{.Status.State}}|{{.Spec.Availability}}|{{json .UpdatedAt}}", node)
	if err != nil {
		return false, false
	}
	if res.ExitCode != 0 {
		said := strings.ToLower(res.Combined())
		return true, strings.Contains(said, "no such node") || strings.Contains(said, "not found")
	}
	p := append(strings.SplitN(strings.TrimSpace(res.Stdout), "|", 3), "", "")
	var changed time.Time
	if json.Unmarshal([]byte(p[2]), &changed) != nil {
		return false, false
	}
	return p[0] != "ready" || p[1] != "active" || changed.After(at.Add(-nodeSettles)), true
}
