package deploy

import (
	"context"
	"fmt"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

const (
	// crashWindow is how long after a deployment became ACTIVE a crash of it is reported. Docker has ended
	// its own watch by then, so it starts the version again and rolls nothing back.
	crashWindow = 5 * time.Minute
	// crashLookback is longer, so that a restart of this process misses none.
	crashLookback = 3 * crashWindow
)

// crashesSaid are the deployments, by id, that a line was logged for already: that they crashed, and that
// it is not known whether they did.
type crashesSaid struct{ crashed, unanswered map[string]bool }

func newCrashesSaid() crashesSaid {
	return crashesSaid{crashed: map[string]bool{}, unanswered: map[string]bool{}}
}

// watchCrashes runs beside the worker, which it must not hold up.
func (e *Engine) watchCrashes(ctx context.Context) {
	said := newCrashesSaid()
	t := time.NewTicker(e.CrashCheckEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			e.reportCrashes(ctx, said)
		}
	}
}

// reportCrashes logs, once for each deployment, that it crashed soon after it became ACTIVE, and notes it
// on its row. The row keeps a restart from saying it again. The log is an error with the application in its
// text, so that each application has an issue of its own.
func (e *Engine) reportCrashes(ctx context.Context, said crashesSaid) {
	if e.Driver == nil {
		return
	}
	since := time.Now().Add(-crashLookback)
	q := store.New(e.Pool)
	rows, err := q.ListDeploymentsToWatchForCrashes(ctx, &since)
	if err != nil {
		if !stopping(ctx) {
			e.log().Warn("the deployments that may have crashed could not be read", "error", err)
		}
		return
	}
	for _, r := range rows {
		if said.crashed[r.ID] {
			continue
		}
		// public-ingress runs solely on a standalone public-endpoint machine, never as a Swarm service (qits-6061).
		if r.ApplicationName == spec.PublicIngressApplication {
			continue
		}
		crashes, answered := e.Driver.Crashes(ctx, deref(r.ContainerName), r.ID, r.CreatedAt, *r.FinishedAt)
		if !answered && !said.unanswered[r.ID] && !stopping(ctx) {
			said.unanswered[r.ID] = true
			e.log().Warn("nodes-control did not say whether a new version crashed; it is asked again, and this is logged once",
				"application", r.ApplicationName, "version", deref(r.Version), "service", deref(r.ContainerName), "deployment", r.ID)
		}
		if len(crashes) == 0 || crashes[0].At.After(r.FinishedAt.Add(crashWindow)) {
			continue
		}
		first := crashes[0]
		exit := "none"
		if first.ExitCode != nil {
			exit = fmt.Sprint(*first.ExitCode)
		}
		said.crashed[r.ID] = true
		note := fmt.Sprintf("[crashed at %s, after it became ACTIVE: exit code %s, %s. Docker started it again; it was not rolled back]",
			first.At.UTC().Format(time.RFC3339), exit, first.Reason)
		if err := q.NoteCrashOfDeployment(ctx, store.NoteCrashOfDeploymentParams{ID: r.ID, Note: note}); err != nil {
			e.log().Warn("a crash could not be noted on its deployment", "application", r.ApplicationName, "deployment", r.ID, "error", err)
		}
		e.log().Error(r.ApplicationName+" crashed soon after its deployment and was not rolled back",
			"application", r.ApplicationName, "version", deref(r.Version), "service", deref(r.ContainerName), "deployment", r.ID,
			"exitCode", exit, "reason", first.Reason, "crashedAt", first.At.UTC(), "crashes", len(crashes))
	}
}
