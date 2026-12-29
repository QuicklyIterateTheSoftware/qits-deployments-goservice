package bus

import (
	"testing"

	"qits.wohlben.eu/qits-eventstream-golib/eventrule"
)

// Every event of this service, and who acts on it (qits-5566). "The web app" reads the page that shows it
// again; every one can also be waited for with `qits wait --event`.
func TestWhatMayGoOnQitsEvents(t *testing.T) {
	eventrule.Check(t, keeps, map[string]eventrule.Event{
		nameEnvironmentCreated: {Kind: eventrule.Change, ActedOnBy: "nobody found"},
		nameEnvironmentChanged: {Kind: eventrule.Change, ActedOnBy: "nobody found"},
		nameEnvironmentDeleted: {Kind: eventrule.Change, ActedOnBy: "nobody found"},
		nameDeploymentQueued: {Kind: eventrule.Tolerated, ActedOnBy: "nobody but the open pages of the deployment requests",
			Although: map[string]string{"Queued": "a state in between from before the rule: once for each deployment"}},
		nameDeploymentStarted: {Kind: eventrule.Tolerated, ActedOnBy: "nobody but the open pages of the deployment requests",
			Although: map[string]string{"Started": "a state in between from before the rule: once for each deployment"}},
		nameDeploymentActive: {Kind: eventrule.Outcome,
			ActedOnBy: "qits-release, which ends the request; qits-dns, which writes the records; qits-maintenance; qits-orchestrator; the web app"},
		nameDeploymentFailed:             {Kind: eventrule.Outcome, ActedOnBy: "qits-release, which tells the request; the web app"},
		nameDeploymentSkipped:            {Kind: eventrule.Outcome, ActedOnBy: "qits-release, which ends the request; the web app"},
		nameDeploymentRequestDeclined:    {Kind: eventrule.Outcome, ActedOnBy: "the web app: the request needs no answer any more"},
		nameApplicationRollbackRequested: {Kind: eventrule.Change, ActedOnBy: "no code, and it stays (qits-5603): only it says who rolled back and why, and the events of the rollback's deployment name it as their cause"},
	})
}
