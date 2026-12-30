package swarm_test

// How far a service that was removed for a successor is on its way back (qits-5967): the lines of the table at ReturnOf.

import (
	"context"
	"errors"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
)

func TestHowFarARemovedServiceIsOnItsWayBack(t *testing.T) {
	const before, deployment = "00000000-0000-7000-8000-000000000001", "dep-1"
	runs := func(deployment string) *swarmtest.Service {
		return &swarmtest.Service{Image: "x/a:1", DeploymentID: deployment, Tasks: "Running", Replicas: 1}
	}
	for name, c := range map[string]struct {
		state   func(d *swarm.Driver, own *swarmtest.Docker, set func(homes.State, string))
		want    swarm.Return
		unknown bool
	}{
		"it is being removed": {state: func(_ *swarm.Driver, _ *swarmtest.Docker, set func(homes.State, string)) {
			set(homes.Removing, before)
		}, want: swarm.ReturnEnding},
		"no home, and no service": {state: func(*swarm.Driver, *swarmtest.Docker, func(homes.State, string)) {}, want: swarm.ReturnOpen},
		"no home, and nodes-control is silent": {state: func(_ *swarm.Driver, own *swarmtest.Docker, _ func(homes.State, string)) {
			own.Control.Set(func() { own.Control.Down = true })
		}, unknown: true},
		"no home, and a service": {state: func(_ *swarm.Driver, own *swarmtest.Docker, _ func(homes.State, string)) {
			s := runs(deployment)
			s.ByHand = true
			own.Put("dev-a", s)
		}, want: swarm.ReturnStays},
		"the id from before": {state: func(_ *swarm.Driver, _ *swarmtest.Docker, set func(homes.State, string)) {
			set(homes.Nodes, before)
		}, want: swarm.ReturnStays},
		"a new id that nodes-control has not heard of": {state: func(_ *swarm.Driver, _ *swarmtest.Docker, set func(homes.State, string)) {
			set(homes.Nodes, "00000000-0000-7000-8000-000000000002")
		}, want: swarm.ReturnOpen},
		"a new id, and nodes-control is silent": {state: func(_ *swarm.Driver, own *swarmtest.Docker, set func(homes.State, string)) {
			set(homes.Nodes, "00000000-0000-7000-8000-000000000002")
			own.Control.Set(func() { own.Control.Down = true })
		}, unknown: true},
		"a new id, and healthy": {state: func(_ *swarm.Driver, own *swarmtest.Docker, _ func(homes.State, string)) {
			own.Put("dev-a", runs(deployment))
		}, want: swarm.ReturnAsked},
		"a new id, and pending": {state: func(_ *swarm.Driver, own *swarmtest.Docker, _ func(homes.State, string)) {
			own.Put("dev-a", runs(deployment))
			id := own.Control.ID("dev-a")
			own.Control.Set(func() { own.Control.Services[id].Results[0].Outcome = nodescontrol.OutcomePending })
		}, want: swarm.ReturnAsked},
		"a new id, and failed": {state: func(_ *swarm.Driver, own *swarmtest.Docker, _ func(homes.State, string)) {
			own.Put("dev-a", runs(deployment))
			own.Control.Finish(own.Control.ID("dev-a"), nodescontrol.OutcomeFailed)
		}, want: swarm.ReturnFailed},
		"a new id, and another deployment": {state: func(_ *swarm.Driver, own *swarmtest.Docker, _ func(homes.State, string)) {
			own.Put("dev-a", runs("dep-2"))
		}, want: swarm.ReturnLater},
	} {
		t.Run(name, func(t *testing.T) {
			d, own, _ := newDriver(t)
			d.Nodes.Pace.Patience = 50 * time.Millisecond
			ctx := context.Background()
			c.state(d, own, func(state homes.State, id string) {
				if err := d.Nodes.Homes.Set(ctx, homes.Home{Service: "dev-a", Application: "env:a", State: state, ID: id, ChangedBy: "test"}); err != nil {
					t.Fatal(err)
				}
			})
			sent := len(own.Control.Called())
			got, err := d.ReturnOf(ctx, "dev-a", before, deployment)
			if c.unknown != errors.Is(err, swarm.ErrNotKnown) || err == nil && got != c.want || !c.unknown && err != nil {
				t.Errorf("%d, %v", got, err)
			}
			if len(own.Control.Called()) != sent {
				t.Error("it changed something")
			}
		})
	}
}
