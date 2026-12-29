// Package bus bridges domain event announcements and durable subscribers to qits-eventstream-golib.
package bus

import (
	"context"
	"fmt"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-eventstream-golib"
)

// The names of the events this service publishes.
const (
	nameEnvironmentCreated           = "EnvironmentCreated"
	nameEnvironmentChanged           = "EnvironmentChanged"
	nameEnvironmentDeleted           = "EnvironmentDeleted"
	nameDeploymentQueued             = "DeploymentQueued"
	nameDeploymentStarted            = "DeploymentStarted"
	nameDeploymentActive             = "DeploymentActive"
	nameDeploymentFailed             = "DeploymentFailed"
	nameDeploymentSkipped            = "DeploymentSkipped"
	nameDeploymentRequestDeclined    = "DeploymentRequestDeclined"
	nameApplicationRollbackRequested = "ApplicationRollbackRequested"
)

// keeps is how long qits-events keeps each of them: the publisher decides. What
// consumers rebuild their state from is for good; the rest is kept at least 8
// days, as waits read 7 days back (qits-5391).
var keeps = map[string]eventstream.Keep{
	nameEnvironmentCreated:           month,
	nameEnvironmentChanged:           month,
	nameEnvironmentDeleted:           month,
	nameDeploymentQueued:             month,
	nameDeploymentStarted:            month,
	nameDeploymentActive:             eventstream.KeepForever,
	nameDeploymentFailed:             month,
	nameDeploymentSkipped:            month,
	nameDeploymentRequestDeclined:    month,
	nameApplicationRollbackRequested: month,
}

var month = eventstream.KeepDays(30)

// Announcer publishes qits-deployments domain events onto the eventstream bus.
type Announcer struct {
	Bus *eventstream.Bus
}

// NewAnnouncer wraps a bus; a nil bus turns publishing into a no-op.
func NewAnnouncer(bus *eventstream.Bus) *Announcer {
	return &Announcer{Bus: bus}
}

func (a *Announcer) publish(ctx context.Context, name string, payload any) error {
	return a.publishAt(ctx, "", time.Time{}, name, payload)
}

// publishAt publishes under the event id given, or under a new one when it is empty, as having
// happened at the time given, or now when it is zero. A name without an entry in keeps is an error
// and is not published.
func (a *Announcer) publishAt(ctx context.Context, id string, at time.Time, name string, payload any) error {
	if a == nil || a.Bus == nil {
		return nil
	}
	keep, ok := keeps[name]
	if !ok {
		return fmt.Errorf("event %q has no declared retention", name)
	}
	_, err := a.Bus.Publish(ctx, eventstream.Event{
		ID:         id,
		Name:       name,
		OccurredAt: at,
		Payload:    payload,
		Keep:       keep,
	})
	return err
}

func (a *Announcer) EnvironmentCreated(ctx context.Context, ev domain.EnvironmentCreatedEvent) error {
	return a.publish(ctx, nameEnvironmentCreated, ev)
}

func (a *Announcer) EnvironmentChanged(ctx context.Context, ev domain.EnvironmentChangedEvent) error {
	return a.publish(ctx, nameEnvironmentChanged, ev)
}

func (a *Announcer) EnvironmentDeleted(ctx context.Context, ev domain.EnvironmentDeletedEvent) error {
	return a.publish(ctx, nameEnvironmentDeleted, ev)
}

func (a *Announcer) DeploymentQueued(ctx context.Context, ev domain.DeploymentQueuedEvent) error {
	return a.publish(ctx, nameDeploymentQueued, ev)
}

func (a *Announcer) DeploymentStarted(ctx context.Context, ev domain.DeploymentStartedEvent) error {
	return a.publish(ctx, nameDeploymentStarted, ev)
}

func (a *Announcer) DeploymentActive(ctx context.Context, ev domain.DeploymentActiveEvent) error {
	return a.publishAt(ctx, ev.EventID, ev.OccurredAt, nameDeploymentActive, ev)
}

func (a *Announcer) DeploymentFailed(ctx context.Context, ev domain.DeploymentFailedEvent) error {
	return a.publishAt(ctx, ev.EventID, ev.OccurredAt, nameDeploymentFailed, ev)
}

func (a *Announcer) DeploymentSkipped(ctx context.Context, ev domain.DeploymentSkippedEvent) error {
	return a.publishAt(ctx, ev.EventID, ev.OccurredAt, nameDeploymentSkipped, ev)
}

func (a *Announcer) DeploymentRequestDeclined(ctx context.Context, ev domain.DeploymentRequestDeclinedEvent) error {
	return a.publish(ctx, nameDeploymentRequestDeclined, ev)
}

func (a *Announcer) ApplicationRollbackRequested(ctx context.Context, ev domain.ApplicationRollbackRequestedEvent) error {
	return a.publishAt(ctx, ev.EventID, time.Time{}, nameApplicationRollbackRequested, ev)
}
