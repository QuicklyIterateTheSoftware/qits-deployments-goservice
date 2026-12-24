// Package bus bridges domain event announcements and durable subscribers to qits-eventstream-golib.
package bus

import (
	"context"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-eventstream-golib"
)

// Announcer publishes qits-deployments domain events onto the eventstream bus.
type Announcer struct {
	Bus *eventstream.Bus
}

// NewAnnouncer wraps a bus; a nil bus turns publishing into a no-op.
func NewAnnouncer(bus *eventstream.Bus) *Announcer {
	return &Announcer{Bus: bus}
}

func (a *Announcer) publish(ctx context.Context, name string, payload any) error {
	return a.publishAs(ctx, "", name, payload)
}

// publishAs publishes under the event id given, or under a new one when it is empty.
func (a *Announcer) publishAs(ctx context.Context, id, name string, payload any) error {
	if a == nil || a.Bus == nil {
		return nil
	}
	_, err := a.Bus.Publish(ctx, eventstream.Event{
		ID:      id,
		Name:    name,
		Payload: payload,
	})
	return err
}

func (a *Announcer) EnvironmentCreated(ctx context.Context, ev domain.EnvironmentCreatedEvent) error {
	return a.publish(ctx, "EnvironmentCreated", ev)
}

func (a *Announcer) EnvironmentChanged(ctx context.Context, ev domain.EnvironmentChangedEvent) error {
	return a.publish(ctx, "EnvironmentChanged", ev)
}

func (a *Announcer) EnvironmentDeleted(ctx context.Context, ev domain.EnvironmentDeletedEvent) error {
	return a.publish(ctx, "EnvironmentDeleted", ev)
}

func (a *Announcer) DeploymentQueued(ctx context.Context, ev domain.DeploymentQueuedEvent) error {
	return a.publish(ctx, "DeploymentQueued", ev)
}

func (a *Announcer) DeploymentStarted(ctx context.Context, ev domain.DeploymentStartedEvent) error {
	return a.publish(ctx, "DeploymentStarted", ev)
}

func (a *Announcer) DeploymentActive(ctx context.Context, ev domain.DeploymentActiveEvent) error {
	return a.publish(ctx, "DeploymentActive", ev)
}

func (a *Announcer) DeploymentFailed(ctx context.Context, ev domain.DeploymentFailedEvent) error {
	return a.publish(ctx, "DeploymentFailed", ev)
}

func (a *Announcer) DeploymentSkipped(ctx context.Context, ev domain.DeploymentSkippedEvent) error {
	return a.publish(ctx, "DeploymentSkipped", ev)
}

func (a *Announcer) DeploymentRequestDeclined(ctx context.Context, ev domain.DeploymentRequestDeclinedEvent) error {
	return a.publish(ctx, "DeploymentRequestDeclined", ev)
}

func (a *Announcer) ApplicationRollbackRequested(ctx context.Context, ev domain.ApplicationRollbackRequestedEvent) error {
	return a.publishAs(ctx, ev.EventID, "ApplicationRollbackRequested", ev)
}
