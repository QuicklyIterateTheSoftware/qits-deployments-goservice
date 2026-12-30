package deploy

// What follows a verdict on a deployment: its event, and after a cutover the cleaning up (qits-5758). The
// transaction that records the verdict also records both in pd_pending_verdict, and settleVerdicts does
// them from there. So a restart in between only delays them: the next process does what is left.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/metric"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// pendingVerdict is a row of pd_pending_verdict that is not stored yet.
type pendingVerdict struct {
	id           string // of the event
	deploymentID string // "" for a release that is refused as a whole
	cause        *string
	at           time.Time
	event        any      // one of the three that announceVerdict knows, or nil
	cleanup      *cleanup // nil for none
}

// cleanup is what a deployment that went live leaves to do, beyond bringing the egress up to date.
type cleanup struct {
	LeavesOwnCert   bool     `json:"leavesOwnCert,omitempty"`   // it is not tls: own
	ReplacesOwnCert bool     `json:"replacesOwnCert,omitempty"` // and the service it replaced was
	RetireIdpClient bool     `json:"retireIdpClient,omitempty"` // it declares none
	Predecessor     string   `json:"predecessor,omitempty"`     // the name it was renamed from
	Renamed         bool     `json:"renamed,omitempty"`         // by this deployment
	Endpoints       bool     `json:"endpoints,omitempty"`
	RetiredSettings []string `json:"retiredSettings"` // null while its file is not read
}

func newVerdict(deploymentID string, cause *string, at time.Time, event any) pendingVerdict {
	return pendingVerdict{id: ids.New().String(), deploymentID: deploymentID, cause: cause, at: at.UTC().Truncate(time.Microsecond), event: event}
}

// record stores v with the verdict, in its transaction.
func (v pendingVerdict) record(ctx context.Context, q *store.Queries) error {
	p := store.RecordPendingVerdictParams{ID: v.id, DeploymentID: strPtrOrNil(v.deploymentID), CausationID: v.cause, OccurredAt: v.at}
	var err error
	if v.event != nil {
		var name string
		switch v.event.(type) {
		case domain.DeploymentActiveEvent:
			name = verdictActive
		case domain.DeploymentFailedEvent:
			name = verdictFailed
		case domain.DeploymentSkippedEvent:
			name = verdictSkipped
		default:
			return fmt.Errorf("%T is no verdict on a deployment", v.event)
		}
		p.EventName = &name
		if p.Payload, err = json.Marshal(v.event); err != nil {
			return err
		}
	}
	if v.cleanup != nil {
		if p.Cleanup, err = json.Marshal(v.cleanup); err != nil {
			return err
		}
	}
	return q.RecordPendingVerdict(ctx, p)
}

const (
	verdictActive  = "DeploymentActive"
	verdictFailed  = "DeploymentFailed"
	verdictSkipped = "DeploymentSkipped"

	// MetricPendingVerdictAge is the age in seconds of the oldest stuck row in pd_pending_verdict,
	// or 0 when none is waiting. .config/qits/observability.yml has a rule on it (qits-5848).
	MetricPendingVerdictAge = "qits.deployments.pending.verdict.age"
)

// errUnreadableVerdict marks a row in pd_pending_verdict whose event this version cannot decode or does
// not know (for example after rolling back to an older deployer). settleVerdicts passes over it so it does
// not hold back later verdicts, while leaving the row in place so it is not lost and raises the age alarm.
var errUnreadableVerdict = errors.New("unreadable pending verdict")

// RegisterGauges registers the deployer's OpenTelemetry gauges on meter.
func (e *Engine) RegisterGauges(meter metric.Meter) error {
	age, err := meter.Float64ObservableGauge(MetricPendingVerdictAge, metric.WithUnit("s"),
		metric.WithDescription("Age in seconds of the oldest stuck row in pd_pending_verdict (0 when empty)"))
	if err != nil {
		return err
	}
	_, err = meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		if e.Pool == nil {
			return nil
		}
		qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		oldest, err := store.New(e.Pool).OldestStuckPendingVerdict(qctx)
		if errors.Is(err, pgx.ErrNoRows) {
			o.ObserveFloat64(age, 0)
			return nil
		}
		if err != nil {
			e.log().Warn("could not read the oldest pending verdict for its metric", "error", err)
			return nil
		}
		o.ObserveFloat64(age, max(0, time.Since(oldest).Seconds()))
		return nil
	}, age)
	return err
}

// announceVerdict publishes the event under the id and the time it was stored with. Sent a second time it
// is the same event to qits-events, which then answers 200 and tells nobody.
func (e *Engine) announceVerdict(ctx context.Context, v store.PdPendingVerdict) error {
	if e.Announcer == nil {
		return nil
	}
	ctx = causedBy(ctx, v.CausationID)
	switch *v.EventName {
	case verdictActive:
		var ev domain.DeploymentActiveEvent
		if err := json.Unmarshal(v.Payload, &ev); err != nil {
			return fmt.Errorf("%w: %w", errUnreadableVerdict, err)
		}
		ev.EventID, ev.OccurredAt = v.ID, v.OccurredAt
		return e.Announcer.DeploymentActive(ctx, ev)
	case verdictFailed:
		var ev domain.DeploymentFailedEvent
		if err := json.Unmarshal(v.Payload, &ev); err != nil {
			return fmt.Errorf("%w: %w", errUnreadableVerdict, err)
		}
		ev.EventID, ev.OccurredAt = v.ID, v.OccurredAt
		return e.Announcer.DeploymentFailed(ctx, ev)
	case verdictSkipped:
		var ev domain.DeploymentSkippedEvent
		if err := json.Unmarshal(v.Payload, &ev); err != nil {
			return fmt.Errorf("%w: %w", errUnreadableVerdict, err)
		}
		ev.EventID, ev.OccurredAt = v.ID, v.OccurredAt
		return e.Announcer.DeploymentSkipped(ctx, ev)
	}
	return fmt.Errorf("%w: event %q is no verdict on a deployment", errUnreadableVerdict, *v.EventName)
}

// settleVerdicts announces every recorded verdict that is not announced yet, in their order, and cleans up
// after each. What fails stays recorded, for the next verdict, deployment, observation or process. The
// worker runs it.
func (e *Engine) settleVerdicts(ctx context.Context) {
	wctx, done := outlivingStop(ctx)
	defer done()
	q := store.New(e.Pool)
	rows, err := q.ListPendingVerdicts(wctx)
	if err != nil {
		e.log().Warn("which verdicts are still to be announced could not be read; it is tried again", "error", err)
		return
	}
	for _, v := range rows {
		if v.EventName != nil {
			if err := e.announceVerdict(wctx, v); err != nil {
				if errors.Is(err, errUnreadableVerdict) {
					e.log().Warn("a verdict cannot be read by this version and is passed over", "event", *v.EventName, "deployment", deref(v.DeploymentID), "error", err)
					continue
				}
				// The later ones wait: who hears them keeps the state of the last one.
				e.log().Warn("a verdict could not be announced; it is tried again", "event", *v.EventName, "deployment", deref(v.DeploymentID), "error", err)
				return
			}
			if v.Cleanup != nil {
				if err := q.VerdictAnnounced(wctx, v.ID); err != nil {
					e.log().Warn("that a verdict is announced could not be stored; it may be sent again", "deployment", deref(v.DeploymentID), "error", err)
				}
			}
		}
		if v.Cleanup != nil && !e.cleanUpAfter(ctx, q, v) {
			continue
		}
		if err := q.DeletePendingVerdict(wctx, v.ID); err != nil {
			e.log().Warn("a verdict that is dealt with could not be deleted; it may be sent again", "deployment", deref(v.DeploymentID), "error", err)
		}
	}
}

// cleanUpAfter does what a cutover leaves to do, and reports whether that is over. It is over without
// anything done once the deployment is not the live one any more. While a newer one is under way it waits
// for that one's verdict: it would take what only the newer one declares, such as its idp client. Every
// step can be repeated, and one that fails is logged and owed elsewhere.
func (e *Engine) cleanUpAfter(ctx context.Context, q *store.Queries, v store.PdPendingVerdict) bool {
	if stopping(ctx) {
		return false
	}
	var c cleanup
	if err := json.Unmarshal(v.Cleanup, &c); err != nil {
		e.log().Error("what a deployment leaves to clean up is unreadable, so it is not done", "deployment", deref(v.DeploymentID), "error", err)
		return true
	}
	row, err := q.GetDeploymentByID(ctx, deref(v.DeploymentID))
	if errors.Is(err, pgx.ErrNoRows) || err == nil && row.Status != "ACTIVE" {
		return true
	}
	if err != nil {
		return false
	}
	if newer, err := newerStartingForPlace(ctx, q, row); err != nil || newer {
		return false
	}
	var tier store.PdEnvironment
	if row.EnvironmentID != nil {
		if tier, err = q.GetEnvironmentByID(ctx, *row.EnvironmentID); err != nil {
			return errors.Is(err, pgx.ErrNoRows)
		}
	}
	app, service := row.ApplicationName, deref(row.ContainerName)
	if e.Certs != nil && c.LeavesOwnCert {
		e.Certs.AfterDeploy(ctx, app, service, c.ReplacesOwnCert)
	}
	// Only now, once live: a rollback to the previous version must still find its client.
	if e.Resources != nil && c.RetireIdpClient {
		e.retireUndeclaredIdpClient(ctx, app, tier.Name)
	}
	// ...and then the predecessor itself, every step after the frames.
	e.retireAfterCutover(ctx, tier, app, c.Predecessor, service, c.Renamed)
	e.deleteRetiredSettings(ctx, row.ID, app, tier, c.RetiredSettings)
	if c.Endpoints {
		e.settleEndpoints(ctx)
	}
	if e.Egress != nil {
		e.Egress.Reconcile(ctx)
	}
	return !stopping(ctx) // else a step may have been cut off
}
