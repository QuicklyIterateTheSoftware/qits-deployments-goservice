package deploy

// qits-5758: the process ends after postgres has the verdict and before its event is out, or before the
// cleaning up after a cutover is done. The next one does what is left, once.

import (
	"io"
	"os"
	"slices"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"gopkg.in/yaml.v3"

	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

func (h *harness) pendingVerdicts() (n int) {
	h.t.Helper()
	if err := h.pool.QueryRow(h.ctx, "SELECT count(*) FROM pd_pending_verdict").Scan(&n); err != nil {
		h.t.Fatal(err)
	}
	return n
}

// diesAfter runs verdict, whose transaction writes status, in a process that ends as soon as postgres has
// it, and then starts the next one.
func (h *harness) diesAfter(status string, verdict func()) {
	h.t.Helper()
	h.events.reset()
	l := h.losesReply(status, io.ErrUnexpectedEOF)
	h.events.isDown(true) // it says nothing to anybody any more
	verdict()
	h.events.isDown(false)
	l.wantLost(h.t)
	if got := h.events.all(); slices.ContainsFunc(got, func(e sentEvent) bool { return isVerdict(e.Name) }) {
		h.t.Fatalf("announced before the restart: %v", got)
	}
	h.e.Pool = h.pool
	for range 2 {
		h.restart()
		h.e.RetryRedeploys(h.ctx)
		h.e.Observer.ObserveOnce(h.ctx)
	}
}

func isVerdict(name string) bool {
	return name == "DeploymentActive" || name == "DeploymentFailed" || name == "DeploymentSkipped"
}

// wantVerdict wants name as the only verdict that was announced.
func (h *harness) wantVerdict(name string, payload map[string]any) sentEvent {
	h.t.Helper()
	got := slices.DeleteFunc(h.events.all(), func(e sentEvent) bool { return !isVerdict(e.Name) })
	if len(got) != 1 || got[0].Name != name {
		h.t.Fatalf("announced %v, want one %s", got, name)
	}
	for k, want := range payload {
		if got[0].Payload[k] != want {
			h.t.Fatalf("%s is %v, want %v", k, got[0].Payload[k], want)
		}
	}
	return got[0]
}

func TestAVerdictBeforeARestartIsAnnouncedByTheNextProcess(t *testing.T) {
	t.Run("a cutover, with its cleaning up", func(t *testing.T) {
		h := newRenameHarness(t)
		h.spec("1.0.0", idpOnly)
		h.ship("qits-old", "1.0.0")
		h.spec("2.0.0", "application: qits-new\nrenamed_from: qits-old\nroutes: /new\n")
		h.diesAfter("ACTIVE", func() { h.ship("qits-new", "2.0.0") })
		var said []any
		for _, e := range h.events.named("DeploymentActive") {
			said = append(said, e.Payload["applicationName"])
		}
		if !slices.Equal(said, []any{"qits-old", "qits-new"}) {
			t.Fatalf("announced %v", said)
		}
		if got := h.state("qits-old"); got != "1.0.0 DECOMMISSIONED" {
			t.Fatalf("the predecessor is %q", got)
		}
		if n := len(h.docker.CallsLike("service", "rm")); n != 1 {
			t.Fatalf("the predecessor's service was removed %d times", n)
		}
		if got := h.idp.deletes(); len(got) != 1 {
			t.Fatalf("deleted clients %v", got)
		}
	})
	t.Run("a cutover that gives up the idp client", func(t *testing.T) {
		h := newRenameHarness(t)
		h.spec("1.0.0", idpOnly)
		h.ship("qits-x", "1.0.0")
		h.spec("2.0.0", plain)
		h.diesAfter("ACTIVE", func() { h.ship("qits-x", "2.0.0") })
		h.wantVerdict("DeploymentActive", map[string]any{"version": "2.0.0"})
		if got := h.idp.deletes(); len(got) != 1 {
			t.Fatalf("deleted clients %v", got)
		}
	})
	t.Run("an adoption", func(t *testing.T) {
		h := newHarness(t)
		a := h.adoptable()
		h.diesAfter("ACTIVE", func() { h.e.settleAdopted(h.ctx, a, swarm.ConvergeResult{Status: swarm.ConvergeHealthy}) })
		h.wantVerdict("DeploymentActive", map[string]any{"deploymentId": a.row.ID, "exposure": "private"})
	})
	t.Run("a recovery by observation", func(t *testing.T) {
		h := newHarness(t)
		row := h.seedDeployment(depSeed{app: "qits-obs", status: "GONE", version: "1.0.0", container: "dev-qits-obs"})
		h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "1.0.0", DeploymentID: row.ID, Tasks: "Running"})
		h.diesAfter("ACTIVE", func() { h.e.Observer.ObserveOnce(h.ctx) })
		h.wantVerdict("DeploymentActive", map[string]any{"deploymentId": row.ID})
	})
	for _, status := range []string{"FAILED", "ROLLED_BACK", "IMAGE_MISSING"} {
		t.Run("a deployment that is "+status, func(t *testing.T) {
			h := newHarness(t)
			row := h.seedDeployment(depSeed{app: "a", status: "STARTING", version: "2.0.0", container: "dev-a", causation: "0198c0de-0000-7000-8000-000000000001"})
			h.diesAfter(status, func() {
				h.e.recordFailure(h.ctx, failedDeployment{row: row, tierName: "dev", status: status, detail: "why\nand the logs", event: "why"})
			})
			e := h.wantVerdict("DeploymentFailed", map[string]any{"deploymentId": row.ID, "status": status, "detail": "why"})
			if e.Parent != *row.CausationID {
				t.Fatalf("caused by %q", e.Parent)
			}
		})
	}
	t.Run("a refused application", func(t *testing.T) {
		h := newHarness(t)
		in := h.input(rel{app: "a", version: "2.0.0"})
		in.state = &releaseState{}
		h.diesAfter("FAILED", func() {
			h.e.refuseInTiers(h.ctx, in, "a", h.tiers(), spec.Defaults(), "sha", "blue", "[refused]")
		})
		h.wantVerdict("DeploymentFailed", map[string]any{"deploymentId": h.deployments("a")[0].ID, "status": "FAILED", "detail": "[refused]", "variant": "blue"})
	})
	t.Run("a refused release", func(t *testing.T) {
		h := newHarness(t)
		in := h.input(rel{app: "a", version: "2.0.0"})
		in.state = &releaseState{}
		h.diesAfter("UNMET", func() { h.e.refuseRelease(h.ctx, in, nil, "a", h.tiers(), "[refused]", true) })
		h.wantVerdict("DeploymentFailed", map[string]any{"status": "DECLARATION_REFUSED", "detail": "[refused]", "deploymentId": nil})
	})
	t.Run("a skipped release", func(t *testing.T) {
		h := newHarness(t)
		h.retired("qits-x", "routes: /x\n")
		h.releaseRequests(true)
		h.diesAfter("DECOMMISSIONED", func() { h.released("qits-x", "1.1.0") })
		h.wantVerdict("DeploymentSkipped", map[string]any{"version": "1.1.0", "deploymentId": h.deployments("qits-x")[0].ID})
	})
	t.Run("a retirement", func(t *testing.T) {
		h := newHarness(t)
		h.spec("1.0.0", "routes: /x\n")
		h.ship("qits-x", "1.0.0")
		h.diesAfter("DECOMMISSIONED", func() { h.retire("qits-x") })
		if e := h.wantVerdict("DeploymentActive", nil); len(e.Payload["endpoints"].([]any)) != 0 {
			t.Fatalf("announced %v", e.Payload)
		}
	})
}

func (h *harness) tiers() []store.PdEnvironment { return []store.PdEnvironment{h.env} }

func TestAReleaseThatIsNoFaultIsNotAnnounced(t *testing.T) {
	h := newHarness(t)
	in := h.input(rel{app: "a", version: "2.0.0"})
	in.state = &releaseState{}
	h.e.refuseRelease(h.ctx, in, nil, "a", h.tiers(), "it deploys nothing", false)
	if n := len(h.events.all()); n != 0 || h.pendingVerdicts() != 0 {
		t.Fatalf("%d events, %d pending", n, h.pendingVerdicts())
	}
}

// The process ends between the event and the deletion of its row.
func TestAVerdictThatIsSentAgainIsTheSameEvent(t *testing.T) {
	h := newHarness(t)
	row := h.seedDeployment(depSeed{app: "a", status: "STARTING", version: "2.0.0", container: "dev-a"})
	repair := h.breaks("pd_pending_verdict", "DELETE", "true", "57014")
	h.e.recordFailure(h.ctx, failedDeployment{row: row, tierName: "dev", status: "FAILED", detail: "a <b> & ü", event: "a <b> & ü"})
	h.wantEvents("DeploymentFailed", 1)
	time.Sleep(2 * time.Millisecond)
	repair()
	h.restart()
	h.restart()
	sent := h.events.named("DeploymentFailed")
	if len(sent) != 2 || sent[0].ID != sent[1].ID || sent[0].Body != sent[1].Body {
		t.Fatalf("sent %+v", sent)
	}
	if h.pendingVerdicts() != 0 {
		t.Fatal("it is sent a third time")
	}
}

// Neither qits-events nor the outbox took it.
func TestAVerdictThatCannotBeSentIsKeptAndTheOrderToo(t *testing.T) {
	h := newHarness(t)
	h.events.isDown(true)
	for _, v := range []string{"2.0.0", "2.0.1"} {
		row := h.seedDeployment(depSeed{app: "a", status: "STARTING", version: v, container: "dev-a"})
		h.e.recordFailure(h.ctx, failedDeployment{row: row, tierName: "dev", status: "FAILED", detail: "why", event: "why"})
	}
	if n := h.pendingVerdicts(); n != 2 {
		t.Fatalf("%d are kept", n)
	}
	h.events.isDown(false)
	h.e.RetryRedeploys(h.ctx)
	var said []any
	for _, e := range h.events.named("DeploymentFailed") {
		said = append(said, e.Payload["version"])
	}
	if !slices.Equal(said, []any{"2.0.0", "2.0.1"}) || h.pendingVerdicts() != 0 {
		t.Fatalf("announced %v, %d are kept", said, h.pendingVerdicts())
	}
}

// 2.0.0 has no idp client any more and the newer one has.
func TestTheCleaningUpAfterARestartLeavesANewerDeploymentAlone(t *testing.T) {
	for verdict, want := range map[string]int{"ACTIVE": 0, "FAILED": 1} {
		t.Run("one under way that becomes "+verdict, func(t *testing.T) {
			h := newRenameHarness(t)
			h.spec("1.0.0", idpOnly)
			h.ship("qits-x", "1.0.0")
			h.spec("2.0.0", plain)
			h.events.reset()
			l := h.losesReply("ACTIVE", io.ErrUnexpectedEOF)
			h.ship("qits-x", "2.0.0")
			l.wantLost(t)
			h.e.Pool = h.pool
			older := h.deployments("qits-x")[0]
			newer := h.seedDeployment(depSeed{app: "qits-x", status: "STARTING", version: "2.0.1", container: "dev-qits-x"})
			h.newProcess()
			for range 2 {
				h.e.settleVerdicts(h.ctx)
				h.wantVerdict("DeploymentActive", map[string]any{"version": "2.0.0"})
				if got := h.idp.deletes(); len(got) != 0 || h.pendingVerdicts() != 1 {
					t.Fatalf("deleted clients %v, %d pending, while the newer one starts", got, h.pendingVerdicts())
				}
			}
			h.becomesStatus(newer.ID, verdict)
			if verdict == "ACTIVE" {
				h.becomesStatus(older.ID, "DECOMMISSIONED")
			}
			h.e.settleVerdicts(h.ctx)
			if got := h.idp.deletes(); len(got) != want || h.pendingVerdicts() != 0 {
				t.Fatalf("deleted clients %v, want %d; %d pending", got, want, h.pendingVerdicts())
			}
			h.wantEvents("DeploymentActive", 1)
		})
	}
}

// The newer release is in the queue already when postgres does not answer for the older one, which docker
// still watched (worker-6 on qits-5758).
func TestAVerdictThatIsNotAnsweredIsSettledBeforeTheNextDeploymentOfItsPlace(t *testing.T) {
	for _, committed := range []bool{true, false} {
		t.Run(map[bool]string{true: "the answer is lost", false: "the commit is refused"}[committed], func(t *testing.T) {
			h := newHarness(t)
			h.running("", "a")()
			h.newProcess()
			h.spec("2.0.0", plain)
			h.spec("2.0.1", plain)
			h.takeRelease("a", "2.0.0")
			for len(h.e.watches) == 0 {
				(<-h.e.workCh)(h.ctx)
			}
			h.events.reset()
			h.takeRelease("a", "2.0.1")
			if committed {
				defer h.losesReply("ACTIVE", io.ErrUnexpectedEOF).wantLost(t)
			} else {
				// Refused once: a sequence keeps its value when the transaction is rolled back.
				for _, sql := range []string{
					`DROP SEQUENCE IF EXISTS refusals`, `CREATE SEQUENCE refusals`,
					`CREATE OR REPLACE FUNCTION refused_once() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('refusals') = 1 THEN RAISE EXCEPTION 'refused' USING ERRCODE = '57014'; END IF; RETURN NEW; END $$`,
					`CREATE TRIGGER refused_once BEFORE UPDATE ON pd_deployment FOR EACH ROW WHEN (NEW.status = 'ACTIVE' AND NEW.version = '2.0.0') EXECUTE FUNCTION refused_once()`,
				} {
					if _, err := h.pool.Exec(h.ctx, sql); err != nil {
						t.Fatal(err)
					}
				}
				t.Cleanup(func() { _, _ = h.pool.Exec(h.ctx, `DROP TRIGGER IF EXISTS refused_once ON pd_deployment`) })
			}
			h.docker.End("dev-a", "completed", "")
			h.completeAll()
			h.drain()
			h.wantIn(h.env, "a", "2.0.1 ACTIVE", "2.0.0 DECOMMISSIONED", "1.0.0 DECOMMISSIONED")
			var said []any
			for _, e := range h.events.all() {
				if e.Name == "DeploymentActive" {
					said = append(said, e.Name+" "+e.Payload["version"].(string))
				}
			}
			if !slices.Equal(said, []any{"DeploymentActive 2.0.0", "DeploymentActive 2.0.1"}) {
				t.Fatalf("announced %v", said)
			}
		})
	}
}

func TestAVerdictOfADeploymentThatIsGoneIsStillAnnounced(t *testing.T) {
	h := lostCutOver(t)
	if _, err := h.pool.Exec(h.ctx, "DELETE FROM pd_deployment WHERE id = $1", h.deployments("a")[0].ID); err != nil {
		t.Fatal(err)
	}
	h.e.Pool = h.pool
	h.newProcess()
	h.e.settleVerdicts(h.ctx)
	h.wantEvents("DeploymentActive", 1)
	if h.pendingVerdicts() != 0 {
		t.Fatal("it is kept")
	}
}

func TestPendingVerdictAgeGaugeAndRule(t *testing.T) {
	h := newHarness(t)
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(h.ctx) })
	if err := h.e.RegisterGauges(provider.Meter("test")); err != nil {
		t.Fatal(err)
	}
	age := func() float64 {
		t.Helper()
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(h.ctx, &rm); err != nil {
			t.Fatal(err)
		}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.Name == MetricPendingVerdictAge {
					pts := m.Data.(metricdata.Gauge[float64]).DataPoints
					if len(pts) == 1 {
						return pts[0].Value
					}
				}
			}
		}
		t.Fatalf("metric %s not observed", MetricPendingVerdictAge)
		return 0
	}

	// Empty table reports 0.
	if got := age(); got != 0 {
		t.Fatalf("empty table age = %v, want 0", got)
	}

	// Cleanup-only row waiting on a newer STARTING deployment of the same place does not raise the gauge.
	active := h.seedDeployment(depSeed{app: "qits-a", status: "ACTIVE", version: "1.0.0", container: "dev-qits-a"})
	starting := h.seedDeployment(depSeed{app: "qits-a", status: "STARTING", version: "2.0.0", container: "dev-qits-a"})
	cleanupID := ids.New().String()
	if _, err := h.pool.Exec(h.ctx,
		`INSERT INTO pd_pending_verdict (id, deployment_id, event_name, payload, occurred_at, cleanup) VALUES ($1, $2, NULL, NULL, $3, '{"endpoints":true}')`,
		cleanupID, active.ID, time.Now().Add(-15*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if got := age(); got != 0 {
		t.Fatalf("cleanup waiting on newer STARTING age = %v, want 0", got)
	}

	// An unannounced verdict row raises the gauge with its age in seconds.
	verdictID := ids.New().String()
	if _, err := h.pool.Exec(h.ctx,
		`INSERT INTO pd_pending_verdict (id, deployment_id, event_name, payload, occurred_at) VALUES ($1, $2, 'DeploymentFailed', '{}', $3)`,
		verdictID, starting.ID, time.Now().Add(-12*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if got := age(); got < 700 || got > 780 {
		t.Fatalf("unannounced verdict age = %v, want ~720s", got)
	}

	// Removing the unannounced verdict and ending the newer STARTING deployment exposes the stuck cleanup row.
	if _, err := h.pool.Exec(h.ctx, `DELETE FROM pd_pending_verdict WHERE id = $1`, verdictID); err != nil {
		t.Fatal(err)
	}
	h.becomesStatus(starting.ID, "FAILED")
	if got := age(); got < 850 || got > 960 {
		t.Fatalf("stuck cleanup age = %v, want ~900s", got)
	}

	// Verify observability.yml declares the 10-minute rule for this gauge.
	raw, err := os.ReadFile("../../.config/qits/observability.yml")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Rules []struct {
			ID          string  `yaml:"id"`
			Description string  `yaml:"description"`
			Metric      string  `yaml:"metric"`
			Aggregation string  `yaml:"aggregation"`
			Window      string  `yaml:"window"`
			Warn        float64 `yaml:"warn"`
			Crit        float64 `yaml:"crit"`
		} `yaml:"rules"`
	}
	if err := yaml.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, r := range file.Rules {
		if r.Metric == MetricPendingVerdictAge {
			found = true
			if r.ID != "pending-verdict-age" || r.Aggregation != "max" || r.Window != "5m" || r.Warn != 60 || r.Crit != 600 {
				t.Fatalf("unexpected rule %+v", r)
			}
			if len(r.Description) == 0 || len(r.Description) > 280 {
				t.Fatalf("rule description length = %d, want 1..280", len(r.Description))
			}
		}
	}
	if !found {
		t.Fatalf("no observability rule for %s", MetricPendingVerdictAge)
	}
}

func TestUnreadableVerdictIsPassedOverWithoutBlockingLaterVerdicts(t *testing.T) {
	for name, tc := range map[string]struct {
		eventName string
		payload   string
	}{
		"unknown event name": {"DeploymentFromTheFuture", `{}`},
		"corrupt payload":    {verdictFailed, `{"applicationName":123}`},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			poisonID := ids.New().String()
			if _, err := h.pool.Exec(h.ctx,
				`INSERT INTO pd_pending_verdict (id, deployment_id, event_name, payload, occurred_at) VALUES ($1, NULL, $2, $3::jsonb, $4)`,
				poisonID, tc.eventName, tc.payload, time.Now().Add(-time.Minute)); err != nil {
				t.Fatal(err)
			}
			row := h.seedDeployment(depSeed{app: "a", status: "STARTING", version: "2.0.0", container: "dev-a"})
			h.e.recordFailure(h.ctx, failedDeployment{row: row, tierName: "dev", status: "FAILED", detail: "boom", event: "boom"})
			h.wantVerdict("DeploymentFailed", map[string]any{"deploymentId": row.ID, "version": "2.0.0"})
			// The unreadable row stays in pd_pending_verdict so it is not silently lost and still alerts.
			if n := h.pendingVerdicts(); n != 1 {
				t.Fatalf("pending verdicts = %d, want 1 (the unreadable row)", n)
			}
			// A subsequent settleVerdicts passes over it again without re-sending the already-settled verdict.
			h.e.settleVerdicts(h.ctx)
			h.wantEvents("DeploymentFailed", 1)
			if n := h.pendingVerdicts(); n != 1 {
				t.Fatalf("pending verdicts after second settle = %d, want 1", n)
			}
		})
	}
}

func TestRecordFailureSanitizesInvalidUTF8AndNUL(t *testing.T) {
	h := newHarness(t)
	row := h.seedDeployment(depSeed{app: "a", status: "STARTING", version: "2.0.0", container: "dev-a"})
	h.e.recordFailure(h.ctx, failedDeployment{
		row:      row,
		tierName: "dev",
		status:   "FAILED",
		detail:   "bad\x00byte\xff\xfeend",
		event:    "evt\x00\xff",
	})
	got := h.deployment(row.ID)
	if got.Status != "FAILED" {
		t.Fatalf("status = %s, want FAILED", got.Status)
	}
	if deref(got.Detail) != "badbyte?end" {
		t.Fatalf("stored detail = %q, want %q", deref(got.Detail), "badbyte?end")
	}
	h.wantVerdict("DeploymentFailed", map[string]any{"deploymentId": row.ID, "detail": "evt?"})
	if h.pendingVerdicts() != 0 {
		t.Fatalf("pending verdicts = %d, want 0", h.pendingVerdicts())
	}
}
