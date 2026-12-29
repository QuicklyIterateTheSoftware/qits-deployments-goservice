package deploy

// qits-5682: postgres commits a settlement and the connection ends before it said so. The row is then
// settled, and what follows the settlement is still to be done, once.

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

// replyLoser loses the answer to the next commit of a transaction that wrote one of its statuses.
type replyLoser struct {
	status string
	err    error
	armed  bool // read and written by the one goroutine that settles
	lost   int
}

type losingConn struct {
	net.Conn
	l     *replyLoser
	wrote bool // the transaction under way has the status
	lose  bool // the next answer
}

func (c *losingConn) Write(b []byte) (int, error) {
	switch {
	case bytes.Contains(b, []byte("begin\x00")):
		c.wrote = false
	case bytes.Contains(b, []byte("commit\x00")):
		c.lose = c.wrote && c.l.armed
	}
	// A parameter of a Bind has its length before it, which tells it from a word of a statement.
	c.wrote = c.wrote || bytes.Contains(b, append([]byte{0, 0, 0, byte(len(c.l.status))}, c.l.status...))
	return c.Conn.Write(b)
}

func (c *losingConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if !c.lose || err != nil {
		return n, err
	}
	if !bytes.Contains(b[:n], []byte("COMMIT\x00")) {
		return 0, errors.New("the test expected the answer to a commit")
	}
	c.l.armed, c.lose = false, false
	c.l.lost++
	_ = c.Conn.Close()
	return 0, c.l.err
}

// losesReply has the engine's next commit of a row as status land without an answer.
func (h *harness) losesReply(status string, lost error) *replyLoser {
	h.t.Helper()
	l := &replyLoser{status: status, err: lost, armed: true}
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(h.t))
	if err != nil {
		h.t.Fatal(err)
	}
	dial := cfg.ConnConfig.DialFunc
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &losingConn{Conn: conn, l: l}, nil
	}
	pool, err := db.Open(h.ctx, cfg)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(pool.Close)
	h.e.Pool = pool
	return l
}

func (l *replyLoser) wantLost(t *testing.T) {
	t.Helper()
	if l.lost != 1 {
		t.Fatalf("%d answers were lost, want 1", l.lost)
	}
}

// pgx says "conn closed" of a commit in both cases, which domain.InTx does not try again by itself.
var lostReplies = map[string]error{
	"the connection ended":     io.ErrUnexpectedEOF,
	"the connection was reset": &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET},
}

// lostCutOver deploys 2.0.0 of a, whose cutover lands without an answer.
func lostCutOver(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t)
	h.running("", "a")()
	h.newProcess()
	h.completeAll()
	h.spec("2.0.0", plain)
	h.events.reset()
	l := h.losesReply("ACTIVE", io.ErrUnexpectedEOF)
	h.takeRelease("a", "2.0.0")
	h.drain()
	l.wantLost(t)
	h.wantIn(h.env, "a", "2.0.0 ACTIVE", "1.0.0 DECOMMISSIONED")
	h.wantEvents("DeploymentActive", 0)
	return h
}

func (h *harness) becomesStatus(id, status string) {
	h.t.Helper()
	now := time.Now().UTC()
	if err := h.q.UpdateDeploymentStatus(h.ctx, store.UpdateDeploymentStatusParams{ID: id, Status: status, FinishedAt: &now}); err != nil {
		h.t.Fatal(err)
	}
}

func TestACutOverWhoseReplyWasLostIsAnnouncedAndCleanedUpOnce(t *testing.T) {
	for name, lost := range lostReplies {
		t.Run(name, func(t *testing.T) {
			h := newRenameHarness(t)
			h.spec("1.0.0", idpOnly)
			h.ship("qits-old", "1.0.0")
			h.spec("2.0.0", "application: qits-new\nrenamed_from: qits-old\nroutes: /new\n")
			h.events.reset()
			l := h.losesReply("ACTIVE", lost)
			h.ship("qits-new", "2.0.0")
			l.wantLost(t)
			if got := h.state("qits-new"); got != "2.0.0 ACTIVE" {
				t.Fatalf("postgres has %q", got)
			}
			for range 3 {
				h.e.RetryRedeploys(h.ctx)
				h.drain()
			}
			// One for the name that ends and one for the new one.
			h.wantEvents("DeploymentActive", 2)
			at, err := time.Parse(time.RFC3339Nano, h.events.named("DeploymentActive")[1].Payload["finishedAt"].(string))
			if row := h.deployments("qits-new")[0]; err != nil || !at.Equal(*row.FinishedAt) {
				t.Fatalf("announced as finished at %v (%v), the row says %v", at, err, row.FinishedAt)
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
	}
}

func TestACutOverWhoseReplyWasLostLeavesARowThatMovedOn(t *testing.T) {
	for _, status := range []string{"SUPERSEDED", "DECOMMISSIONED", "SCALED_TO_ZERO", "GONE", "FAILED", "ROLLED_BACK", "QUEUED"} {
		t.Run(status, func(t *testing.T) {
			h := lostCutOver(t)
			id := h.deployments("a")[0].ID
			h.becomesStatus(id, status)
			h.docker.ResetCalls()
			h.e.flushSettlements(h.ctx)
			if got := h.deployment(id).Status; got != status {
				t.Fatalf("the row became %s", got)
			}
			// It did go live, which is said. Nothing is cleaned up for it any more.
			h.wantEvents("DeploymentActive", 1)
			if h.e.hasPendingSettlements() || h.pendingVerdicts() != 0 {
				t.Fatal("it is tried again")
			}
		})
	}
	t.Run("ACTIVE by an observation, which announces it too", func(t *testing.T) {
		h := lostCutOver(t)
		h.becomesStatus(h.deployments("a")[0].ID, "GONE")
		h.e.Observer.ObserveOnce(h.ctx)
		h.wantIn(h.env, "a", "2.0.0 ACTIVE", "1.0.0 DECOMMISSIONED")
		h.wantEvents("DeploymentActive", 2)
		h.e.RetryRedeploys(h.ctx)
		h.wantEvents("DeploymentActive", 2)
	})
}

func TestACutOverWhoseReplyWasLostAndANewerDeployment(t *testing.T) {
	t.Run("a release settles it first", func(t *testing.T) {
		h := lostCutOver(t)
		h.spec("2.0.1", plain)
		h.takeRelease("a", "2.0.1")
		h.drain()
		h.e.RetryRedeploys(h.ctx)
		h.wantIn(h.env, "a", "2.0.1 ACTIVE", "2.0.0 DECOMMISSIONED", "1.0.0 DECOMMISSIONED")
		var said []any
		for _, e := range h.events.named("DeploymentActive") {
			said = append(said, e.Payload["version"])
		}
		if !slices.Equal(said, []any{"2.0.0", "2.0.1"}) {
			t.Fatalf("announced %v", said)
		}
	})

	// 2.0.0 has no idp client any more and the newer one has: it must not lose it to the late clean-up.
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
			older := h.deployments("qits-x")[0]
			newer := h.seedDeployment(depSeed{app: "qits-x", status: "STARTING", version: "2.0.1", container: "dev-qits-x"})
			h.e.flushSettlements(h.ctx)
			h.wantEvents("DeploymentActive", 1) // before anything is heard of the newer one
			if got := h.idp.deletes(); len(got) != 0 {
				t.Fatalf("deleted clients %v while the newer one starts", got)
			}
			h.becomesStatus(newer.ID, verdict)
			if verdict == "ACTIVE" {
				h.becomesStatus(older.ID, "DECOMMISSIONED")
			}
			h.e.flushSettlements(h.ctx)
			h.e.settleVerdicts(h.ctx)
			h.wantEvents("DeploymentActive", 1)
			if got := h.idp.deletes(); len(got) != want {
				t.Fatalf("deleted clients %v, want %d", got, want)
			}
			if h.e.hasPendingSettlements() || h.pendingVerdicts() != 0 {
				t.Fatal("it is tried again")
			}
		})
	}
}

// The next process says the event, and deploys nothing twice.
func TestACutOverWhoseReplyWasLostBeforeARestartIsNotDeployedAgain(t *testing.T) {
	h := lostCutOver(t)
	h.e.Pool = h.pool
	h.docker.ResetCalls()
	h.restart()
	h.e.RetryRedeploys(h.ctx)
	h.e.Observer.ObserveOnce(h.ctx)
	h.wantIn(h.env, "a", "2.0.0 ACTIVE", "1.0.0 DECOMMISSIONED")
	if n := h.stops(); n != 0 {
		t.Fatalf("the service was touched %d times", n)
	}
	h.wantEvents("DeploymentFailed", 0)
	h.wantEvents("DeploymentActive", 1)
	h.assertLeverFree("a")
}

// adoptable is a row that an earlier process left STARTING and whose service runs it.
func (h *harness) adoptable() adoptedRow {
	h.t.Helper()
	row := h.seedDeployment(depSeed{app: "a", status: "STARTING", version: "2.0.0", container: "dev-a"})
	h.docker.Put("dev-a", &fakeSvc{
		Image: "x/a:2.0.0", DeploymentID: row.ID, TaskDep: row.ID, Tasks: "Running", Replicas: 1,
		UpdateState: "completed", StartedAt: h.docker.Stamp(), Labels: map[string]string{domain.LabelExposure: "private"},
	})
	return h.e.rowSpec(h.ctx, row)
}

func TestAnAdoptionWhoseReplyWasLostIsAnnouncedOnce(t *testing.T) {
	healthy := swarm.ConvergeResult{Status: swarm.ConvergeHealthy}
	for name, lost := range lostReplies {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			a := h.adoptable()
			l := h.losesReply("ACTIVE", lost)
			h.e.settleAdopted(h.ctx, a, healthy)
			l.wantLost(t)
			for range 3 {
				h.e.RetryRedeploys(h.ctx)
			}
			h.wantEvents("DeploymentActive", 1)
			if got := h.events.named("DeploymentActive")[0].Payload["exposure"]; got != h.exposureOf(a.row.ID) {
				t.Fatalf("announced as %v, recorded as %s", got, h.exposureOf(a.row.ID))
			}
		})
	}
	for _, status := range []string{"SUPERSEDED", "DECOMMISSIONED", "SCALED_TO_ZERO", "GONE", "FAILED", "ACTIVE"} {
		t.Run("which is "+status+" by another hand", func(t *testing.T) {
			h := newHarness(t)
			a := h.adoptable()
			l := h.losesReply("ACTIVE", io.ErrUnexpectedEOF)
			h.e.settleAdopted(h.ctx, a, healthy)
			l.wantLost(t)
			h.becomesStatus(a.row.ID, status)
			h.e.flushSettlements(h.ctx)
			h.wantEvents("DeploymentActive", 1)
			if got := h.deployment(a.row.ID).Status; got != status {
				t.Fatalf("the row became %s", got)
			}
		})
	}
}

func (h *harness) exposureOf(id string) string {
	h.t.Helper()
	var out string
	if err := h.pool.QueryRow(h.ctx, "SELECT exposure FROM pd_deployment_access WHERE deployment_id = $1", id).Scan(&out); err != nil {
		h.t.Fatal(err)
	}
	return out
}

func TestAFailureWhoseReplyWasLostIsAnnouncedOnce(t *testing.T) {
	fails := func(t *testing.T, status string, lost error) (*harness, string) {
		h := newHarness(t)
		row := h.seedDeployment(depSeed{app: "a", status: "STARTING", version: "2.0.0", container: "dev-a"})
		l := h.losesReply(status, lost)
		h.e.recordFailure(h.ctx, failedDeployment{row: row, tierName: "dev", status: status, detail: "why", event: "why"})
		l.wantLost(t)
		if got := h.deployment(row.ID).Status; got != status {
			t.Fatalf("postgres has %s", got)
		}
		return h, row.ID
	}
	for _, status := range []string{"FAILED", "ROLLED_BACK", "IMAGE_MISSING"} {
		for name, lost := range lostReplies {
			t.Run(status+", "+name, func(t *testing.T) {
				h, _ := fails(t, status, lost)
				for range 3 {
					h.e.RetryRedeploys(h.ctx)
				}
				h.wantEvents("DeploymentFailed", 1)
				if got := h.events.named("DeploymentFailed")[0].Payload["status"]; got != status {
					t.Fatalf("announced as %v", got)
				}
			})
		}
	}
	for _, status := range []string{"SUPERSEDED", "DECOMMISSIONED", "ACTIVE", "FAILED"} {
		t.Run("which is "+status+" by another hand", func(t *testing.T) {
			h, id := fails(t, "FAILED", io.ErrUnexpectedEOF)
			h.becomesStatus(id, status)
			h.e.flushSettlements(h.ctx)
			h.wantEvents("DeploymentFailed", 1)
			if got := h.deployment(id).Status; got != status {
				t.Fatalf("the row became %s", got)
			}
		})
	}
}

func TestARecoveryWhoseReplyWasLostIsAnnouncedOnce(t *testing.T) {
	for name, lost := range lostReplies {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			row := h.seedDeployment(depSeed{app: "qits-obs", status: "GONE", version: "1.0.0", container: "dev-qits-obs"})
			h.docker.Put("dev-qits-obs", &fakeSvc{Image: obsImage + "1.0.0", Tasks: "Running"})
			l := h.losesReply("ACTIVE", lost)
			h.e.Observer.ObserveOnce(h.ctx)
			l.wantLost(t)
			if got := h.deployment(row.ID).Status; got != "ACTIVE" {
				t.Fatalf("postgres has %s", got)
			}
			for range 3 {
				h.e.RetryRedeploys(h.ctx)
				h.e.Observer.ObserveOnce(h.ctx)
			}
			h.wantEvents("DeploymentActive", 1)
		})
	}
}

// domain.InTx tries again by itself: what the try before had found out must not be left.
func TestACutOverThatIsOvertakenBetweenTwoTriesIsNotAnnounced(t *testing.T) {
	h := newHarness(t)
	h.running("", "a")()
	h.newProcess()
	h.completeAll()
	h.spec("2.0.0", plain)
	h.events.reset()
	exec := func(sql string) {
		if _, err := h.pool.Exec(h.ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	// The commit itself is refused, after every statement went well.
	exec(`CREATE OR REPLACE FUNCTION refused() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused' USING ERRCODE = '08006'; END $$`)
	exec(`CREATE CONSTRAINT TRIGGER refused AFTER UPDATE ON pd_deployment DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.status = 'ACTIVE' AND NEW.version = '2.0.0') EXECUTE FUNCTION refused()`)
	drop := func() { exec(`DROP TRIGGER IF EXISTS refused ON pd_deployment`) }
	t.Cleanup(drop)
	h.takeRelease("a", "2.0.0")
	overtaken := make(chan struct{})
	go func() {
		defer close(overtaken)
		time.Sleep(time.Second) // tries of 250 ms each
		h.seedDeployment(depSeed{app: "a", status: "ACTIVE", version: "2.0.1", container: "dev-a"})
		drop()
	}()
	h.drain()
	<-overtaken
	h.wantIn(h.env, "a", "2.0.1 ACTIVE", "2.0.0 SUPERSEDED", "1.0.0 ACTIVE") // the seeded row decommissioned nothing
	h.wantEvents("DeploymentActive", 0)
}
