package homes

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

func open(t *testing.T) *db.Pool {
	t.Helper()
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := db.Migrate(ctx, pool, migrations.FS, db.MigrateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "TRUNCATE pd_service_home"); err != nil {
		t.Fatal(err)
	}
	return pool
}

const id = "11111111-1111-4111-8111-111111111111"

func TestAHomeOutlivesTheProcess(t *testing.T) {
	ctx, pool := context.Background(), open(t)
	h, err := Load(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	if len(h.All()) != 0 || h.Of("dev-a").State != Docker {
		t.Fatal("a service without a row is not at home in Docker")
	}
	want := Home{Service: "dev-a", Application: "env:a", State: TakingOver, ID: id, Problem: "p", ChangedBy: "x"}
	if err := h.Set(ctx, want); err != nil {
		t.Fatal(err)
	}
	if err := h.Set(ctx, Home{Service: "dev-b", Application: "env:b", State: Docker, Problem: "refused"}); err != nil {
		t.Fatal(err)
	}
	again, err := Load(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	got := again.Of("dev-a")
	want.ChangedAt, want.MovingSince = got.ChangedAt, got.ChangedAt
	if got.ChangedAt.IsZero() || got != want || len(again.All()) != 2 || len(again.Away()) != 1 || again.Of("qits_dev-a").State != Docker {
		t.Fatalf("%+v", again.All())
	}
	if err := again.Forget(ctx, "dev-a"); err != nil {
		t.Fatal(err)
	}
	if h, err = Load(ctx, pool); err != nil || h.Of("dev-a").State != Docker || len(h.All()) != 1 {
		t.Fatalf("%v", err)
	}
	// A home elsewhere without its id could never be handed back.
	if err := h.Set(ctx, Home{Service: "dev-c", Application: "env:c", State: Nodes}); err == nil {
		t.Fatal("a home at nodes-control without an id was stored")
	}
}

func TestWhileTheDatabaseIsAwayTheStricterHomeCounts(t *testing.T) {
	ctx, pool := context.Background(), open(t)
	h, err := Load(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Set(ctx, Home{Service: "dev-a", Application: "env:a", State: Nodes, ID: id}); err != nil {
		t.Fatal(err)
	}
	pool.Patience, pool.Pause = time.Millisecond, time.Millisecond
	pool.Close()
	if h.Set(ctx, Home{Service: "dev-b", Application: "env:b", State: TakingOver, ID: id}) == nil || h.Of("dev-b").State != TakingOver {
		t.Fatalf("dev-b is %s", h.Of("dev-b").State)
	}
	if h.Set(ctx, Home{Service: "dev-a", Application: "env:a", State: Docker}) == nil || h.Of("dev-a").State != Nodes {
		t.Fatalf("dev-a is %s", h.Of("dev-a").State)
	}
	if h.Forget(ctx, "dev-a") == nil || h.Of("dev-a").State != Nodes {
		t.Fatalf("dev-a is %s", h.Of("dev-a").State)
	}
}

// The swarm stays with the service in every state, and a row from before the column is in the platform's own.
func TestAHomeKeepsItsSwarm(t *testing.T) {
	ctx, pool := context.Background(), open(t)
	if _, err := pool.Exec(ctx, "INSERT INTO pd_service_home (service, application, home, nodes_id, changed_at, changed_by) VALUES ('dev-old', 'env:old', 'nodes', $1, now(), 'x')", id); err != nil {
		t.Fatal(err)
	}
	h, err := Load(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Set(ctx, Home{Service: "dev-a", Application: "env:a", State: Nodes, ID: id, Swarm: "swarm-2"}); err != nil {
		t.Fatal(err)
	}
	home := h.Of("dev-a")
	home.State, home.ID = Docker, ""
	if err := h.Set(ctx, home); err != nil {
		t.Fatal(err)
	}
	if h, err = Load(ctx, pool); err != nil || h.Of("dev-a").Swarm != "swarm-2" || h.Of("dev-old").Swarm != "" || h.Of("dev-old").State != Nodes {
		t.Fatalf("%+v, %v", h.All(), err)
	}
}
