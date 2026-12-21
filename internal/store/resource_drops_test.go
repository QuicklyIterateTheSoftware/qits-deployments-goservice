package store

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
)

// qits-4313: drop dates of retired applications' databases.

func seedEnvNamed(t *testing.T, q *Queries, id, name string) {
	t.Helper()
	if _, err := q.InsertEnvironment(context.Background(), InsertEnvironmentParams{ID: id, Name: name, Network: "qits-env-" + name, CreatedAt: at(0)}); err != nil {
		t.Fatal(err)
	}
}

func pgRow(t *testing.T, q *Queries, id, app, env, database, server string) {
	t.Helper()
	seedResource(t, q, InsertResourceParams{ID: id, ApplicationName: app, EnvironmentName: &env, ResourceName: "db-" + id,
		ResourceType: "postgresql", DatabaseName: &database, RoleName: &database, Server: server})
}

func markIDs[T any](rows []T, id func(T) string) map[string]bool {
	out := map[string]bool{}
	for _, r := range rows {
		out[id(r)] = true
	}
	return out
}

func TestRetiredMeansTheNewestDeploymentIsDecommissionedAndNothingIsLive(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	seedEnvNamed(t, q, "env-dev", "dev")
	seedEnvNamed(t, q, "env-stage", "stage")
	dev, stage := ptr("env-dev"), ptr("env-stage")

	// Retired: older rows keep the word they earned, the newest is DECOMMISSIONED.
	seedDeployment(t, q, "d1", "retired", dev, "FAILED")
	seedDeployment(t, q, "d2", "retired", dev, "SUPERSEDED")
	seedDeployment(t, q, "d3", "retired", dev, "DECOMMISSIONED")
	pgRow(t, q, "r-retired", "retired", "dev", "retired_db", "private")
	seedResource(t, q, InsertResourceParams{ID: "r-retired-idp", ApplicationName: "retired", EnvironmentName: ptr("dev"), ResourceName: "login", ResourceType: "idp-client", ClientID: ptr("c")})
	// Live: the newest deployment is ACTIVE.
	seedDeployment(t, q, "d4", "live", dev, "DECOMMISSIONED")
	seedDeployment(t, q, "d5", "live", dev, "ACTIVE")
	pgRow(t, q, "r-live", "live", "dev", "live_db", "private")
	// Decommissioned newest, but an older row is still ACTIVE: not retired.
	seedDeployment(t, q, "d6", "odd", dev, "ACTIVE")
	seedDeployment(t, q, "d7", "odd", dev, "DECOMMISSIONED")
	pgRow(t, q, "r-odd", "odd", "dev", "odd_db", "private")
	// Never deployed: not retired.
	pgRow(t, q, "r-never", "never", "dev", "never_db", "private")
	// Retired in stage only: its dev row stays.
	seedDeployment(t, q, "d8", "split", stage, "DECOMMISSIONED")
	seedDeployment(t, q, "d9", "split", dev, "ACTIVE")
	pgRow(t, q, "r-split-dev", "split", "dev", "split_db", "private")
	pgRow(t, q, "r-split-stage", "split", "stage", "split_db", "private")
	// No environment: never marked.
	seedResource(t, q, InsertResourceParams{ID: "r-noenv", ApplicationName: "retired", ResourceName: "main", ResourceType: "postgresql", DatabaseName: ptr("x"), RoleName: ptr("x")})

	marked, err := q.MarkRetiredResourcesForDrop(ctx, MarkRetiredResourcesForDropParams{DropAfter: at(60), MarkedAt: at(0), Reason: "found-retired"})
	if err != nil {
		t.Fatal(err)
	}
	got := markIDs(marked, func(r MarkRetiredResourcesForDropRow) string { return r.ResourceID })
	if len(got) != 2 || !got["r-retired"] || !got["r-split-stage"] {
		t.Fatalf("marked %v", got)
	}
	if !marked[0].DropAfter.Equal(at(60)) {
		t.Fatalf("drop after %v", marked[0].DropAfter)
	}
	drop, err := q.GetResourceDrop(ctx, "r-retired")
	if err != nil || !drop.MarkedAt.Equal(at(0)) || drop.Reason != "found-retired" {
		t.Fatalf("drop %+v %v", drop, err)
	}

	// A second pass marks nothing and keeps the first date.
	again, err := q.MarkRetiredResourcesForDrop(ctx, MarkRetiredResourcesForDropParams{DropAfter: at(120), MarkedAt: at(1), Reason: "found-retired"})
	if err != nil || len(again) != 0 {
		t.Fatalf("again %+v %v", again, err)
	}
	if d, _ := q.GetResourceDrop(ctx, "r-retired"); !d.DropAfter.Equal(at(60)) {
		t.Fatalf("date moved: %+v", d)
	}
}

func TestMarkingOnRetireCoversOnlyThatApplicationsPostgresRows(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	pgRow(t, q, "r-a1", "a", "dev", "a_one", "private")
	pgRow(t, q, "r-a2", "a", "dev", "a_two", "public")
	pgRow(t, q, "r-a-stage", "a", "stage", "a_one", "private")
	pgRow(t, q, "r-b", "b", "dev", "b_one", "private")
	seedResource(t, q, InsertResourceParams{ID: "r-a-idp", ApplicationName: "a", EnvironmentName: ptr("dev"), ResourceName: "login", ResourceType: "idp-client", ClientID: ptr("c")})

	rows, err := q.MarkResourcesForDrop(ctx, MarkResourcesForDropParams{DropAfter: at(60), MarkedAt: at(0), Reason: "retired", ApplicationName: "a", EnvironmentName: ptr("dev")})
	if err != nil {
		t.Fatal(err)
	}
	got := markIDs(rows, func(r MarkResourcesForDropRow) string { return r.ResourceID })
	if len(got) != 2 || !got["r-a1"] || !got["r-a2"] {
		t.Fatalf("marked %v", got)
	}
	// A repeated retire keeps the first date.
	rows, err = q.MarkResourcesForDrop(ctx, MarkResourcesForDropParams{DropAfter: at(90), MarkedAt: at(1), Reason: "retired", ApplicationName: "a", EnvironmentName: ptr("dev")})
	if err != nil || len(rows) != 0 {
		t.Fatalf("again %+v %v", rows, err)
	}
}

func TestDropDatesOfLiveApplicationsAndGoneRowsAreCleared(t *testing.T) {
	ctx := context.Background()
	q, pool := setup(t)
	seedEnvNamed(t, q, "env-dev", "dev")
	dev := ptr("env-dev")
	seedDeployment(t, q, "d1", "back", dev, "DECOMMISSIONED")
	seedDeployment(t, q, "d2", "back", dev, "QUEUED")
	pgRow(t, q, "r-back", "back", "dev", "back_db", "private")
	seedDeployment(t, q, "d3", "gone", dev, "DECOMMISSIONED")
	pgRow(t, q, "r-gone", "gone", "dev", "gone_db", "public")
	pgRow(t, q, "r-never", "never", "dev", "never_db", "public")
	for _, app := range []string{"back", "gone", "never"} {
		if _, err := q.MarkResourcesForDrop(ctx, MarkResourcesForDropParams{DropAfter: at(60), MarkedAt: at(0), Reason: "retired", ApplicationName: app, EnvironmentName: ptr("dev")}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `INSERT INTO pd_resource_drop (resource_id, drop_after, marked_at, reason) VALUES ('no-such-row', $1, $1, 'retired')`, at(0)); err != nil {
		t.Fatal(err)
	}

	n, err := q.DeleteOrphanResourceDrops(ctx)
	if err != nil || n != 1 {
		t.Fatalf("orphans %d %v", n, err)
	}
	unmarked, err := q.UnmarkLiveResourceDrops(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(unmarked) != 2 || unmarked[0].ID != "r-back" || unmarked[1].ID != "r-never" {
		t.Fatalf("unmarked %+v", unmarked)
	}
	if unmarked[0].ApplicationName != "back" || *unmarked[0].DatabaseName != "back_db" || unmarked[0].Server != "private" || *unmarked[0].EnvironmentName != "dev" {
		t.Fatalf("unmarked row %+v", unmarked[0])
	}
	if _, err := q.GetResourceDrop(ctx, "r-gone"); err != nil {
		t.Fatalf("the retired row keeps its date: %v", err)
	}

	n, err = q.ClearResourceDrop(ctx, "r-gone")
	if err != nil || n != 1 {
		t.Fatalf("clear %d %v", n, err)
	}
	if _, err := q.GetResourceDrop(ctx, "r-gone"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("cleared: %v", err)
	}
	if n, _ := q.ClearResourceDrop(ctx, "r-gone"); n != 0 {
		t.Fatal("clearing twice clears nothing")
	}
}

func TestDueDropsAndServerListings(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	pgRow(t, q, "r-late", "a", "dev", "a_db", "private")
	pgRow(t, q, "r-early", "b", "dev", "b_db", "private")
	pgRow(t, q, "r-future", "c", "dev", "c_db", "public")
	seedResource(t, q, InsertResourceParams{ID: "r-idp", ApplicationName: "a", EnvironmentName: ptr("dev"), ResourceName: "login", ResourceType: "idp-client", ClientID: ptr("c")})
	pgRow(t, q, "r-stage", "a", "stage", "a_db", "private")
	for app, after := range map[string]int{"a": 20, "b": 10, "c": 90} {
		if _, err := q.MarkResourcesForDrop(ctx, MarkResourcesForDropParams{DropAfter: at(after), MarkedAt: at(0), Reason: "retired", ApplicationName: app, EnvironmentName: ptr("dev")}); err != nil {
			t.Fatal(err)
		}
	}

	due, err := q.ListDueResourceDrops(ctx, at(30))
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "due", idsOf(due, func(r ListDueResourceDropsRow) string { return r.ID }), []string{"r-early", "r-late"})
	if d := due[1]; d.ApplicationName != "a" || *d.DatabaseName != "a_db" || *d.RoleName != "a_db" || d.Server != "private" || *d.EnvironmentName != "dev" || !d.DropAfter.Equal(at(20)) || d.Reason != "retired" {
		t.Fatalf("due row %+v", d)
	}

	onPrivate, err := q.ListResourcesOnServer(ctx, ListResourcesOnServerParams{EnvironmentName: ptr("dev"), Server: "private"})
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "private dev", idsOf(onPrivate, func(r ListResourcesOnServerRow) string { return r.ID }), []string{"r-late", "r-early"})
	onPublic, _ := q.ListResourcesOnServer(ctx, ListResourcesOnServerParams{EnvironmentName: ptr("dev"), Server: "public"})
	sameIDs(t, "public dev", idsOf(onPublic, func(r ListResourcesOnServerRow) string { return r.ID }), []string{"r-idp", "r-future"})
}

func TestUndroppedKeptDatabases(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	for i, kept := range []*string{ptr("kept_b"), ptr("kept_a"), ptr(""), nil, ptr("kept_dropped"), ptr("kept_a")} {
		p := InsertDatabaseMoveParams{ID: newID(), BatchID: "b", ApplicationName: "a", EnvironmentName: "dev", ResourceName: "db",
			SourceServer: "public", SourceDatabase: "s", TargetServer: "private", TargetDatabase: "t", KeptDatabase: kept,
			Origin: "OPERATOR", State: "MOVED", CreatedAt: at(i)}
		if kept != nil && *kept == "kept_dropped" {
			p.DroppedAt = ptr(at(1))
		}
		if _, err := q.InsertDatabaseMove(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	got, err := q.ListUndroppedKeptDatabases(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "kept", got, []string{"kept_a", "kept_b"})
}

func TestARowWithNoEnvironmentIsOnTheServerInEveryEnvironment(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	pgRow(t, q, "r-dev", "a", "dev", "a_db", "public")
	seedResource(t, q, InsertResourceParams{ID: "r-noenv", ApplicationName: "boot", ResourceName: "main", ResourceType: "postgresql",
		DatabaseName: ptr("a_db"), RoleName: ptr("a_db"), Server: "public"})
	seedResource(t, q, InsertResourceParams{ID: "r-noenv-private", ApplicationName: "boot", ResourceName: "other", ResourceType: "postgresql",
		DatabaseName: ptr("b_db"), RoleName: ptr("b_db"), Server: "private"})

	dev, err := q.ListResourcesOnServer(ctx, ListResourcesOnServerParams{EnvironmentName: ptr("dev"), Server: "public"})
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "dev public", idsOf(dev, func(r ListResourcesOnServerRow) string { return r.ID }), []string{"r-dev", "r-noenv"})
	stage, _ := q.ListResourcesOnServer(ctx, ListResourcesOnServerParams{EnvironmentName: ptr("stage"), Server: "public"})
	sameIDs(t, "stage public", idsOf(stage, func(r ListResourcesOnServerRow) string { return r.ID }), []string{"r-noenv"})
}
