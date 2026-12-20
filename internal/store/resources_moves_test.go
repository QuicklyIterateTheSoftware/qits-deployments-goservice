package store

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
)

func seedResource(t *testing.T, q *Queries, p InsertResourceParams) PdResource {
	t.Helper()
	if p.ID == "" {
		p.ID = newID()
	}
	if p.Password == "" {
		p.Password = "pw"
	}
	if p.Server == "" {
		p.Server = "public"
	}
	if p.CreatedAt.IsZero() {
		p.CreatedAt = at(0)
	}
	r, err := q.InsertResource(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestResourcesRoundTrip(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)

	env := ptr("dev")
	db := seedResource(t, q, InsertResourceParams{ID: "r-db", ApplicationName: "app", EnvironmentName: env, ResourceName: "main", ResourceType: "postgresql", DatabaseName: ptr("app_dev"), RoleName: ptr("app_dev_role")})
	eq(t, "default server", db.Server, "public")
	sval(t, "database", db.DatabaseName, "app_dev")
	if db.ClientID != nil || db.LastProvisionedAt != nil {
		t.Fatalf("client and provisioned-at should be null: %+v", db)
	}
	idp := seedResource(t, q, InsertResourceParams{ID: "r-idp", ApplicationName: "app", EnvironmentName: env, ResourceName: "login", ResourceType: "idp-client", ClientID: ptr("app-client"), LastProvisionedAt: ptr(at(1))})
	if idp.DatabaseName != nil || idp.RoleName != nil {
		t.Fatalf("an idp-client leaves database and role null: %+v", idp)
	}
	seedResource(t, q, InsertResourceParams{ID: "r-plat", ApplicationName: "app", ResourceName: "main", ResourceType: "postgresql", DatabaseName: ptr("app_plat"), RoleName: ptr("app_plat_role"), Server: "private"})

	// pd_resource: UNIQUE NULLS NOT DISTINCT (application_name, environment_name, resource_name).
	// A platform-plane resource (null environment) is unique because its nulls are not distinct.
	if _, err := q.InsertResource(ctx, InsertResourceParams{ID: "r-plat-2", ApplicationName: "app", ResourceName: "main", ResourceType: "postgresql", Password: "x", CreatedAt: at(0), Server: "public"}); err == nil {
		t.Fatal("two null-environment resources with the same key must collide")
	}
	// ...while a different application, a named environment or another resource name is fine.
	seedResource(t, q, InsertResourceParams{ID: "r-plat-3", ApplicationName: "other", ResourceName: "main", ResourceType: "postgresql"})
	seedResource(t, q, InsertResourceParams{ID: "r-plat-4", ApplicationName: "app", ResourceName: "second", ResourceType: "postgresql"})
	if _, err := q.InsertResource(ctx, InsertResourceParams{ID: "r-bad", ApplicationName: "bad", ResourceName: "x", ResourceType: "postgresql", Password: "x", CreatedAt: at(0), Server: "weird"}); err == nil {
		t.Fatal("ck_pd_resource_server only admits public and private")
	}

	one, err := q.GetResourceOne(ctx, GetResourceOneParams{ApplicationName: "app", EnvironmentName: env, ResourceName: "main"})
	if err != nil || one.ID != "r-db" {
		t.Fatalf("get one (env): %+v %v", one, err)
	}
	one, err = q.GetResourceOne(ctx, GetResourceOneParams{ApplicationName: "app", ResourceName: "main"})
	if err != nil || one.ID != "r-plat" {
		t.Fatalf("get one matches a null environment: %+v %v", one, err)
	}
	if _, err := q.GetResourceOne(ctx, GetResourceOneParams{ApplicationName: "app", ResourceName: "absent"}); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("missing: %v", err)
	}

	byDB, err := q.ListResourcesByDatabase(ctx, ptr("app_dev"))
	if err != nil || len(byDB) != 1 || byDB[0].ID != "r-db" {
		t.Fatalf("by database: %+v %v", byDB, err)
	}
	byRole, err := q.ListResourcesByRole(ctx, ptr("app_plat_role"))
	if err != nil || len(byRole) != 1 || byRole[0].ID != "r-plat" {
		t.Fatalf("by role: %+v %v", byRole, err)
	}
	byClient, err := q.ListResourcesByClientID(ctx, ptr("app-client"))
	if err != nil || len(byClient) != 1 || byClient[0].ID != "r-idp" {
		t.Fatalf("by client: %+v %v", byClient, err)
	}
	if !byClient[0].LastProvisionedAt.Equal(at(1)) {
		t.Fatalf("last provisioned: %v", byClient[0].LastProvisionedAt)
	}

	forEnv, err := q.ListResourcesForAppAndEnv(ctx, ListResourcesForAppAndEnvParams{ApplicationName: "app", EnvironmentName: env})
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "ordered by resource name", idsOf(forEnv, func(r PdResource) string { return r.ID }), []string{"r-idp", "r-db"})

	claims, err := q.ListDatabaseClaims(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(claims) != 2 {
		t.Fatalf("want the two postgres claims that name a database, got %d", len(claims))
	}
	eq(t, "first claim ordered by database name", *claims[0].DatabaseName, "app_dev")
	sval(t, "claim env", claims[0].EnvironmentName, "dev")
	eq(t, "claim server", claims[0].Server, "public")

	idpClaims, err := q.ListIdpClientClaims(ctx)
	if err != nil || len(idpClaims) != 1 {
		t.Fatalf("idp claims: %+v %v", idpClaims, err)
	}
	sval(t, "idp client", idpClaims[0].ClientID, "app-client")
	eq(t, "idp app", idpClaims[0].ApplicationName, "app")

	// Updates.
	if err := q.UpdateResourceProvisioned(ctx, UpdateResourceProvisionedParams{ID: "r-db", ResourceType: "postgresql", DatabaseName: ptr("app_dev2"), RoleName: ptr("role2"), Password: "pw2", ClientID: ptr("c2"), LastProvisionedAt: ptr(at(9))}); err != nil {
		t.Fatal(err)
	}
	got, _ := q.GetResourceOne(ctx, GetResourceOneParams{ApplicationName: "app", EnvironmentName: env, ResourceName: "main"})
	sval(t, "provisioned db", got.DatabaseName, "app_dev2")
	eq(t, "provisioned password", got.Password, "pw2")
	sval(t, "provisioned client", got.ClientID, "c2")
	if !got.LastProvisionedAt.Equal(at(9)) {
		t.Fatalf("last provisioned: %v", got.LastProvisionedAt)
	}

	// Boot update: an empty server keeps the stored one; a named one replaces it.
	if err := q.UpdateResourceBoot(ctx, UpdateResourceBootParams{ID: "r-plat", ResourceType: "postgresql", DatabaseName: ptr("boot_db"), RoleName: ptr("boot_role"), Password: "pw3", ClientID: nil, Server: ""}); err != nil {
		t.Fatal(err)
	}
	got, _ = q.GetResourceOne(ctx, GetResourceOneParams{ApplicationName: "app", ResourceName: "main"})
	eq(t, "server kept", got.Server, "private")
	sval(t, "boot db", got.DatabaseName, "boot_db")
	if err := q.UpdateResourceBoot(ctx, UpdateResourceBootParams{ID: "r-plat", ResourceType: "postgresql", DatabaseName: ptr("boot_db"), RoleName: ptr("boot_role"), Password: "pw3", Server: "public"}); err != nil {
		t.Fatal(err)
	}
	got, _ = q.GetResourceOne(ctx, GetResourceOneParams{ApplicationName: "app", ResourceName: "main"})
	eq(t, "server replaced", got.Server, "public")

	// Switching the target sets server, database AND role to the new database name.
	if err := q.SwitchResourceTarget(ctx, SwitchResourceTargetParams{ID: "r-plat", Server: "private", DatabaseName: ptr("moved_db"), LastProvisionedAt: ptr(at(20))}); err != nil {
		t.Fatal(err)
	}
	got, _ = q.GetResourceOne(ctx, GetResourceOneParams{ApplicationName: "app", ResourceName: "main"})
	eq(t, "switched server", got.Server, "private")
	sval(t, "switched db", got.DatabaseName, "moved_db")
	sval(t, "switched role", got.RoleName, "moved_db")

	if err := q.TransferResourceApplication(ctx, TransferResourceApplicationParams{ID: "r-plat", ApplicationName: "renamed"}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.GetResourceOne(ctx, GetResourceOneParams{ApplicationName: "renamed", ResourceName: "main"}); err != nil {
		t.Fatalf("transferred: %v", err)
	}

	if err := q.DeleteResourceByID(ctx, "r-plat"); err != nil {
		t.Fatal(err)
	}
	if _, err := q.GetResourceOne(ctx, GetResourceOneParams{ApplicationName: "renamed", ResourceName: "main"}); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("deleted: %v", err)
	}
}

func baseMove(id, batch, app string, created int) InsertDatabaseMoveParams {
	return InsertDatabaseMoveParams{
		ID: id, BatchID: batch, ApplicationName: app, EnvironmentName: "dev", ResourceName: "main",
		SourceServer: "public", SourceDatabase: "src", TargetServer: "private", TargetDatabase: "dst",
		Origin: "operator", State: "QUEUED", CreatedAt: at(created),
	}
}

func TestDatabaseMovesRoundTrip(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)

	full := baseMove("m-full", "b1", "app", 0)
	full.SpecServer, full.SpecDatabase, full.KeptDatabase = ptr("private"), ptr("spec_db"), ptr("kept_db")
	full.RequestedBy = ptr("alice")
	full.State = "SWITCHED"
	full.ServiceName, full.ServiceReplicas = ptr("app_svc"), ptr(int32(3))
	full.SourceCounts, full.TargetCounts = []byte(`{"t":1}`), []byte(`{"t":2}`)
	full.Detail = ptr("detail")
	full.StartedAt, full.FinishedAt = ptr(at(1)), ptr(at(2))
	full.DropAfter, full.DroppedAt = ptr(at(3)), ptr(at(4))
	full.SourceBytes, full.TargetFreeBytes, full.VolumeFreeBytes = ptr(int64(100)), ptr(int64(200)), ptr(int64(300))
	full.DeploymentID = ptr("dep-1")
	ins, err := q.InsertDatabaseMove(ctx, full)
	if err != nil {
		t.Fatal(err)
	}
	got, err := q.GetDatabaseMoveByID(ctx, "m-full")
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range []PdDatabaseMove{ins, got} {
		eq(t, "state", m.State, "SWITCHED")
		eq(t, "source db", m.SourceDatabase, "src")
		sval(t, "spec server", m.SpecServer, "private")
		sval(t, "spec db", m.SpecDatabase, "spec_db")
		sval(t, "kept", m.KeptDatabase, "kept_db")
		sval(t, "requested by", m.RequestedBy, "alice")
		sval(t, "service", m.ServiceName, "app_svc")
		eq(t, "replicas", *m.ServiceReplicas, int32(3))
		eq(t, "source counts", string(m.SourceCounts), `{"t": 1}`)
		eq(t, "target counts", string(m.TargetCounts), `{"t": 2}`)
		sval(t, "detail", m.Detail, "detail")
		if !m.StartedAt.Equal(at(1)) || !m.FinishedAt.Equal(at(2)) || !m.DropAfter.Equal(at(3)) || !m.DroppedAt.Equal(at(4)) {
			t.Fatalf("timestamps: %+v", m)
		}
		eq(t, "source bytes", *m.SourceBytes, int64(100))
		eq(t, "target free", *m.TargetFreeBytes, int64(200))
		eq(t, "volume free", *m.VolumeFreeBytes, int64(300))
		sval(t, "deployment", m.DeploymentID, "dep-1")
	}
	if _, err := q.GetDatabaseMoveByID(ctx, "nope"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("missing: %v", err)
	}

	for _, m := range []InsertDatabaseMoveParams{
		baseMove("m-b", "b1", "app", 1),
		baseMove("m-other", "b2", "other", 2),
		func() InsertDatabaseMoveParams { p := baseMove("m-run", "b3", "app", 3); p.State = "COPYING"; return p }(),
	} {
		if _, err := q.InsertDatabaseMove(ctx, m); err != nil {
			t.Fatal(err)
		}
	}

	all, err := q.ListDatabaseMoves(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "all, newest first", idsOf(all, func(m PdDatabaseMove) string { return m.ID }), []string{"m-run", "m-other", "m-b", "m-full"})
	forApp, err := q.ListDatabaseMoves(ctx, "app")
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "one application", idsOf(forApp, func(m PdDatabaseMove) string { return m.ID }), []string{"m-run", "m-b", "m-full"})

	batch, err := q.ListDatabaseMovesByBatch(ctx, "b1")
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "batch by id", idsOf(batch, func(m PdDatabaseMove) string { return m.ID }), []string{"m-b", "m-full"})

	// Under way: neither queued nor terminal. m-full (SWITCHED) and m-run (COPYING) count.
	under, err := q.ListDatabaseMovesUnderWay(ctx, ListDatabaseMovesUnderWayParams{ApplicationName: "app", EnvironmentName: "dev"})
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "under way", idsOf(under, func(m PdDatabaseMove) string { return m.ID }), []string{"m-full", "m-run"})

	// Expired kept databases: MOVED + kept + not dropped + drop_after passed.
	exp := baseMove("m-exp", "b4", "app", 4)
	exp.State, exp.KeptDatabase, exp.DropAfter = "MOVED", ptr("old_db"), ptr(at(10))
	notYet := baseMove("m-later", "b4", "app", 5)
	notYet.State, notYet.KeptDatabase, notYet.DropAfter = "MOVED", ptr("older_db"), ptr(at(100))
	dropped := baseMove("m-dropped", "b4", "app", 6)
	dropped.State, dropped.KeptDatabase, dropped.DropAfter, dropped.DroppedAt = "MOVED", ptr("gone"), ptr(at(10)), ptr(at(11))
	for _, m := range []InsertDatabaseMoveParams{exp, notYet, dropped} {
		if _, err := q.InsertDatabaseMove(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	expired, err := q.ListExpiredKeptDatabaseMoves(ctx, ptr(at(50)))
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "expired", idsOf(expired, func(m PdDatabaseMove) string { return m.ID }), []string{"m-exp"})

	// State update: COALESCE keeps what the new value leaves null.
	if err := q.UpdateDatabaseMoveState(ctx, UpdateDatabaseMoveStateParams{ID: "m-b", State: "COPYING", Detail: ptr("copying"), StartedAt: ptr(at(7)), KeptDatabase: ptr("kept2"), DropAfter: ptr(at(8)), DeploymentID: ptr("dep-2")}); err != nil {
		t.Fatal(err)
	}
	if err := q.UpdateDatabaseMoveState(ctx, UpdateDatabaseMoveStateParams{ID: "m-b", State: "SWITCHED", FinishedAt: ptr(at(9)), DroppedAt: ptr(at(12))}); err != nil {
		t.Fatal(err)
	}
	mb, _ := q.GetDatabaseMoveByID(ctx, "m-b")
	eq(t, "state", mb.State, "SWITCHED")
	sval(t, "detail kept", mb.Detail, "copying")
	sval(t, "kept db kept", mb.KeptDatabase, "kept2")
	sval(t, "deployment kept", mb.DeploymentID, "dep-2")
	if !mb.StartedAt.Equal(at(7)) || !mb.FinishedAt.Equal(at(9)) || !mb.DropAfter.Equal(at(8)) || !mb.DroppedAt.Equal(at(12)) {
		t.Fatalf("timestamps: %+v", mb)
	}

	if err := q.UpdateDatabaseMoveCounts(ctx, UpdateDatabaseMoveCountsParams{ID: "m-b", SourceCounts: []byte(`{"a":5}`), TargetCounts: []byte(`{"a":5}`)}); err != nil {
		t.Fatal(err)
	}
	mb, _ = q.GetDatabaseMoveByID(ctx, "m-b")
	eq(t, "counts", string(mb.TargetCounts), `{"a": 5}`)

	// ConfirmDatabaseMovesForDeployment is deliberately not exercised here: its SQL types $3 as
	// text inside the CASE, so every call fails at prepare time (reported separately, not asserted).
}
