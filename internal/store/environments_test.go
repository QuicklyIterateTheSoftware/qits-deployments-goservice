package store

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestEnvironmentsRoundTrip(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)

	if _, err := q.GetDesignatedEnvironment(ctx); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("no designated environment yet: want ErrNoRows, got %v", err)
	}

	cause := newID()
	dev, err := q.InsertEnvironment(ctx, InsertEnvironmentParams{ID: "env-dev", Name: "dev", Network: "qits-env-dev", Designated: true, CreatedAt: at(0), CausationID: &cause})
	if err != nil {
		t.Fatal(err)
	}
	eq(t, "name", dev.Name, "dev")
	eq(t, "network", dev.Network, "qits-env-dev")
	eq(t, "designated", dev.Designated, true)
	sval(t, "causation", dev.CausationID, cause)
	if !dev.CreatedAt.Equal(at(0)) {
		t.Fatalf("created_at: %v", dev.CreatedAt)
	}
	if _, err := q.InsertEnvironment(ctx, InsertEnvironmentParams{ID: "env-stage", Name: "stage", Network: "qits-env-stage", CreatedAt: at(5)}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.InsertEnvironment(ctx, InsertEnvironmentParams{ID: "env-dup", Name: "dev", Network: "x", CreatedAt: at(6)}); err == nil {
		t.Fatal("environment names are unique")
	}

	list, err := q.ListEnvironments(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "newest first", idsOf(list, func(e PdEnvironment) string { return e.ID }), []string{"env-stage", "env-dev"})

	byID, err := q.GetEnvironmentByID(ctx, "env-dev")
	if err != nil || byID.Name != "dev" {
		t.Fatalf("by id: %+v %v", byID, err)
	}
	byName, err := q.GetEnvironmentByName(ctx, "stage")
	if err != nil || byName.ID != "env-stage" {
		t.Fatalf("by name: %+v %v", byName, err)
	}
	if _, err := q.GetEnvironmentByID(ctx, "nope"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("missing id: %v", err)
	}
	if _, err := q.GetEnvironmentByName(ctx, "nope"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("missing name: %v", err)
	}
	des, err := q.GetDesignatedEnvironment(ctx)
	if err != nil || des.ID != "env-dev" {
		t.Fatalf("designated: %+v %v", des, err)
	}

	upd, err := q.UpdateEnvironment(ctx, UpdateEnvironmentParams{ID: "env-stage", Name: "staging", Designated: true})
	if err != nil {
		t.Fatal(err)
	}
	eq(t, "renamed", upd.Name, "staging")
	eq(t, "designated", upd.Designated, true)

	// Making stage the designated one clears every other designation.
	if err := q.ClearDesignatedEnvironments(ctx, "env-stage"); err != nil {
		t.Fatal(err)
	}
	des, err = q.GetDesignatedEnvironment(ctx)
	if err != nil || des.ID != "env-stage" {
		t.Fatalf("after clear: %+v %v", des, err)
	}
	dev, _ = q.GetEnvironmentByID(ctx, "env-dev")
	eq(t, "dev no longer designated", dev.Designated, false)

	if _, err := q.UpdateEnvironment(ctx, UpdateEnvironmentParams{ID: "nope", Name: "x"}); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("update of a missing row: %v", err)
	}

	if err := q.DeleteEnvironment(ctx, "env-dev"); err != nil {
		t.Fatal(err)
	}
	if _, err := q.GetEnvironmentByID(ctx, "env-dev"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("deleted: %v", err)
	}
}

func TestServicesAndLinksRoundTrip(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)

	for _, e := range []string{"env-a", "env-b"} {
		if _, err := q.InsertEnvironment(ctx, InsertEnvironmentParams{ID: e, Name: e, Network: "net-" + e, CreatedAt: at(0)}); err != nil {
			t.Fatal(err)
		}
	}
	cause := newID()
	gw, err := q.InsertService(ctx, InsertServiceParams{ID: "svc-1", Name: "qits-gateway", AvailableOnEnv: true, HealthPath: ptr("/q/health/ready"), CreatedAt: at(0), CausationID: &cause})
	if err != nil {
		t.Fatal(err)
	}
	sval(t, "health", gw.HealthPath, "/q/health/ready")
	sval(t, "causation", gw.CausationID, cause)
	if gw.Branch != nil {
		t.Fatalf("branch should be null: %v", *gw.Branch)
	}
	if _, err := q.InsertService(ctx, InsertServiceParams{ID: "svc-2", Name: "qits-idp", Branch: ptr("main"), CreatedAt: at(1)}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.InsertService(ctx, InsertServiceParams{ID: "svc-3", Name: "qits-idp", CreatedAt: at(2)}); err == nil {
		t.Fatal("a service name is unique outright")
	}

	svcs, err := q.ListServices(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "oldest first", idsOf(svcs, func(s PdService) string { return s.ID }), []string{"svc-1", "svc-2"})

	idp, err := q.GetServiceByName(ctx, "qits-idp")
	if err != nil || idp.ID != "svc-2" {
		t.Fatalf("by name: %+v %v", idp, err)
	}
	if _, err := q.GetServiceByName(ctx, "nope"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("missing: %v", err)
	}

	upd, err := q.UpdateService(ctx, UpdateServiceParams{ID: "svc-2", Branch: ptr("dev"), AvailableOnEnv: true, HealthPath: ptr("/h")})
	if err != nil {
		t.Fatal(err)
	}
	sval(t, "branch", upd.Branch, "dev")
	eq(t, "available", upd.AvailableOnEnv, true)
	if _, err := q.UpdateService(ctx, UpdateServiceParams{ID: "nope"}); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("update missing: %v", err)
	}

	// One link per (service, environment): the second insert is swallowed by ON CONFLICT.
	for i, l := range []InsertServiceLinkParams{
		{ID: "l1", ServiceID: "svc-1", EnvironmentID: "env-a", CreatedAt: at(0)},
		{ID: "l1-dup", ServiceID: "svc-1", EnvironmentID: "env-a", CreatedAt: at(1)},
		{ID: "l2", ServiceID: "svc-1", EnvironmentID: "env-b", CreatedAt: at(2)},
		{ID: "l3", ServiceID: "svc-2", EnvironmentID: "env-a", CreatedAt: at(3)},
	} {
		if err := q.InsertServiceLink(ctx, l); err != nil {
			t.Fatalf("link %d: %v", i, err)
		}
	}

	all, err := q.ListAllServiceLinks(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "all links", idsOf(all, func(l PdServiceLink) string { return l.ID }), []string{"l1", "l2", "l3"})

	bySvc, err := q.ListServiceLinksByService(ctx, "svc-1")
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "links of svc-1", idsOf(bySvc, func(l PdServiceLink) string { return l.ID }), []string{"l1", "l2"})

	byEnv, err := q.ListServiceLinksByEnvironment(ctx, "env-a")
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "links of env-a", idsOf(byEnv, func(l ListServiceLinksByEnvironmentRow) string { return l.ID }), []string{"l1", "l3"})
	eq(t, "joined service name", byEnv[0].ServiceName, "qits-gateway")
	eq(t, "joined availability", byEnv[0].ServiceAvailableOnEnv, true)
	sval(t, "joined health", byEnv[0].ServiceHealthPath, "/q/health/ready")
	eq(t, "joined branch of second", *byEnv[1].ServiceBranch, "dev")
	if !byEnv[0].ServiceCreatedAt.Equal(at(0)) {
		t.Fatalf("service created_at: %v", byEnv[0].ServiceCreatedAt)
	}

	if err := q.DeleteServiceLinksByEnvironment(ctx, "env-b"); err != nil {
		t.Fatal(err)
	}
	if err := q.DeleteServiceLinksByService(ctx, "svc-2"); err != nil {
		t.Fatal(err)
	}
	all, _ = q.ListAllServiceLinks(ctx)
	sameIDs(t, "remaining links", idsOf(all, func(l PdServiceLink) string { return l.ID }), []string{"l1"})

	if err := q.DeleteServiceLinksByService(ctx, "svc-1"); err != nil {
		t.Fatal(err)
	}
	if err := q.DeleteServiceByID(ctx, "svc-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := q.GetServiceByName(ctx, "qits-gateway"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("deleted service: %v", err)
	}
}

func TestDeleteDeploymentsByEnvironmentKeepsOtherTiers(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	for _, d := range []InsertDeploymentParams{
		{ID: "d-a", ApplicationName: "app", EnvironmentID: ptr("env-a"), Status: "ACTIVE", CreatedAt: at(0)},
		{ID: "d-b", ApplicationName: "app", EnvironmentID: ptr("env-b"), Status: "ACTIVE", CreatedAt: at(0)},
		{ID: "d-null", ApplicationName: "app", Status: "ACTIVE", CreatedAt: at(0)},
	} {
		if _, err := q.InsertDeployment(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	if err := q.DeleteDeploymentsByEnvironment(ctx, ptr("env-a")); err != nil {
		t.Fatal(err)
	}
	all, err := q.ListAllDeploymentsDesc(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "survivors", idsOf(all, func(d PdDeployment) string { return d.ID }), []string{"d-null", "d-b"})
}

func TestWithTxRollsBack(t *testing.T) {
	ctx := context.Background()
	q, pool := setup(t)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.WithTx(tx).InsertEnvironment(ctx, InsertEnvironmentParams{ID: "tx-env", Name: "tx", Network: "n", CreatedAt: at(0)}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := q.GetEnvironmentByID(ctx, "tx-env"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("rolled back insert must be gone: %v", err)
	}
}
