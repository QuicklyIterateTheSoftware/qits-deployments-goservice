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
		p.Server = "private"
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
	eq(t, "server", db.Server, "private")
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
	if _, err := q.InsertResource(ctx, InsertResourceParams{ID: "r-plat-2", ApplicationName: "app", ResourceName: "main", ResourceType: "postgresql", Password: "x", CreatedAt: at(0), Server: "private"}); err == nil {
		t.Fatal("two null-environment resources with the same key must collide")
	}
	// ...while a different application, a named environment or another resource name is fine.
	seedResource(t, q, InsertResourceParams{ID: "r-plat-3", ApplicationName: "other", ResourceName: "main", ResourceType: "postgresql"})
	seedResource(t, q, InsertResourceParams{ID: "r-plat-4", ApplicationName: "app", ResourceName: "second", ResourceType: "postgresql"})
	for _, server := range []string{"public", "weird"} {
		if _, err := q.InsertResource(ctx, InsertResourceParams{ID: "r-bad", ApplicationName: "bad", ResourceName: "x", ResourceType: "postgresql", Password: "x", CreatedAt: at(0), Server: server}); err == nil {
			t.Fatalf("ck_pd_resource_server only admits private, not %q", server)
		}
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
	eq(t, "claim server", claims[0].Server, "private")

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

	// Boot update: rewrites the credentials, never the server.
	if err := q.UpdateResourceBoot(ctx, UpdateResourceBootParams{ID: "r-plat", ResourceType: "postgresql", DatabaseName: ptr("boot_db"), RoleName: ptr("boot_role"), Password: "pw3", ClientID: nil}); err != nil {
		t.Fatal(err)
	}
	got, _ = q.GetResourceOne(ctx, GetResourceOneParams{ApplicationName: "app", ResourceName: "main"})
	eq(t, "server kept", got.Server, "private")
	sval(t, "boot db", got.DatabaseName, "boot_db")
	sval(t, "boot role", got.RoleName, "boot_role")
	eq(t, "boot password", got.Password, "pw3")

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
