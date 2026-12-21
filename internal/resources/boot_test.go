package resources

import (
	"context"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// Ported from BootResourceRegistrationTest: the deployer adopts the credentials its bootstrap handed
// it into pd_resource, so its first self-deploy never rotates a password its pools hold open.

const deployer = "qits-deployments-goservice"

func bootEnv(t *testing.T, env string, vars map[string]string) {
	t.Helper()
	t.Setenv("QITS_APPLICATION", deployer)
	t.Setenv("QITS_ENVIRONMENT", env)
	for _, k := range []string{"DB", "EVENTSTREAM", "IDP"} {
		for _, s := range []string{"URL", "USERNAME", "PASSWORD", "CLIENT_ID", "CLIENT_SECRET"} {
			t.Setenv("QITS_RESOURCE_"+k+"_"+s, "")
		}
	}
	for k, v := range vars {
		t.Setenv(k, v)
	}
}

func dbVars(url, user, pass string) map[string]string {
	return map[string]string{"QITS_RESOURCE_DB_URL": url, "QITS_RESOURCE_DB_USERNAME": user, "QITS_RESOURCE_DB_PASSWORD": pass}
}

func TestABootRecordsTheDatabaseAndTheCredentialItWasHanded(t *testing.T) {
	f := newFixture(t)
	bootEnv(t, f.env, dbVars("jdbc:postgresql://"+ServerHost(f.env)+":5432/qits_deployments_a", "qits_deployments_a", "0123456789abcdef0123456789abcdef"))
	f.prov.BootRegister(context.Background())
	r := row(t, f.pool, deployer, &f.env, "db")
	if r == nil {
		t.Fatal("no row")
	}
	if r.ResourceType != TypePostgres || *r.DatabaseName != "qits_deployments_a" || *r.RoleName != "qits_deployments_a" || r.Password != "0123456789abcdef0123456789abcdef" || r.Server != ServerPrivate {
		t.Fatalf("row %+v", r)
	}
	// This component provisioned nothing — the bootstrap did — so it claims no check it never made.
	if r.LastProvisionedAt != nil {
		t.Fatal("boot registration is a record, not a provisioning")
	}
}

func TestABootRecordsThePrivateServerWhateverHostItsUrlNames(t *testing.T) {
	// qits-4323: every database is on the private server, so the host does not choose one.
	f := newFixture(t)
	bootEnv(t, f.env, dbVars("jdbc:postgresql://somewhere-else:5432/qits_deployments_s", "qits_deployments_s", "pw"))
	f.prov.BootRegister(context.Background())
	if r := row(t, f.pool, deployer, &f.env, "db"); r == nil || r.Server != ServerPrivate {
		t.Fatalf("row %+v", r)
	}
}

func TestASecondBootRewritesTheOneRowAndKeepsTheProvisioningStamp(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	stamped := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)
	id := existing(t, f.pool, seed{App: deployer, Env: f.env, Name: "db", Database: "qits_deployments_b", Password: "first-password", LastProvisionedAt: &stamped})
	// An operator rotated the password in deployment config and restarted: the environment is the truth.
	bootEnv(t, f.env, dbVars("jdbc:postgresql://"+ServerHost(f.env)+":5432/qits_deployments_b", "qits_deployments_b", "second-password-after-a-rotation"))
	f.prov.BootRegister(ctx)
	r := row(t, f.pool, deployer, &f.env, "db")
	if r.ID != id || r.Password != "second-password-after-a-rotation" {
		t.Fatalf("the same row, rewritten: %+v", r)
	}
	if r.LastProvisionedAt == nil || !r.LastProvisionedAt.Equal(stamped) {
		t.Fatalf("a rewrite keeps whatever a provisioning recorded: %v", r.LastProvisionedAt)
	}
}

func TestTheEventstreamStoreGetsARowOfItsOwn(t *testing.T) {
	f := newFixture(t)
	vars := dbVars("jdbc:postgresql://"+ServerHost(f.env)+":5432/qits_deployments_d", "qits_deployments_d", "a-db-password")
	vars["QITS_RESOURCE_EVENTSTREAM_URL"] = "jdbc:postgresql://" + ServerHost(f.env) + ":5432/qits_deployments_eventstream"
	vars["QITS_RESOURCE_EVENTSTREAM_USERNAME"] = "qits_deployments_eventstream"
	vars["QITS_RESOURCE_EVENTSTREAM_PASSWORD"] = "an-eventstream-password"
	bootEnv(t, f.env, vars)
	f.prov.BootRegister(context.Background())
	es := row(t, f.pool, deployer, &f.env, "eventstream")
	if es == nil || *es.DatabaseName != "qits_deployments_eventstream" || es.Password != "an-eventstream-password" || es.Server != ServerPrivate {
		t.Fatalf("eventstream %+v", es)
	}
	// Two rows for one tier, one per resource — neither overwrites the other.
	if db := row(t, f.pool, deployer, &f.env, "db"); db == nil || *db.DatabaseName != "qits_deployments_d" {
		t.Fatalf("db %+v", db)
	}
}

func TestIncompleteOrUnreadableVariablesAreSkipped(t *testing.T) {
	f := newFixture(t)
	vars := dbVars("jdbc:postgresql://h:5432/", "u", "p") // no database in the url
	vars["QITS_RESOURCE_EVENTSTREAM_URL"] = "jdbc:postgresql://h:5432/qits_x"
	vars["QITS_RESOURCE_EVENTSTREAM_USERNAME"] = "u" // no password
	bootEnv(t, f.env, vars)
	f.prov.BootRegister(context.Background())
	if row(t, f.pool, deployer, &f.env, "db") != nil || row(t, f.pool, deployer, &f.env, "eventstream") != nil {
		t.Fatal("nothing recorded")
	}
}

func TestBootRegisterRunsOnlyForTheDeployer(t *testing.T) {
	f := newFixture(t)
	bootEnv(t, f.env, dbVars("jdbc:postgresql://h:5432/qits_other", "u", "p"))
	t.Setenv("QITS_APPLICATION", "qits-ci")
	f.prov.BootRegister(context.Background())
	if row(t, f.pool, "qits-ci", &f.env, "db") != nil {
		t.Fatal("another application's boot registers nothing")
	}
	// Unset, the application is the go deployer itself; the Java name registers under its own name.
	t.Setenv("QITS_APPLICATION", "")
	f.prov.BootRegister(context.Background())
	if row(t, f.pool, deployer, &f.env, "db") == nil {
		t.Fatal("an unset QITS_APPLICATION is the deployer")
	}
	t.Setenv("QITS_APPLICATION", "qits-deployments")
	f.prov.BootRegister(context.Background())
	if row(t, f.pool, "qits-deployments", &f.env, "db") == nil {
		t.Fatal("the Java deployer registers under its own name")
	}
}

func TestTheGoDeployerAdoptsTheJavaDeployersClaimWithoutRotating(t *testing.T) {
	// The cutover qits-deployments -> qits-deployments-goservice moves the claim rather than adding one.
	f := newFixture(t)
	legacyID := existing(t, f.pool, seed{App: "qits-deployments", Env: f.env, Name: "db", Database: "qits_deployments", Password: "javas-password", Server: ServerPrivate})
	bootEnv(t, f.env, dbVars("jdbc:postgresql://somewhere:5432/qits_deployments", "qits_deployments", "handed-password"))
	f.prov.BootRegister(context.Background())
	r := row(t, f.pool, deployer, &f.env, "db")
	if r == nil || r.ID != legacyID || r.Password != "handed-password" || r.Server != ServerPrivate {
		t.Fatalf("row %+v", r)
	}
	if row(t, f.pool, "qits-deployments", &f.env, "db") != nil {
		t.Fatal("the Java deployer's claim moved")
	}
}

func TestABootWithoutTheEnvironmentVariableResolvesTheDesignatedTier(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	q := store.New(f.pool)
	if _, err := f.pool.Exec(ctx, "UPDATE pd_environment SET designated = false"); err != nil {
		t.Fatal(err)
	}
	if _, err := q.InsertEnvironment(ctx, store.InsertEnvironmentParams{ID: ids.New().String(), Name: f.env, Network: "qits-net", Designated: true, CreatedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	bootEnv(t, "", dbVars("jdbc:postgresql://"+ServerHost(f.env)+":5432/qits_deployments_t", "qits_deployments_t", "pw"))
	f.prov.BootRegister(ctx)
	r := row(t, f.pool, deployer, &f.env, "db")
	if r == nil || r.Server != ServerPrivate {
		t.Fatalf("the row is keyed by the designated tier: %+v", r)
	}

	// With nothing designated, the row goes in under no tier.
	if _, err := f.pool.Exec(ctx, "UPDATE pd_environment SET designated = false"); err != nil {
		t.Fatal(err)
	}
	bootEnv(t, "", dbVars("jdbc:postgresql://"+ServerHost(f.env)+":5432/qits_deployments_plane", "qits_deployments_plane", "the-platform-password"))
	f.prov.BootRegister(ctx)
	plane := row(t, f.pool, deployer, nil, "db")
	if plane == nil || *plane.DatabaseName != "qits_deployments_plane" || plane.Password != "the-platform-password" || plane.Server != ServerPrivate || plane.EnvironmentName != nil {
		t.Fatalf("plane %+v", plane)
	}
	// A second such boot rewrites the one plane row: null is a value in the unique key.
	bootEnv(t, "", dbVars("jdbc:postgresql://x:5432/qits_deployments_plane", "qits_deployments_plane", "second-plane-password"))
	f.prov.BootRegister(ctx)
	again := row(t, f.pool, deployer, nil, "db")
	if again.ID != plane.ID || again.Password != "second-plane-password" {
		t.Fatalf("again %+v", again)
	}
	if _, err := f.pool.Exec(ctx, "DELETE FROM pd_resource WHERE environment_name IS NULL"); err != nil {
		t.Fatal(err)
	}
}

func idpVars(clientID, secret string) map[string]string {
	return map[string]string{"QITS_RESOURCE_IDP_URL": "https://idp.qits.wohlben.eu/idp", "QITS_RESOURCE_IDP_CLIENT_ID": clientID, "QITS_RESOURCE_IDP_CLIENT_SECRET": secret}
}

func TestABootWithTheFullIdpTripleRecordsTheRow(t *testing.T) {
	f := newFixture(t)
	bootEnv(t, f.env, idpVars("boot-g-idp-client", "an-idp-secret"))
	f.prov.BootRegister(context.Background())
	r := row(t, f.pool, deployer, &f.env, "idp")
	if r == nil || r.ResourceType != TypeIdpClient || r.ClientID == nil || *r.ClientID != "boot-g-idp-client" || r.Password != "an-idp-secret" ||
		r.DatabaseName != nil || r.RoleName != nil || r.LastProvisionedAt != nil {
		t.Fatalf("row %+v", r)
	}
	// A second boot rewrites the one row.
	bootEnv(t, f.env, idpVars("boot-g-idp-client", "a-new-secret"))
	f.prov.BootRegister(context.Background())
	if again := row(t, f.pool, deployer, &f.env, "idp"); again.ID != r.ID || again.Password != "a-new-secret" {
		t.Fatalf("again %+v", again)
	}
}

func TestABootWithOnlyAPartialIdpTripleRecordsNothing(t *testing.T) {
	f := newFixture(t)
	vars := dbVars("jdbc:postgresql://h:5432/qits_deployments_k", "qits_deployments_k", "pw")
	vars["QITS_RESOURCE_IDP_CLIENT_ID"] = "boot-j-partial-client"
	bootEnv(t, f.env, vars)
	f.prov.BootRegister(context.Background())
	if row(t, f.pool, deployer, &f.env, "idp") != nil {
		t.Fatal("a partial triple records nothing rather than a half-true row")
	}
	if row(t, f.pool, deployer, &f.env, "db") == nil {
		t.Fatal("the database row does not depend on it")
	}
}

func TestABootNeverClaimsAnotherApplicationsIdpClient(t *testing.T) {
	f := newFixture(t)
	bootEnv(t, f.env, idpVars("boot-h-idp-client", "javas-secret"))
	t.Setenv("QITS_APPLICATION", "qits-deployments")
	f.prov.BootRegister(context.Background())
	bootEnv(t, f.env, idpVars("boot-h-idp-client", "handed-secret"))
	f.prov.BootRegister(context.Background())
	if row(t, f.pool, deployer, &f.env, "idp") != nil {
		t.Fatal("two rows for one client refuse both applications' deployments")
	}
	if r := row(t, f.pool, "qits-deployments", &f.env, "idp"); r == nil || r.Password != "javas-secret" {
		t.Fatalf("row %+v", r)
	}
}
