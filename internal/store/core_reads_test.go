package store

import (
	"context"
	"errors"
	"sort"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestSettingsRoundTrip(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)

	up := func(id, app, env, key, val string, secret bool, by *string, min int) PdSetting {
		s, err := q.UpsertSetting(ctx, UpsertSettingParams{ID: id, ApplicationName: app, EnvironmentName: env, SettingKey: key, Value: val, Secret: secret, UpdatedAt: at(min), UpdatedBy: by})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	first := up("s1", "app", "dev", "DB_URL", "postgres://x", true, ptr("alice"), 0)
	eq(t, "secret", first.Secret, true)
	sval(t, "updated by", first.UpdatedBy, "alice")
	up("s2", "app", "dev", "LOG", "debug", false, nil, 1)
	up("s3", "app", "prod", "LOG", "info", false, nil, 2)
	up("s4", "zzz", "dev", "LOG", "debug", false, nil, 3)

	// Upsert on the unique key keeps the original id and replaces value, secret, time, author.
	again := up("s-ignored", "app", "dev", "LOG", "trace", true, ptr("bob"), 9)
	eq(t, "id kept", again.ID, "s2")
	eq(t, "value replaced", again.Value, "trace")
	eq(t, "secret replaced", again.Secret, true)
	sval(t, "author replaced", again.UpdatedBy, "bob")
	if !again.UpdatedAt.Equal(at(9)) {
		t.Fatalf("updated_at: %v", again.UpdatedAt)
	}

	got, err := q.GetSetting(ctx, GetSettingParams{ApplicationName: "app", EnvironmentName: "prod", SettingKey: "LOG"})
	if err != nil || got.Value != "info" {
		t.Fatalf("get: %+v %v", got, err)
	}
	if _, err := q.GetSetting(ctx, GetSettingParams{ApplicationName: "app", EnvironmentName: "prod", SettingKey: "NOPE"}); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("missing: %v", err)
	}

	key := func(s PdSetting) string { return s.ApplicationName + "/" + s.EnvironmentName + "/" + s.SettingKey }
	all, err := q.ListSettings(ctx, ListSettingsParams{})
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "unfiltered, ordered", idsOf(all, key), []string{"app/dev/DB_URL", "app/dev/LOG", "app/prod/LOG", "zzz/dev/LOG"})
	byApp, _ := q.ListSettings(ctx, ListSettingsParams{Column1: "app"})
	sameIDs(t, "by application", idsOf(byApp, key), []string{"app/dev/DB_URL", "app/dev/LOG", "app/prod/LOG"})
	byEnv, _ := q.ListSettings(ctx, ListSettingsParams{Column2: "dev"})
	sameIDs(t, "by environment", idsOf(byEnv, key), []string{"app/dev/DB_URL", "app/dev/LOG", "zzz/dev/LOG"})
	both, _ := q.ListSettings(ctx, ListSettingsParams{Column1: "app", Column2: "prod"})
	sameIDs(t, "by both", idsOf(both, key), []string{"app/prod/LOG"})

	// Non-secret references to a value in one environment: the rows with secret = true are skipped.
	refs, err := q.ListNonSecretSettingReferences(ctx, ListNonSecretSettingReferencesParams{EnvironmentName: "dev", Value: "debug"})
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 1 || refs[0].ApplicationName != "zzz" || refs[0].SettingKey != "LOG" {
		t.Fatalf("references: %+v", refs)
	}

	n, err := q.DeleteSetting(ctx, DeleteSettingParams{ApplicationName: "app", EnvironmentName: "prod", SettingKey: "LOG"})
	if err != nil || n != 1 {
		t.Fatalf("delete: %d %v", n, err)
	}
	n, err = q.DeleteSetting(ctx, DeleteSettingParams{ApplicationName: "app", EnvironmentName: "prod", SettingKey: "LOG"})
	if err != nil || n != 0 {
		t.Fatalf("deleting twice: %d %v", n, err)
	}

	if err := q.DeleteSettingsForPlace(ctx, DeleteSettingsForPlaceParams{ApplicationName: "app", EnvironmentName: "dev"}); err != nil {
		t.Fatal(err)
	}
	left, _ := q.ListSettings(ctx, ListSettingsParams{})
	sameIDs(t, "only the other application is left", idsOf(left, key), []string{"zzz/dev/LOG"})
}

func TestDecommissions(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	env := ptr("env-1")
	first, second, other := newID(), newID(), newID()
	cause := newID()
	for _, d := range []InsertDecommissionParams{
		{ID: second, ApplicationName: "app", EnvironmentID: env, Actor: ptr("alice"), DecommissionedAt: at(5), Repositories: []byte(`["repo-a"]`), PurgeOutcome: "PURGED", Removed: []byte(`{"images":2}`), CausationID: &cause},
		{ID: first, ApplicationName: "app", EnvironmentID: env, DecommissionedAt: at(1), Repositories: []byte(`[]`), PurgeOutcome: "FAILED", FailureDetail: ptr("registry down")},
		{ID: other, ApplicationName: "app", EnvironmentID: ptr("env-2"), DecommissionedAt: at(2), Repositories: []byte(`[]`), PurgeOutcome: "PURGED"},
	} {
		if err := q.InsertDecommission(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := q.ListDecommissionsByAppAndEnv(ctx, ListDecommissionsByAppAndEnvParams{ApplicationName: "app", EnvironmentID: env})
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "oldest first", idsOf(rows, func(d PdDecommission) string { return d.ID }), []string{first, second})
	eq(t, "failure outcome", rows[0].PurgeOutcome, "FAILED")
	sval(t, "failure detail", rows[0].FailureDetail, "registry down")
	if rows[0].Removed != nil || rows[0].Actor != nil {
		t.Fatalf("a failed run takes no removed list and may name no actor: %+v", rows[0])
	}
	sval(t, "actor", rows[1].Actor, "alice")
	eq(t, "removed", string(rows[1].Removed), `{"images": 2}`)
	eq(t, "repositories", string(rows[1].Repositories), `["repo-a"]`)
	sval(t, "causation", rows[1].CausationID, cause)
}

func TestResourceClaimListsAreOrdered(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	seedResource(t, q, InsertResourceParams{ApplicationName: "b", EnvironmentName: ptr("dev"), ResourceName: "r", ResourceType: "postgresql", DatabaseName: ptr("db_b"), RoleName: ptr("role_b")})
	seedResource(t, q, InsertResourceParams{ApplicationName: "a", ResourceName: "r", ResourceType: "postgresql", DatabaseName: ptr("db_a"), RoleName: ptr("role_a")})
	seedResource(t, q, InsertResourceParams{ApplicationName: "c", EnvironmentName: ptr("dev"), ResourceName: "x", ResourceType: "idp-client", ClientID: ptr("zeta")})
	seedResource(t, q, InsertResourceParams{ApplicationName: "c", EnvironmentName: ptr("dev"), ResourceName: "y", ResourceType: "idp-client", ClientID: ptr("alpha")})

	claims, err := q.ListDatabaseClaims(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var dbs []string
	for _, c := range claims {
		dbs = append(dbs, *c.DatabaseName)
	}
	if !sort.StringsAreSorted(dbs) || len(dbs) != 2 {
		t.Fatalf("claims by database name: %v", dbs)
	}
	if claims[0].EnvironmentName != nil {
		t.Fatalf("the platform-plane claim has no environment: %+v", claims[0])
	}
	idps, err := q.ListIdpClientClaims(ctx)
	if err != nil || len(idps) != 2 {
		t.Fatalf("idp: %v %v", idps, err)
	}
	sval(t, "ordered by client id", idps[0].ClientID, "alpha")
	forEnv, err := q.ListResourcesForAppAndEnv(ctx, ListResourcesForAppAndEnvParams{ApplicationName: "c", EnvironmentName: ptr("dev")})
	if err != nil || len(forEnv) != 2 || forEnv[0].ResourceName != "x" {
		t.Fatalf("for app and env: %+v %v", forEnv, err)
	}
}

func TestRepositoryLookups(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)

	upsertOwed(t, q, UpsertOwedReleaseParams{EventID: "e1", ApplicationName: "owed-app", Version: "1", RepoID: ptr("repo-1"), RepoName: ptr("the-repo")})
	upsertOwed(t, q, UpsertOwedReleaseParams{EventID: "e2", ApplicationName: "owed-by-id", Version: "1", RepoID: ptr("the-repo")})
	upsertOwed(t, q, UpsertOwedReleaseParams{EventID: "e3", ApplicationName: "no-repo", Version: "1", RepoName: ptr("the-repo")})
	seedRequest(t, q, InsertDeploymentRequestParams{ID: "q1", ApplicationName: "req-app", Version: "1", RepoID: ptr("repo-1"), RepoName: ptr("the-repo")})
	seedRequest(t, q, InsertDeploymentRequestParams{ID: "q2", ApplicationName: "req-by-alias", Version: "1", RepoID: ptr("repo-alias")})
	seedRequest(t, q, InsertDeploymentRequestParams{ID: "q3", ApplicationName: "unrelated", Version: "1", RepoID: ptr("other")})

	owedIDs, err := q.ListRepoIDsByRepoNameFromOwed(ctx, ptr("the-repo"))
	if err != nil || len(owedIDs) != 1 || *owedIDs[0] != "repo-1" {
		t.Fatalf("repo ids from owed: %v %v", owedIDs, err)
	}
	reqIDsOut, err := q.ListRepoIDsByRepoNameFromRequests(ctx, ptr("the-repo"))
	if err != nil || len(reqIDsOut) != 1 || *reqIDsOut[0] != "repo-1" {
		t.Fatalf("repo ids from requests: %v %v", reqIDsOut, err)
	}

	owedApps, err := q.ListAppNamesForRepoFromOwed(ctx, ptr("the-repo"))
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(owedApps)
	sameIDs(t, "apps from owed, by name or id", owedApps, []string{"no-repo", "owed-app", "owed-by-id"})

	reqApps, err := q.ListAppNamesForRepoFromRequests(ctx, ListAppNamesForRepoFromRequestsParams{RepoName: ptr("the-repo"), Column2: []string{"repo-alias"}})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(reqApps)
	sameIDs(t, "apps from requests, with aliases", reqApps, []string{"req-app", "req-by-alias"})
}

func TestPendingRequestsForRepo(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	repo := ptr("the-repo")
	// q-open: gate not settled. q-queued: settled, but its deployment still queued. q-done: settled and live.
	seedDeployment(t, q, "dep-queued", "app", ptr("e"), "QUEUED")
	seedDeployment(t, q, "dep-active", "app", ptr("e"), "ACTIVE")
	seedRequest(t, q, InsertDeploymentRequestParams{ID: "q-open", ApplicationName: "app", Version: "1", RepoName: repo, DeployHold: true})
	seedRequest(t, q, InsertDeploymentRequestParams{ID: "q-queued", ApplicationName: "app", Version: "2", RepoID: ptr("repo-9"), GateSettledAt: ptr(at(1)), DeploymentID: ptr("dep-queued")})
	seedRequest(t, q, InsertDeploymentRequestParams{ID: "q-done", ApplicationName: "app", Version: "3", RepoName: repo, GateSettledAt: ptr(at(1)), DeploymentID: ptr("dep-active")})
	seedRequest(t, q, InsertDeploymentRequestParams{ID: "q-byapp", ApplicationName: "extra-app", Version: "1"})
	seedRequest(t, q, InsertDeploymentRequestParams{ID: "q-unrelated", ApplicationName: "unrelated", Version: "1"})

	rows, err := q.ListPendingRequestsForRepo(ctx, ListPendingRequestsForRepoParams{RepoName: repo, Column2: []string{"repo-9"}, Column3: []string{"extra-app"}})
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "pending, newest first", idsOf(rows, func(r ListPendingRequestsForRepoRow) string { return r.ID }), []string{"q-byapp", "q-queued", "q-open"})
	eq(t, "hold flag", rows[2].DeployHold, true)
	eq(t, "app", rows[2].ApplicationName, "app")
	if rows[2].GateSettledAt != nil || rows[2].Seq == nil {
		t.Fatalf("open row: %+v", rows[2])
	}
	sval(t, "deployment of the queued one", rows[1].DeploymentID, "dep-queued")
}
