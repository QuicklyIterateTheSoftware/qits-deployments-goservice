package store

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
)

func seedDeployment(t *testing.T, q *Queries, id, app string, env *string, status string) PdDeployment {
	t.Helper()
	d, err := q.InsertDeployment(context.Background(), InsertDeploymentParams{
		ID: id, ApplicationName: app, EnvironmentID: env, Status: status, CreatedAt: at(0), Version: ptr("1"),
	})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func depIDs(rows []PdDeployment) []string {
	return idsOf(rows, func(d PdDeployment) string { return d.ID })
}

// PdSchemaTest.theOrderingColumnIsTheDatabasesAndItIsMonotonic and
// PdDeploymentOrderingTest.twoRowsRecordedInTheSameTickComeBackInTheOrderTheyWereWritten.
func TestDeploymentsComeBackInTheOrderTheyWereWritten(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	env := ptr("ordering-env")

	// Same tick, and ids chosen so that `id desc` would put the SECOND row first.
	first := seedDeployment(t, q, "aaaa-first", "app", env, "DECOMMISSIONED")
	second := seedDeployment(t, q, "zzzz-second", "app", env, "ACTIVE")
	third := seedDeployment(t, q, "mmmm-third", "qits-idp", nil, "ACTIVE")

	if first.Seq == nil || second.Seq == nil || third.Seq == nil {
		t.Fatal("the database assigns the ordering column itself")
	}
	if !(*first.Seq < *second.Seq && *second.Seq < *third.Seq) {
		t.Fatalf("seq must count up: %d %d %d", *first.Seq, *second.Seq, *third.Seq)
	}

	for i := 0; i < 2; i++ { // a second read says the same thing: a random tiebreak would not
		rows, err := q.ListDeploymentsByEnvironment(ctx, env)
		if err != nil {
			t.Fatal(err)
		}
		sameIDs(t, "newest first", depIDs(rows), []string{"zzzz-second", "aaaa-first"})
	}

	all, err := q.ListAllDeploymentsDesc(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "all, newest first", depIDs(all), []string{"mmmm-third", "zzzz-second", "aaaa-first"})

	byApp, err := q.ListDeploymentsByApplicationDesc(ctx, "app")
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "application, newest first", depIDs(byApp), []string{"zzzz-second", "aaaa-first"})

	names, err := q.ListDeploymentsByApplicationNamesDesc(ctx, []string{"app", "qits-idp"})
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "several applications", depIDs(names), []string{"mmmm-third", "zzzz-second", "aaaa-first"})

	byIDs, err := q.ListDeploymentsByIDs(ctx, []string{"aaaa-first", "mmmm-third", "absent"})
	if err != nil || len(byIDs) != 2 {
		t.Fatalf("by ids: %v %v", byIDs, err)
	}
}

// PdSchemaTest.aDeploymentNeedsNoServiceRowAndNoEnvironmentRow and
// PdSchemaTest.v16MarksNoRowInterruptedUnlessTheSweepSaysSo.
func TestDeploymentNeedsNoTopologyAndIsNotInterruptedByDefault(t *testing.T) {
	ctx := context.Background()
	q, pool := setup(t)

	d := seedDeployment(t, q, "d-orphan", "a-service-no-row-describes", ptr("a-tier-no-row-describes"), "ACTIVE")
	eq(t, "no FK into the topology", d.ID, "d-orphan")
	eq(t, "interrupted defaults to false", d.Interrupted, false)

	if err := q.UpdateDeploymentStatus(ctx, UpdateDeploymentStatusParams{ID: "d-orphan", Status: "FAILED", Detail: ptr("crashed"), FinishedAt: ptr(at(3)), Interrupted: true}); err != nil {
		t.Fatal(err)
	}
	got, err := q.GetDeploymentByID(ctx, "d-orphan")
	if err != nil {
		t.Fatal(err)
	}
	eq(t, "interrupted", got.Interrupted, true)
	eq(t, "status", got.Status, "FAILED")
	sval(t, "detail", got.Detail, "crashed")
	if !got.FinishedAt.Equal(at(3)) {
		t.Fatalf("finished_at: %v", got.FinishedAt)
	}
	// There is no third answer for the flag.
	if _, err := pool.Exec(ctx, "update pd_deployment set interrupted = null where id = 'd-orphan'"); err == nil {
		t.Fatal("interrupted must stay not-null")
	}
	if _, err := q.GetDeploymentByID(ctx, "missing"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("missing: %v", err)
	}
}

func TestDeploymentFieldsRoundTrip(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	cause := newID()
	in := InsertDeploymentParams{
		ID: "d-full", ApplicationName: "app", EnvironmentID: ptr("env"), CommitSha: ptr("abc123"), RunID: ptr("run-1"),
		Status: "QUEUED", ContainerName: ptr("c1"), Detail: ptr("queued"), CreatedAt: at(1), FinishedAt: ptr(at(2)),
		CausationID: &cause, Routes: ptr(`[{"path":"/"}]`), UpstreamPort: ptr(int32(8080)), NavigationLabel: ptr("App"),
		NavigationPosition: ptr(int32(4)), BrowserHost: ptr("app.example"), NavigationEntries: ptr(`[]`), ApiDocs: ptr("/docs"),
		Version: ptr("2026.1.1"), Interrupted: true, RetiredSettings: ptr("a=b"),
	}
	d, err := q.InsertDeployment(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	got, err := q.GetDeploymentByID(ctx, "d-full")
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range []PdDeployment{d, got} {
		sval(t, "commit", x.CommitSha, "abc123")
		sval(t, "run", x.RunID, "run-1")
		sval(t, "container", x.ContainerName, "c1")
		sval(t, "causation", x.CausationID, cause)
		sval(t, "routes", x.Routes, `[{"path":"/"}]`)
		eq(t, "port", *x.UpstreamPort, int32(8080))
		sval(t, "label", x.NavigationLabel, "App")
		eq(t, "position", *x.NavigationPosition, int32(4))
		sval(t, "host", x.BrowserHost, "app.example")
		sval(t, "entries", x.NavigationEntries, "[]")
		sval(t, "api docs", x.ApiDocs, "/docs")
		sval(t, "version", x.Version, "2026.1.1")
		eq(t, "interrupted", x.Interrupted, true)
		sval(t, "retired", x.RetiredSettings, "a=b")
	}

	if err := q.UpdateDeploymentContainerName(ctx, UpdateDeploymentContainerNameParams{ID: "d-full", ContainerName: ptr("c2")}); err != nil {
		t.Fatal(err)
	}
	if err := q.UpdateDeploymentDetailOnly(ctx, UpdateDeploymentDetailOnlyParams{ID: "d-full", Detail: ptr("only detail")}); err != nil {
		t.Fatal(err)
	}
	if err := q.UpdateDeploymentRetiredSettings(ctx, UpdateDeploymentRetiredSettingsParams{ID: "d-full", RetiredSettings: ptr("x=y")}); err != nil {
		t.Fatal(err)
	}
	got, _ = q.GetDeploymentByID(ctx, "d-full")
	sval(t, "container", got.ContainerName, "c2")
	sval(t, "detail", got.Detail, "only detail")
	sval(t, "retired", got.RetiredSettings, "x=y")
	eq(t, "status untouched", got.Status, "QUEUED")
}

func TestDeploymentStatusListings(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	seedDeployment(t, q, "d-queued", "a", ptr("e"), "QUEUED")
	seedDeployment(t, q, "d-active", "a", ptr("e"), "ACTIVE")
	seedDeployment(t, q, "d-starting", "b", ptr("e"), "STARTING")
	seedDeployment(t, q, "d-held", "c", nil, "SPEC_UNREADABLE")
	seedDeployment(t, q, "d-failed", "c", ptr("e"), "FAILED")
	seedDeployment(t, q, "d-active2", "b", nil, "ACTIVE")

	inflight, err := q.ListInFlightDeployments(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "in flight, oldest first", depIDs(inflight), []string{"d-queued", "d-starting"})

	held, err := q.ListHeldSpecDeployments(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "held", depIDs(held), []string{"d-held"})

	active, err := q.ListActiveDeployments(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "active, newest first", depIDs(active), []string{"d-active2", "d-active"})

	both, err := q.ListActiveAndDeployingDeployments(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "active and deploying, oldest first", depIDs(both), []string{"d-queued", "d-active", "d-starting", "d-active2"})
}

// The sweep's predecessor lookup across a null tier, as the store's own queries express it.
func TestPlaceQueriesMatchAcrossANullTier(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	seedDeployment(t, q, "p-env", "qits-platform-deployments", ptr("env-1"), "ACTIVE")
	seedDeployment(t, q, "p-platform", "qits-platform-deployments", nil, "ACTIVE")
	seedDeployment(t, q, "o-platform", "qits-platform-deployments", nil, "STARTING")

	nullPlace, err := q.ListDeploymentsForPlaceDesc(ctx, ListDeploymentsForPlaceDescParams{ApplicationName: "qits-platform-deployments"})
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "the platform plane only", depIDs(nullPlace), []string{"o-platform", "p-platform"})
	envPlace, err := q.ListDeploymentsForPlaceDesc(ctx, ListDeploymentsForPlaceDescParams{ApplicationName: "qits-platform-deployments", EnvironmentID: ptr("env-1")})
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "the tier's copy", depIDs(envPlace), []string{"p-env"})

	// Decommissioning the predecessors spares the successor, the tier's copy, and sets finished_at.
	if err := q.DecommissionActiveDeploymentsForPlace(ctx, DecommissionActiveDeploymentsForPlaceParams{
		ApplicationName: "qits-platform-deployments", FinishedAt: ptr(at(5)), ID: "o-platform",
	}); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]string{"p-platform": "DECOMMISSIONED", "p-env": "ACTIVE", "o-platform": "STARTING"} {
		d, _ := q.GetDeploymentByID(ctx, id)
		eq(t, id+" status", d.Status, want)
	}
	pp, _ := q.GetDeploymentByID(ctx, "p-platform")
	if pp.FinishedAt == nil || !pp.FinishedAt.Equal(at(5)) {
		t.Fatalf("finished_at: %v", pp.FinishedAt)
	}
}

func TestLatestObservableKeepsTheNewestOfEachPlace(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	seedDeployment(t, q, "a-old", "a", ptr("e"), "FAILED")
	seedDeployment(t, q, "a-new", "a", ptr("e"), "ACTIVE")
	seedDeployment(t, q, "b-null", "b", nil, "ACTIVE")
	seedDeployment(t, q, "b-env", "b", ptr("e"), "ACTIVE")
	// The version that serves again under a newer failed one is observed too.
	seedDeployment(t, q, "c-older", "c", ptr("e"), "ACTIVE")
	seedDeployment(t, q, "c-active", "c", ptr("e"), "ACTIVE")
	seedDeployment(t, q, "c-gone", "c", ptr("e"), "GONE")
	seedDeployment(t, q, "c-failed", "c", ptr("e"), "FAILED")
	// One refused before it had a container hides nothing; a retirement does.
	seedDeployment(t, q, "d-gone", "d", ptr("e"), "GONE")
	seedDeployment(t, q, "d-refused", "d", ptr("e"), "FAILED")
	seedDeployment(t, q, "f-gone", "f", ptr("e"), "GONE")
	seedDeployment(t, q, "f-retired", "f", ptr("e"), "DECOMMISSIONED")
	for _, id := range []string{"c-gone", "c-failed", "d-gone", "f-gone"} {
		if err := q.UpdateDeploymentContainerName(ctx, UpdateDeploymentContainerNameParams{ID: id, ContainerName: ptr("svc")}); err != nil {
			t.Fatal(err)
		}
	}
	latest, err := q.ListLatestObservableDeployments(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "latest per place", depIDs(latest), []string{"a-new", "b-env", "b-null", "c-failed", "c-gone", "c-active", "d-gone", "f-retired"})
}

func TestLatestObservableIncludesUnreplacedStoppedOrGoneUnderFailedOrRolledBack(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	withContainer := func(id, app string, env *string, status string) {
		t.Helper()
		seedDeployment(t, q, id, app, env, status)
		if err := q.UpdateDeploymentContainerName(ctx, UpdateDeploymentContainerNameParams{ID: id, ContainerName: ptr("svc-" + app)}); err != nil {
			t.Fatal(err)
		}
	}

	// Stopped or gone rows beneath newer ROLLED_BACK or FAILED rows with a container are returned.
	withContainer("g-stopped", "g", ptr("e"), "SCALED_TO_ZERO")
	withContainer("g-rb", "g", ptr("e"), "ROLLED_BACK")

	withContainer("h-stopped", "h", ptr("e"), "SCALED_TO_ZERO")
	withContainer("h-failed", "h", ptr("e"), "FAILED")

	withContainer("i-gone", "i", ptr("e"), "GONE")
	withContainer("i-rb", "i", ptr("e"), "ROLLED_BACK")

	withContainer("j-gone", "j", ptr("e"), "GONE")
	withContainer("j-failed", "j", ptr("e"), "FAILED")

	// Platform (null environment_id) place behaves the same way.
	withContainer("p-stopped", "p", nil, "SCALED_TO_ZERO")
	withContainer("p-rb", "p", nil, "ROLLED_BACK")

	// A newer DECOMMISSIONED (with or without a container) or ACTIVE row hides older SCALED_TO_ZERO/GONE rows.
	withContainer("k-stopped", "k", ptr("e"), "SCALED_TO_ZERO")
	withContainer("k-decomm", "k", ptr("e"), "DECOMMISSIONED")
	withContainer("k-failed", "k", ptr("e"), "FAILED")

	withContainer("l-stopped", "l", ptr("e"), "SCALED_TO_ZERO")
	seedDeployment(t, q, "l-retired", "l", ptr("e"), "DECOMMISSIONED")

	withContainer("m-stopped", "m", ptr("e"), "SCALED_TO_ZERO")
	withContainer("m-active", "m", ptr("e"), "ACTIVE")
	withContainer("m-rb", "m", ptr("e"), "ROLLED_BACK")

	withContainer("n-gone", "n", ptr("e"), "GONE")
	withContainer("n-active", "n", ptr("e"), "ACTIVE")
	withContainer("n-failed", "n", ptr("e"), "FAILED")

	latest, err := q.ListLatestObservableDeployments(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "unreplaced stopped/gone under failed/rolled-back", depIDs(latest), []string{
		"g-rb", "g-stopped",
		"h-failed", "h-stopped",
		"i-rb", "i-gone",
		"j-failed", "j-gone",
		"k-failed",
		"l-retired",
		"m-rb", "m-active",
		"n-failed", "n-active",
		"p-rb", "p-stopped",
	})
}

func seedRequest(t *testing.T, q *Queries, p InsertDeploymentRequestParams) PdDeploymentRequest {
	t.Helper()
	if p.ID == "" {
		p.ID = newID()
	}
	if p.QualityGate == "" {
		p.QualityGate = "UNMET"
	}
	if p.CreatedAt.IsZero() {
		p.CreatedAt = at(0)
	}
	r, err := q.InsertDeploymentRequest(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func reqIDs(rows []PdDeploymentRequest) []string {
	return idsOf(rows, func(r PdDeploymentRequest) string { return r.ID })
}

func TestDeploymentRequestsRoundTrip(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	cause := newID()

	full, err := q.InsertDeploymentRequest(ctx, InsertDeploymentRequestParams{
		ID: "r-full", CausationID: &cause, ApplicationName: "app", Version: "2026.1", EnvironmentID: ptr("env"),
		PackageName: ptr("pkg"), RepoID: ptr("repo-1"), ProjectID: ptr("proj-1"), QualityGate: "UNMET", GateDetail: ptr("waiting"),
		DeploymentID: ptr("dep-1"), CreatedAt: at(1), GateSettledAt: ptr(at(2)), Priority: ptr("BLOCKING"), Variant: ptr("blue"),
		DeployHold: true, ReleaseRequestQualifiedID: ptr("qci-rr-1"), ApprovedBy: ptr("alice"), ApprovedAt: ptr(at(3)),
		DeclinedBy: ptr("bob"), DeclinedAt: ptr(at(4)), DeclaredVariants: ptr("blue,green"), HoldIssue: ptr("iss-1"),
		HoldIssueResolvedAt: ptr(at(5)), RepoName: ptr("the-repo"), RefusalAnnouncedAt: ptr(at(6)),
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := q.GetDeploymentRequestByID(ctx, "r-full")
	if err != nil {
		t.Fatal(err)
	}
	locked, err := q.GetDeploymentRequestByIDForUpdate(ctx, "r-full")
	if err != nil {
		t.Fatal(err)
	}
	byDep, err := q.FindDeploymentRequestByDeploymentID(ctx, ptr("dep-1"))
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []PdDeploymentRequest{full, got, locked, byDep} {
		sval(t, "causation", r.CausationID, cause)
		eq(t, "version", r.Version, "2026.1")
		sval(t, "package", r.PackageName, "pkg")
		sval(t, "repo id", r.RepoID, "repo-1")
		sval(t, "project", r.ProjectID, "proj-1")
		sval(t, "gate detail", r.GateDetail, "waiting")
		sval(t, "priority", r.Priority, "BLOCKING")
		sval(t, "variant", r.Variant, "blue")
		eq(t, "hold", r.DeployHold, true)
		sval(t, "release request", r.ReleaseRequestQualifiedID, "qci-rr-1")
		sval(t, "approved by", r.ApprovedBy, "alice")
		sval(t, "declined by", r.DeclinedBy, "bob")
		sval(t, "declared variants", r.DeclaredVariants, "blue,green")
		sval(t, "hold issue", r.HoldIssue, "iss-1")
		sval(t, "repo name", r.RepoName, "the-repo")
		if r.Seq == nil || !r.GateSettledAt.Equal(at(2)) || !r.ApprovedAt.Equal(at(3)) || !r.DeclinedAt.Equal(at(4)) ||
			!r.HoldIssueResolvedAt.Equal(at(5)) || !r.RefusalAnnouncedAt.Equal(at(6)) {
			t.Fatalf("timestamps/seq: %+v", r)
		}
	}
	for _, miss := range []func() error{
		func() error { _, e := q.GetDeploymentRequestByID(ctx, "nope"); return e },
		func() error { _, e := q.GetDeploymentRequestByIDForUpdate(ctx, "nope"); return e },
		func() error { _, e := q.FindDeploymentRequestByDeploymentID(ctx, ptr("nope")); return e },
		func() error {
			_, e := q.FindNewestDeploymentRequestForAppVersion(ctx, FindNewestDeploymentRequestForAppVersionParams{ApplicationName: "x", Version: "y"})
			return e
		},
		func() error {
			_, e := q.FindApprovedDeploymentRequest(ctx, FindApprovedDeploymentRequestParams{ApplicationName: "x", Version: "y"})
			return e
		},
	} {
		if err := miss(); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("want ErrNoRows, got %v", err)
		}
	}
}

func TestDeploymentRequestListings(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	seedRequest(t, q, InsertDeploymentRequestParams{ID: "r1", ApplicationName: "app", Version: "1", EnvironmentID: ptr("env"), RepoID: ptr("repo-1"), ProjectID: ptr("p1"), ReleaseRequestQualifiedID: ptr("rr-1")})
	seedRequest(t, q, InsertDeploymentRequestParams{ID: "r2", ApplicationName: "other", Version: "1", EnvironmentID: ptr("env"), RepoID: ptr("repo-1"), ProjectID: ptr("p2"), Variant: ptr("blue"), ReleaseRequestQualifiedID: ptr("rr-1")})
	seedRequest(t, q, InsertDeploymentRequestParams{ID: "r3", ApplicationName: "app", Version: "2", EnvironmentID: ptr("env2"), RepoID: ptr("repo-2"), ProjectID: ptr("p1")})

	byEnv, err := q.ListDeploymentRequestsByEnvironment(ctx, ListDeploymentRequestsByEnvironmentParams{EnvironmentID: ptr("env")})
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "env, newest first", reqIDs(byEnv), []string{"r2", "r1"})
	byEnvApp, err := q.ListDeploymentRequestsByEnvironment(ctx, ListDeploymentRequestsByEnvironmentParams{EnvironmentID: ptr("env"), Column2: "app"})
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "env and application", reqIDs(byEnvApp), []string{"r1"})

	byProj, err := q.ListDeploymentRequestsByProjects(ctx, []string{"p1"})
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "project", reqIDs(byProj), []string{"r3", "r1"})

	noVariants, err := q.ListDeploymentRequestsByRepoVersion(ctx, ListDeploymentRequestsByRepoVersionParams{RepoID: ptr("repo-1"), Version: "1"})
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "repo version without variants", reqIDs(noVariants), []string{"r1"})
	withVariants, err := q.ListDeploymentRequestsByRepoVersion(ctx, ListDeploymentRequestsByRepoVersionParams{RepoID: ptr("repo-1"), Version: "1", Column3: true})
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "repo version with variants", reqIDs(withVariants), []string{"r2", "r1"})

	byRR, err := q.ListDeploymentRequestsByReleaseQualifiedIDForUpdate(ctx, ptr("rr-1"))
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "release request, oldest first", reqIDs(byRR), []string{"r1", "r2"})

	versions, err := q.ListDistinctVersionsForApplication(ctx, "app")
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 2 {
		t.Fatalf("versions: %v", versions)
	}

	newest, err := q.FindNewestDeploymentRequestForAppVersion(ctx, FindNewestDeploymentRequestForAppVersionParams{ApplicationName: "app", Version: "1"})
	if err != nil || newest.ID != "r1" {
		t.Fatalf("newest: %+v %v", newest, err)
	}

	unsettled, err := q.ListUnsettledDeploymentRequestsForApp(ctx, "app")
	if err != nil || len(unsettled) != 2 {
		t.Fatalf("unsettled: %v %v", unsettled, err)
	}
	eq(t, "unsettled id", unsettled[0].ID, "r1")
	sval(t, "unsettled env", unsettled[0].EnvironmentID, "env")
}

func TestApproveDeclineAndDecidedCount(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	env := ptr("env")
	for _, id := range []string{"ok", "no", "crashed", "pending"} {
		seedRequest(t, q, InsertDeploymentRequestParams{ID: id, ApplicationName: "app", Version: "1", EnvironmentID: env})
	}
	seedDeployment(t, q, "dep-ok", "app", env, "ACTIVE")
	seedDeployment(t, q, "dep-crashed", "app", env, "FAILED")
	if err := q.UpdateDeploymentStatus(ctx, UpdateDeploymentStatusParams{ID: "dep-crashed", Status: "FAILED", Interrupted: true}); err != nil {
		t.Fatal(err)
	}

	if err := q.ApproveDeploymentRequestRow(ctx, ApproveDeploymentRequestRowParams{ID: "ok", GateDetail: ptr("fine"), GateSettledAt: ptr(at(1)), ApprovedBy: ptr("alice"), DeploymentID: ptr("dep-ok")}); err != nil {
		t.Fatal(err)
	}
	if err := q.ApproveDeploymentRequestRow(ctx, ApproveDeploymentRequestRowParams{ID: "crashed", GateSettledAt: ptr(at(1)), ApprovedBy: ptr("alice"), DeploymentID: ptr("dep-crashed")}); err != nil {
		t.Fatal(err)
	}
	if err := q.DeclineDeploymentRequestRow(ctx, DeclineDeploymentRequestRowParams{ID: "no", GateDetail: ptr("nope"), GateSettledAt: ptr(at(2)), DeclinedBy: ptr("bob")}); err != nil {
		t.Fatal(err)
	}

	ok, _ := q.GetDeploymentRequestByID(ctx, "ok")
	eq(t, "gate", ok.QualityGate, "MET")
	sval(t, "approved by", ok.ApprovedBy, "alice")
	if !ok.ApprovedAt.Equal(at(1)) || !ok.GateSettledAt.Equal(at(1)) {
		t.Fatalf("approval timestamps: %+v", ok)
	}
	sval(t, "deployment", ok.DeploymentID, "dep-ok")
	no, _ := q.GetDeploymentRequestByID(ctx, "no")
	eq(t, "gate", no.QualityGate, "UNMET")
	sval(t, "declined by", no.DeclinedBy, "bob")
	if !no.DeclinedAt.Equal(at(2)) {
		t.Fatalf("declined at: %v", no.DeclinedAt)
	}

	// What is on record for a release: here that of its application, no repository being named.
	recorded, err := q.ListRequestsOfRelease(ctx, ListRequestsOfReleaseParams{ApplicationName: "app", Version: "1", RepoID: "elsewhere"})
	if err != nil || len(recorded) != 4 {
		t.Fatalf("recorded: %+v %v", recorded, err)
	}
	for i, wantInterrupted := range []bool{false, true, false, false} { // the newest first
		if r := recorded[i]; r.Interrupted != wantInterrupted || r.Own || r.Declined || r.EnvironmentID == nil || *r.EnvironmentID != "env" {
			t.Fatalf("recorded %d: %+v", i, r)
		}
	}

	found, err := q.FindApprovedDeploymentRequest(ctx, FindApprovedDeploymentRequestParams{ApplicationName: "app", Version: "1", EnvironmentID: env})
	if err != nil {
		t.Fatal(err)
	}
	eq(t, "newest approved", found.ID, "crashed")
	sval(t, "approved by", found.ApprovedBy, "alice")
}

func TestHoldIssues(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	seedRequest(t, q, InsertDeploymentRequestParams{ID: "h1", ApplicationName: "app", Version: "1", DeployHold: true})
	seedRequest(t, q, InsertDeploymentRequestParams{ID: "h2", ApplicationName: "app", Version: "2", DeployHold: true})
	seedRequest(t, q, InsertDeploymentRequestParams{ID: "met", ApplicationName: "app", Version: "3", DeployHold: true, QualityGate: "MET"})
	seedRequest(t, q, InsertDeploymentRequestParams{ID: "free", ApplicationName: "app", Version: "4"})

	needing, err := q.ListHeldRequestsNeedingIssue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "held, oldest first", reqIDs(needing), []string{"h1", "h2"})

	if err := q.SetDeploymentRequestHoldIssue(ctx, SetDeploymentRequestHoldIssueParams{ID: "h1", HoldIssue: ptr("iss-1")}); err != nil {
		t.Fatal(err)
	}
	// The first issue sticks: setting again is a no-op.
	if err := q.SetDeploymentRequestHoldIssue(ctx, SetDeploymentRequestHoldIssueParams{ID: "h1", HoldIssue: ptr("iss-other")}); err != nil {
		t.Fatal(err)
	}
	needing, _ = q.ListHeldRequestsNeedingIssue(ctx)
	sameIDs(t, "only the one without an issue", reqIDs(needing), []string{"h2"})

	open, err := q.ListOpenHoldIssues(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "open issues", reqIDs(open), []string{"h1"})
	sval(t, "first issue kept", open[0].HoldIssue, "iss-1")

	if err := q.ResolveDeploymentRequestHoldIssue(ctx, ResolveDeploymentRequestHoldIssueParams{ID: "h1", HoldIssueResolvedAt: ptr(at(1))}); err != nil {
		t.Fatal(err)
	}
	if err := q.ResolveDeploymentRequestHoldIssue(ctx, ResolveDeploymentRequestHoldIssueParams{ID: "h1", HoldIssueResolvedAt: ptr(at(2))}); err != nil {
		t.Fatal(err)
	}
	h1, _ := q.GetDeploymentRequestByID(ctx, "h1")
	if !h1.HoldIssueResolvedAt.Equal(at(1)) {
		t.Fatalf("resolving twice must keep the first time: %v", h1.HoldIssueResolvedAt)
	}
	open, _ = q.ListOpenHoldIssues(ctx)
	if len(open) != 0 {
		t.Fatalf("resolved issues are not open: %v", reqIDs(open))
	}
}

func upsertOwed(t *testing.T, q *Queries, p UpsertOwedReleaseParams) PdOwedRelease {
	t.Helper()
	if p.ID == "" {
		p.ID = newID()
	}
	if p.AcceptedAt.IsZero() {
		p.AcceptedAt = at(0)
	}
	o, err := q.UpsertOwedRelease(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

// PdSchemaTest.anAcceptedReleaseIsUniqueOnItsEventAndTheOwedQueryReadsOnlyTheUnsettledRows and
// PdSchemaTest.bothLedgersRecordAReleasePriorityAndBothTakeNoneAtAll (owed side).
func TestOwedReleasesAreUniquePerEventAndOnlyUnsettledOnesAreOwed(t *testing.T) {
	ctx := context.Background()
	q, pool := setup(t)

	o1 := upsertOwed(t, q, UpsertOwedReleaseParams{ID: "o-1", EventID: "ev-1", ApplicationName: "qits-ci", Version: "2026.903.93059", AcceptedBy: ptr("a-dead-process"),
		PackageName: ptr("pkg"), RepoID: ptr("repo-1"), ProjectID: ptr("proj"), RepoName: ptr("qits-ci-service"), RunID: ptr("run"), Priority: ptr("HIGHER"),
		DeployHold: true, ReleaseRequestQualifiedID: ptr("qci-rr-1"), CausationID: ptr(newID())})
	eq(t, "nothing was tried yet", o1.Attempts, int32(0))
	sval(t, "priority", o1.Priority, "HIGHER")
	eq(t, "hold", o1.DeployHold, true)
	sval(t, "release request", o1.ReleaseRequestQualifiedID, "qci-rr-1")
	if o1.Seq == nil {
		t.Fatal("seq is the database's")
	}

	// One obligation per event: a re-drive re-takes the same row, which is no attempt.
	again := upsertOwed(t, q, UpsertOwedReleaseParams{ID: "o-2", EventID: "ev-1", ApplicationName: "qits-ci", Version: "2026.903.93059", AcceptedBy: ptr("another-process")})
	eq(t, "same row", again.ID, "o-1")
	eq(t, "attempts", again.Attempts, int32(0))
	sval(t, "re-taken by", again.AcceptedBy, "another-process")
	var n int
	if err := pool.QueryRow(ctx, "select count(*) from pd_owed_release").Scan(&n); err != nil || n != 1 {
		t.Fatalf("one row per event: %d %v", n, err)
	}
	// ...and the database, not just the upsert, refuses a second row for the event.
	if _, err := pool.Exec(ctx, `insert into pd_owed_release (id, event_id, application_name, version, accepted_at) values ('o-x', 'ev-1', 'a', '1', now())`); err == nil {
		t.Fatal("a second obligation for one event is refused by the database")
	}

	upsertOwed(t, q, UpsertOwedReleaseParams{ID: "o-3", EventID: "ev-2", ApplicationName: "qits-docs", Version: "2026.903.193059", AcceptedBy: ptr("a-dead-process")})
	upsertOwed(t, q, UpsertOwedReleaseParams{ID: "o-4", EventID: "ev-3", ApplicationName: "qits-none", Version: "1"}) // no priority, no acceptor
	if err := q.SettleOwedRelease(ctx, SettleOwedReleaseParams{ID: "o-3", SettledAt: ptr(at(2)), Outcome: ptr("DISCHARGED"), Detail: ptr("done")}); err != nil {
		t.Fatal(err)
	}

	owed, err := q.ListOrphanedOwedReleases(ctx, ptr("me"))
	if err != nil {
		t.Fatal(err)
	}
	sameIDs(t, "only unsettled rows of a process that is not me", idsOf(owed, func(o PdOwedRelease) string { return o.ID }), []string{"o-1", "o-4"})
	if owed[1].Priority != nil {
		t.Fatalf("a release may carry no priority: %v", *owed[1].Priority)
	}

	// A row this process holds is not owed work, however long it sits there.
	if _, err := pool.Exec(ctx, "update pd_owed_release set accepted_by = 'me' where id = 'o-1'"); err != nil {
		t.Fatal(err)
	}
	owed, _ = q.ListOrphanedOwedReleases(ctx, ptr("me"))
	sameIDs(t, "mine is skipped", idsOf(owed, func(o PdOwedRelease) string { return o.ID }), []string{"o-4"})

	// An attempt is counted when it begins, and may be uncounted, but never below none.
	if err := q.ExplainOwedAttempt(ctx, ExplainOwedAttemptParams{ID: "o-1", Detail: ptr("why")}); err != nil {
		t.Fatal(err)
	}
	for _, want := range []int32{1, 2} {
		row, err := q.BeginOwedAttempt(ctx, "o-1")
		if err != nil || row.Attempts != want || row.Detail == nil || *row.Detail != "why" {
			t.Fatalf("attempt: %+v %v, want %d", row, err, want)
		}
	}
	for range 3 {
		if err := q.UncountOwedAttempt(ctx, "o-1"); err != nil {
			t.Fatal(err)
		}
	}
	if row, err := q.BeginOwedAttempt(ctx, "o-1"); err != nil || row.Attempts != 1 {
		t.Fatalf("attempt: %+v %v", row, err)
	}
	if _, err := q.BeginOwedAttempt(ctx, "o-3"); err == nil {
		t.Fatal("a settled release has no further attempt")
	}

	// Settled rows keep what they were settled with.
	var outcome, detail string
	if err := pool.QueryRow(ctx, "select outcome, detail from pd_owed_release where id = 'o-3'").Scan(&outcome, &detail); err != nil {
		t.Fatal(err)
	}
	eq(t, "outcome", outcome, "DISCHARGED")
	eq(t, "detail", detail, "done")
}

func TestOwedReleaseRenameAndRepositoryLookups(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)
	upsertOwed(t, q, UpsertOwedReleaseParams{EventID: "e1", ApplicationName: "svc", Version: "1", PackageName: ptr("pkg"), RepoID: ptr("repo-1"), RepoName: ptr("old-name")})
	upsertOwed(t, q, UpsertOwedReleaseParams{EventID: "e2", ApplicationName: "svc2", Version: "1", PackageName: ptr("pkg"), RepoID: ptr("repo-1"), RepoName: ptr("old-name"), ProjectID: ptr("kept")})

	if rows, err := q.ReplaceRepositoryName(ctx, ReplaceRepositoryNameParams{RepoID: "repo-1", Was: "old-name", Name: "new-name"}); err != nil || rows != 2 {
		t.Fatal(rows, err)
	}
	if err := q.FillOwedReleaseProject(ctx, FillOwedReleaseProjectParams{RepoID: ptr("repo-1"), ProjectID: ptr("proj-new")}); err != nil {
		t.Fatal(err)
	}
	names, err := q.ListRepositoryNamesForPackage(ctx, ptr("pkg"))
	if err != nil {
		t.Fatal(err)
	}
	projectsOf := map[string]string{}
	for _, n := range names {
		projectsOf[*n.ProjectID] = *n.RepoName
	}
	if len(names) != 2 || projectsOf["proj-new"] != "new-name" || projectsOf["kept"] != "new-name" {
		t.Fatalf("names: %v", names)
	}
	// It keeps an existing project and fills a missing one.
	var filled, kept string
	pool := q.db
	if err := pool.QueryRow(ctx, "select project_id from pd_owed_release where event_id = 'e1'").Scan(&filled); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "select project_id from pd_owed_release where event_id = 'e2'").Scan(&kept); err != nil {
		t.Fatal(err)
	}
	eq(t, "filled project", filled, "proj-new")
	eq(t, "kept project", kept, "kept")
}
