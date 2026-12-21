package deploy

// VersionsTest, the deploy half of DeploymentIdentifiersTest, and fresh tests for Go
// code without a Java ancestor: ValidateSoftwareReleased, PackageAppName, the image
// tag helpers, ReleaseTips, Engine.Run / Enqueue, AnnounceDurably and preview.go.

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

func TestVersions(t *testing.T) {
	newer := [][2]string{
		{"2026.731.193059", "2026.731.93059"}, // an unpadded stamp orders by the number, not the text
		{"2027.101.0", "2026.1231.235959"},
		{"2026.1231.0", "2026.903.235959"},
		{"2026.903.2", "2026.903.1"},
		{"2026.903.1.1", "2026.903.1"}, // more segments win the tie
		{"2026.101.0", ""},             // nothing is older than everything
		{"2026.903.1-rc2", "2026.903.1-rc1"},
		{"2026.903.2", "2026.903.1-rc9"},
	}
	for _, p := range newer {
		if !IsNewerVersion(p[0], p[1]) || IsNewerVersion(p[1], p[0]) {
			t.Errorf("%q should be newer than %q", p[0], p[1])
		}
	}
	if IsNewerVersion("2026.903.113443", "2026.903.113443") || IsNewerVersion("", "") {
		t.Error("a version is never newer than itself")
	}
	huge := "2026.903." + strings.Repeat("9", 40)
	if IsNewerVersion(huge, huge) || CompareVersions(huge, "2026.903.1") == 0 {
		t.Error("an absurdly long segment is text rather than an overflow")
	}
	if CompareVersions("1.a", "1.b") >= 0 || CompareVersions("1.10", "1.9") <= 0 || CompareVersions("1.2", "1.2.0") >= 0 {
		t.Error("segment comparison")
	}
}

func TestPackageAppName(t *testing.T) {
	cases := map[string]string{
		"qits/qits-ci":          "qits-ci",
		" qits-ci ":             "qits-ci",
		"registry/qits/x:1.0.0": "x",
		"x:latest":              "x",
		"":                      "",
	}
	for in, want := range cases {
		if got := PackageAppName(in); got != want {
			t.Errorf("PackageAppName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestImageTags(t *testing.T) {
	cases := map[string]string{
		"registry.qits.x:8080/qits/qits-ci:1.2.3":            "1.2.3",
		"registry.qits.x:8080/qits/qits-ci:1.2.3@sha256:abc": "1.2.3",
		"registry.qits.x:8080/qits/qits-ci@sha256:abc":       "",
		"registry.qits.x:8080/qits/qits-ci":                  "",
		"qits-ci:7":                                          "7",
		"qits-ci":                                            "",
	}
	for in, want := range cases {
		if got := tagOfImage(in); got != want {
			t.Errorf("tagOfImage(%q) = %q, want %q", in, got, want)
		}
	}
	if !imageCarriesTag("r/qits/x:1", "1") || imageCarriesTag("r/qits/x:1", "2") {
		t.Error("imageCarriesTag")
	}
}

func TestValidateSoftwareReleased(t *testing.T) {
	ok, err := ValidateSoftwareReleased(SoftwareReleasedRequest{
		RunID: sp("run-1"), RepoID: " repo-1 ", ProjectID: sp("proj-1"), RepoName: sp("qits-ci"),
		Version: " 2026.1220.1 ", Priority: sp("HIGH"), DeployHold: bp(true), ReleaseRequestQualifiedID: sp(" qits-rr-1 "),
	})
	if err != nil {
		t.Fatal(err)
	}
	if ok.ApplicationName != "qits-ci" || ok.Repo.RepoID != "repo-1" || ok.Repo.ProjectID != "proj-1" || ok.Version != "2026.1220.1" ||
		!ok.DeployHold || deref(ok.ReleaseRequestQualifiedID) != "qits-rr-1" || ok.Door != DoorManual || deref(ok.Priority) != "HIGH" {
		t.Fatalf("%+v", ok)
	}
	// With no names, the application is named after its repository id; an explicit application wins.
	plain, _ := ValidateSoftwareReleased(SoftwareReleasedRequest{RepoID: "repo-1", Version: "1"})
	if plain.ApplicationName != "repo-1" || plain.DeployHold || plain.ReleaseRequestQualifiedID != nil {
		t.Fatalf("%+v", plain)
	}
	named, _ := ValidateSoftwareReleased(SoftwareReleasedRequest{RepoID: "repo-1", RepoName: sp("n"), Application: sp("qits-app"), Version: "1",
		ReleaseRequestQualifiedID: sp(strings.Repeat("q", 256))})
	if named.ApplicationName != "qits-app" || named.ReleaseRequestQualifiedID != nil {
		t.Fatalf("%+v", named)
	}

	bad := []struct {
		req SoftwareReleasedRequest
		msg string
	}{
		{SoftwareReleasedRequest{RunID: sp(strings.Repeat("r", 65)), RepoID: "r", Version: "1"}, "Invalid run id"},
		{SoftwareReleasedRequest{RunID: sp("-bad"), RepoID: "r", Version: "1"}, "Invalid run id"},
		{SoftwareReleasedRequest{RepoID: "", Version: "1"}, "Invalid repository id"},
		{SoftwareReleasedRequest{RepoID: "a/b", Version: "1"}, "Invalid repository id"},
		{SoftwareReleasedRequest{RepoID: "r", ProjectID: sp("p q"), Version: "1"}, "Invalid project id"},
		{SoftwareReleasedRequest{RepoID: "r", RepoName: sp("n.m"), Version: "1"}, "Invalid repository name"},
		{SoftwareReleasedRequest{RepoID: "r", Version: ""}, "Invalid release version"},
		{SoftwareReleasedRequest{RepoID: "r", Version: "1 2"}, "Invalid release version"},
		{SoftwareReleasedRequest{RepoID: "r", Version: "1", Application: sp("bad_name")}, "Invalid application name"},
	}
	for _, b := range bad {
		_, err := ValidateSoftwareReleased(b.req)
		if statusOf(t, err) != http.StatusBadRequest || err.Error() != b.msg {
			t.Errorf("%+v: %v", b.req, err)
		}
	}
	// A blank run id is no run id rather than a refusal.
	if _, err := ValidateSoftwareReleased(SoftwareReleasedRequest{RunID: sp(" "), RepoID: "r", Version: "1"}); err != nil {
		t.Fatal(err)
	}
}

func TestReleaseTips(t *testing.T) {
	h := newHarness(t)
	tips := &ReleaseTips{Pool: h.pool}
	// The database floor seeds an application this process has not seen.
	h.seedRequest(reqSeed{app: "qits-x", version: "1.0.5", repo: "r", settled: true})
	h.seedRequest(reqSeed{app: "qits-x", version: "1.0.10", repo: "r", settled: true})
	if ok, _ := tips.Claim(h.ctx, "qits-x", "1.0.9"); ok {
		t.Fatal("older than the requested floor")
	}
	if ok, _ := tips.Reclaim(h.ctx, "qits-x", "1.0.10"); !ok {
		t.Fatal("reclaim accepts the floor itself")
	}
	if ok, _ := tips.Claim(h.ctx, "qits-x", "1.0.10"); ok {
		t.Fatal("claim needs strictly newer")
	}
	if ok, _ := tips.Claim(h.ctx, "qits-x", "1.0.11"); !ok {
		t.Fatal("newer claims")
	}
	if ok, _ := tips.Reclaim(h.ctx, "qits-x", "1.0.10"); ok {
		t.Fatal("reclaim below the tip")
	}
	// IsTip consults both the in-memory tip and the requested versions.
	if tip, _ := tips.IsTip(h.ctx, "qits-x", "1.0.10"); tip {
		t.Fatal("1.0.10 was overtaken in memory")
	}
	if tip, _ := tips.IsTip(h.ctx, "qits-x", "1.0.11"); !tip {
		t.Fatal("1.0.11 is the tip")
	}
	if tip, _ := tips.IsTip(h.ctx, "qits-new", "1"); !tip {
		t.Fatal("an application nothing requested is at its tip")
	}
	if ok, _ := tips.Claim(h.ctx, "qits-new", "1"); !ok {
		t.Fatal("a first claim always wins")
	}
	h.seedRequest(reqSeed{app: "qits-y", version: "3", repo: "r", settled: true})
	if tip, _ := tips.IsTip(h.ctx, "qits-y", "2"); tip {
		t.Fatal("a requested newer version overtakes")
	}
	// A closed pool surfaces as an error rather than a verdict.
	broken := &ReleaseTips{Pool: closedPool(t)}
	if _, err := broken.Claim(h.ctx, "a", "1"); err == nil {
		t.Fatal("expected an error")
	}
	if _, err := broken.IsTip(h.ctx, "a", "1"); err == nil {
		t.Fatal("expected an error")
	}
}

func TestDatabaseErrorsSurface(t *testing.T) {
	h := newHarness(t)
	h.e.Pool = closedPool(t)
	h.e.Tips = &ReleaseTips{Pool: h.e.Pool}
	if err := h.e.HandleSoftwareRelease(h.ctx, "01a295e7-0000-7000-8000-000000000009", busPayload("qits-x", "1")); err == nil {
		t.Fatal("a claim that cannot read its floor fails the delivery")
	}
	if err := h.e.AnnounceDurably(h.ctx, ReleaseInput{EventID: "e", ApplicationName: "qits-x", Version: "1"}); err == nil {
		t.Fatal("an obligation that cannot be recorded is an error")
	}
	if _, err := h.e.ListRequests(h.ctx, "e", "", "", "", "", false); err == nil {
		t.Fatal()
	}
	if _, err := h.e.ListRequests(h.ctx, "", "", "p", "", "", false); err == nil {
		t.Fatal()
	}
	if _, err := h.e.GetRequest(h.ctx, "x"); err == nil {
		t.Fatal()
	}
	if _, err := h.e.ApproveRequest(h.ctx, "x", ""); err == nil {
		t.Fatal()
	}
	if _, err := h.e.DeclineRequest(h.ctx, "x", "", ""); err == nil {
		t.Fatal()
	}
	if _, err := h.e.Scale(h.ctx, "e:qits-x", ip(1), ""); err == nil {
		t.Fatal()
	}
	if _, err := h.e.Start(h.ctx, "e:qits-x"); err == nil {
		t.Fatal()
	}
	if _, err := h.e.Rollback(h.ctx, "e:qits-x", &RollbackRequest{Version: "1", Reason: "r"}, ""); err == nil {
		t.Fatal()
	}
	if _, err := h.e.Retire(h.ctx, "e:qits-x", ""); err == nil {
		t.Fatal()
	}
	if _, err := h.e.Decommission(h.ctx, "e:qits-x", nil, ""); err == nil {
		t.Fatal()
	}
	if err := h.e.refuseIfInUse(h.ctx, "e:qits-x", "qits-x"); err == nil {
		t.Fatal()
	}
	// The sweeps and the observer give up quietly.
	h.e.SweepInFlight(h.ctx)
	h.e.SweepHeldSpecReads(h.ctx)
	h.e.OwedReleaseSweep(h.ctx)
	h.e.Observer.ObserveOnce(h.ctx)
	h.e.HoldIssues.Sweep(h.ctx)
	h.e.processRelease(h.ctx, ReleaseInput{ApplicationName: "qits-x", Version: "1", Repo: repoRef("r")}, nil)
}

func TestAnnounceDurablyRecordsTheObligationBeforeQueuing(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	in := h.input(rel{app: "qits-x", version: "1.0.0", runID: sp("run-9"), project: "p", repoName: "x"})
	in.EventID = "01a295e7-0000-7000-8000-0000000000aa"
	in.Door = DoorReleaseEvent
	if err := h.e.AnnounceDurably(h.ctx, in); err != nil {
		t.Fatal(err)
	}
	var acceptedBy, runID string
	if err := h.pool.QueryRow(h.ctx, "SELECT accepted_by, run_id FROM pd_owed_release WHERE event_id = $1", in.EventID).Scan(&acceptedBy, &runID); err != nil {
		t.Fatal(err)
	}
	if acceptedBy != h.e.instanceID || runID != "run-9" || len(h.e.workCh) != 1 {
		t.Fatalf("accepted by %q run %q queued %d", acceptedBy, runID, len(h.e.workCh))
	}
	h.drain()
	if owedOutcome(h, in.EventID) != "DISCHARGED" {
		t.Fatal("discharged after the worker ran")
	}
}

func TestEnqueueNeverBlocksTheCallerWhenTheQueueIsFull(t *testing.T) {
	e := NewEngine(&Engine{})
	for i := 0; i < cap(e.workCh); i++ {
		e.Enqueue(func(context.Context) {})
	}
	var ran atomic.Bool
	e.Enqueue(func(context.Context) { ran.Store(true) }) // returns at once; a goroutine waits for room
	for i := 0; i <= cap(e.workCh); i++ {
		select {
		case fn := <-e.workCh:
			fn(context.Background())
		case <-time.After(5 * time.Second):
			t.Fatal("the overflowing operation never arrived")
		}
	}
	if !ran.Load() {
		t.Fatal("the overflowing operation ran last")
	}
	if e.ImageRepository != "qits" || e.log() == nil {
		t.Fatal("defaults")
	}
}

func TestEngineRunSweepsAtStartupAndOnEveryTicker(t *testing.T) {
	h := newHarness(t)
	desk := newHoldDesk(h)
	h.e.ObserveEvery = 3 * time.Millisecond
	h.e.OwedSweepEvery = 3 * time.Millisecond
	h.e.HoldSweepEvery = 3 * time.Millisecond

	interrupted := h.seedDeployment(depSeed{app: "qits-a", status: "STARTING", version: "1", container: "dev-qits-a"})
	held := h.seedDeployment(depSeed{app: "qits-b", status: "SPEC_UNREADABLE", version: "1"})
	vanished := h.seedDeployment(depSeed{app: "qits-c", status: "ACTIVE", version: "1", container: "dev-qits-c"})
	ev := h.seedOrphan(owedSeed{app: "qits-d", version: "1"})
	h.seedRequest(reqSeed{app: "qits-e", version: "1", repo: "r", project: "p", gate: "UNMET", hold: true})

	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	h.e.Run(ctx)

	waitFor(t, func() bool {
		a, _ := h.q.GetDeploymentByID(h.ctx, interrupted.ID)
		b, _ := h.q.GetDeploymentByID(h.ctx, held.ID)
		c, _ := h.q.GetDeploymentByID(h.ctx, vanished.ID)
		var settled *time.Time
		_ = h.pool.QueryRow(h.ctx, "SELECT settled_at FROM pd_owed_release WHERE event_id = $1", ev).Scan(&settled)
		desk.mu.Lock()
		opened := len(desk.opened)
		desk.mu.Unlock()
		return a.Status == "FAILED" && b.Status == "FAILED" && c.Status == "GONE" && settled != nil && opened == 1
	})
	// Rendezvous with the worker before cancelling, so no operation is mid-flight on the pool.
	done := make(chan struct{})
	h.e.Enqueue(func(context.Context) { close(done) })
	<-done
	cancel()
}

func TestTheObservationRetriesAnOwedCertificateRollout(t *testing.T) {
	h := newHarness(t)
	h.docker.put("dev-qits-x", &fakeSvc{Tasks: "Running", Replicas: 1, Labels: map[string]string{
		domain.LabelAppName: "qits-x", domain.LabelEnvironment: h.env.ID, domain.LabelTLS: "wildcard",
	}})
	var asked atomic.Int32
	h.e.Certs.QueueRedeploy = func(context.Context, string, string, string) error {
		asked.Add(1)
		return errors.New("not now")
	}
	h.e.Certs.OnIssued(h.ctx, certs.CertificateIssuedPayload{Serial: "bb"})
	h.e.ObserveEvery = 3 * time.Millisecond
	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	h.e.Run(ctx)
	waitFor(t, func() bool { return asked.Load() == 2 })
	done := make(chan struct{})
	h.e.Enqueue(func(context.Context) { close(done) })
	<-done
	cancel()
}

// countingSQL counts the retired-database sweeps by their database listings.
type countingSQL struct{ lists atomic.Int32 }

func (c *countingSQL) Exec(context.Context, string, []string) error { return nil }
func (c *countingSQL) Databases(context.Context, string) ([]string, error) {
	c.lists.Add(1)
	return nil, nil
}

// qits-4313: the retired-database sweep runs at boot and on its own timer.
func TestTheRetiredDatabaseSweepRunsAtBootAndOnItsTimer(t *testing.T) {
	for _, every := range []time.Duration{0, 3 * time.Millisecond} {
		h := newHarness(t)
		sql := &countingSQL{}
		h.e.DBDrops.ServerSQL = sql
		h.e.DropSweepEvery = every
		ctx, cancel := context.WithCancel(h.ctx)
		h.e.Run(ctx)
		// One environment, one server: each sweep lists it once.
		want := int32(1)
		if every > 0 {
			want = 3
		}
		waitFor(t, func() bool { return sql.lists.Load() >= want })
		done := make(chan struct{})
		h.e.Enqueue(func(context.Context) { close(done) })
		<-done
		cancel()
		if every == 0 {
			time.Sleep(20 * time.Millisecond)
			if got := sql.lists.Load(); got != 1 {
				t.Fatalf("without a timer the sweep runs once at boot: %d listings", got)
			}
		}
	}
}

func TestTheRunLoopRunsOptionalSweepersOnlyWhenWired(t *testing.T) {
	h := newHarness(t)
	h.e.Resources, h.e.Egress, h.e.DBDrops, h.e.PublicClaims, h.e.SplitCheck = nil, nil, nil, nil, nil
	h.e.ObserveEvery = 2 * time.Millisecond
	vanished := h.seedDeployment(depSeed{app: "qits-c", status: "ACTIVE", version: "1", container: "dev-qits-c"})
	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	h.e.Run(ctx)
	waitFor(t, func() bool {
		c, _ := h.q.GetDeploymentByID(h.ctx, vanished.ID)
		return c.Status == "GONE"
	})
	done := make(chan struct{})
	h.e.Enqueue(func(context.Context) { close(done) })
	<-done
	cancel()
}

func TestLiveEnvironment(t *testing.T) {
	h := newHarness(t)
	h.docker.put("dev-qits-x", &fakeSvc{Env: []string{"B=2", "A=1", "PEM=-----BEGIN CERTIFICATE-----", "abc", "-----END CERTIFICATE-----"}})
	h.docker.put("dev-qits-empty", &fakeSvc{})
	got := h.e.LiveEnvironment(h.ctx, "dev-qits-x")
	if !slices.Equal(got, []string{"A=1", "B=2", "PEM=-----BEGIN CERTIFICATE-----\nabc\n-----END CERTIFICATE-----"}) {
		t.Fatalf("%q", got)
	}
	if h.e.LiveEnvironment(h.ctx, "dev-qits-empty") != nil || h.e.LiveEnvironment(h.ctx, "missing") != nil {
		t.Fatal("nothing live is nil")
	}
	h.e.Driver = nil
	if h.e.LiveEnvironment(h.ctx, "dev-qits-x") != nil || h.e.StagedEnvironment(h.ctx, "a", "dev", "s", "1", nil) != nil {
		t.Fatal("no driver, no environment")
	}
}

func TestStagedEnvironmentRendersTheDeployerOwnedVariables(t *testing.T) {
	h := newHarness(t)
	t.Setenv(domain.EnvTrustAnchors, " anchors ")
	h.docker.put("dev-qits-x", &fakeSvc{Labels: map[string]string{domain.LabelTLS: "wildcard"}})
	h.docker.put("dev-qits-other", &fakeSvc{})
	res := []store.PdResource{
		{ResourceType: "postgresql", ResourceName: "db", DatabaseName: sp("qits_x"), RoleName: sp("qits_x"), Password: "pw", Server: "public"},
		{ResourceType: "postgresql-monitor", ResourceName: "mon", RoleName: sp("qits_x_monitor"), DatabaseName: sp("postgres"), Password: "mpw", Server: "private"},
		{ResourceType: "postgresql", ResourceName: "half"}, // no database recorded: skipped
		{ResourceType: "idp-client", ResourceName: "idp", ClientID: sp("dev-qits-x"), Password: "secret"},
		{ResourceType: "idp-client", ResourceName: "noclient"},
	}
	got := strings.Join(h.e.StagedEnvironment(h.ctx, "qits-x", "dev", "dev-qits-x", "1.0.0", res), "\n")
	for _, want := range []string{
		"QITS_ENVIRONMENT=dev", "QITS_APPLICATION=qits-x", "QITS_RESOURCE_DB_USERNAME=qits_x", "QITS_RESOURCE_DB_PASSWORD=pw",
		"QITS_RESOURCE_DB_URL=jdbc:postgresql://", "QITS_RESOURCE_MON_USERNAME=qits_x_monitor",
		"QITS_RESOURCE_IDP_URL=https://idp.qits.wohlben.eu/idp", "QITS_RESOURCE_IDP_CLIENT_ID=dev-qits-x",
		"QITS_RESOURCE_IDP_CLIENT_SECRET=secret", domain.EnvTrustAnchors + "=anchors", "service.version=1.0.0",
	} {
		mustContain(t, got, want)
	}
	if strings.Contains(got, "HALF") || strings.Contains(got, "NOCLIENT") {
		t.Fatalf("incomplete resources rendered: %s", got)
	}
}
