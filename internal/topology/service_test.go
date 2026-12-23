package topology

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"testing"
)

// Ported from PdServiceApiTest, plus fresh tests for AllApplications.

func TestRegisteringAServiceForTheFirstTimeIsCreatedAndASecondUpsertUpdates(t *testing.T) {
	s, _, _ := newService(t)
	ctx := context.Background()
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "svc-env"})

	first, created, err := s.UpsertService(ctx, "svc-new", UpsertServiceRequest{
		Branch: ptr("feature/x"), AvailableOnEnv: new(true), HealthPath: ptr("/new/q/health/ready"), EnvironmentIds: []string{env.ID},
	})
	if err != nil || !created {
		t.Fatalf("first upsert = created %v err %v", created, err)
	}
	if first.Name != "svc-new" || *first.Branch != "feature/x" || !first.AvailableOnEnv || *first.HealthPath != "/new/q/health/ready" ||
		len(first.EnvironmentNames) != 1 || first.EnvironmentNames[0] != env.Name || first.CreatedAt.Location().String() != "UTC" {
		t.Fatalf("first = %+v", first)
	}

	second, created, err := s.UpsertService(ctx, "svc-new", UpsertServiceRequest{AvailableOnEnv: new(false), Branch: ptr("  "), HealthPath: ptr("")})
	if err != nil || created {
		t.Fatalf("second upsert = created %v err %v", created, err)
	}
	if !second.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("the same name updates the same row: %s != %s", second.CreatedAt, first.CreatedAt)
	}
	if second.Branch != nil || second.HealthPath != nil || second.AvailableOnEnv {
		t.Fatalf("blank branch and health path clear them: %+v", second)
	}
	if second.EnvironmentNames == nil || len(second.EnvironmentNames) != 0 {
		t.Fatalf("an empty link set unlinks everywhere: %#v", second.EnvironmentNames)
	}
}

func TestTheLinkSetIsReplacedRatherThanMergedAndDeduplicated(t *testing.T) {
	s, _, _ := newService(t)
	ctx := context.Background()
	a := mustCreate(t, s, CreateEnvironmentRequest{Name: "svc-replace-a"})
	b := mustCreate(t, s, CreateEnvironmentRequest{Name: "svc-replace-b"})

	dto, _, err := s.UpsertService(ctx, "svc-replace", UpsertServiceRequest{EnvironmentIds: []string{a.ID, a.ID}})
	if err != nil {
		t.Fatal(err)
	}
	if len(dto.EnvironmentNames) != 1 {
		t.Fatalf("naming an environment twice states the link once: %v", dto.EnvironmentNames)
	}
	dto, _, err = s.UpsertService(ctx, "svc-replace", UpsertServiceRequest{EnvironmentIds: []string{b.ID}})
	if err != nil {
		t.Fatal(err)
	}
	if len(dto.EnvironmentNames) != 1 || dto.EnvironmentNames[0] != b.Name {
		t.Fatalf("links = %v", dto.EnvironmentNames)
	}
	linksA, _ := s.ListEnvironmentLinks(ctx, a.ID)
	linksB, _ := s.ListEnvironmentLinks(ctx, b.ID)
	if len(linksA) != 0 || len(linksB) != 1 || linksB[0].Name != dto.Name {
		t.Fatalf("links a=%+v b=%+v", linksA, linksB)
	}
}

func TestUpsertRefusals(t *testing.T) {
	s, _, _ := newService(t)
	ctx := context.Background()
	cases := map[string]struct {
		name string
		req  UpsertServiceRequest
		want int
	}{
		"name outside the DNS label charset": {"Svc_Bad", UpsertServiceRequest{}, http.StatusBadRequest},
		"health path with shell punctuation": {"svc-bad-health", UpsertServiceRequest{HealthPath: ptr("/q;curl evil")}, http.StatusBadRequest},
		"hostile branch":                     {"svc-bad-branch", UpsertServiceRequest{Branch: ptr("../etc")}, http.StatusBadRequest},
		"unknown environment id":             {"svc-bad-env", UpsertServiceRequest{EnvironmentIds: []string{"no-such-id"}}, http.StatusNotFound},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, err := s.UpsertService(ctx, c.name, c.req)
			wantStatus(t, err, c.want)
		})
	}
	svcs, err := s.ListServices(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(svcs) != 0 {
		t.Fatalf("a refused upsert stores nothing (the unknown env rolls the insert back): %+v", svcs)
	}
}

func TestTheCatalogueIsFlatAndCarriesAServiceThatRunsNowhere(t *testing.T) {
	s, _, _ := newService(t)
	ctx := context.Background()
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "svc-flat-env"})
	if _, _, err := s.UpsertService(ctx, "svc-flat-linked", UpsertServiceRequest{EnvironmentIds: []string{env.ID}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.UpsertService(ctx, "svc-flat-unlinked", UpsertServiceRequest{}); err != nil {
		t.Fatal(err)
	}
	svcs, err := s.ListServices(ctx)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]ServiceDTO{}
	for _, svc := range svcs {
		byName[svc.Name] = svc
	}
	if l := byName["svc-flat-linked"].EnvironmentNames; len(l) != 1 || l[0] != env.Name {
		t.Fatalf("linked = %+v", byName["svc-flat-linked"])
	}
	if l := byName["svc-flat-unlinked"].EnvironmentNames; l == nil || len(l) != 0 {
		t.Fatalf("unlinked carries [] not null: %#v", l)
	}
}

func TestDeletingAServiceTakesItsLinksWithIt(t *testing.T) {
	s, _, _ := newService(t)
	ctx := context.Background()
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "svc-del-env"})
	if _, _, err := s.UpsertService(ctx, "svc-del", UpsertServiceRequest{EnvironmentIds: []string{env.ID}}); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteService(ctx, "svc-del"); err != nil {
		t.Fatal(err)
	}
	links, _ := s.ListEnvironmentLinks(ctx, env.ID)
	svcs, _ := s.ListServices(ctx)
	if len(links) != 0 || len(svcs) != 0 {
		t.Fatalf("links=%+v svcs=%+v", links, svcs)
	}
	wantStatus(t, s.DeleteService(ctx, "svc-del"), http.StatusNotFound)
}

func TestAllApplicationsListsOneRowPerLinkAndOneForAServiceLinkedNowhere(t *testing.T) {
	s, _, _ := newService(t)
	ctx := context.Background()
	a := mustCreate(t, s, CreateEnvironmentRequest{Name: "apps-a"})
	b := mustCreate(t, s, CreateEnvironmentRequest{Name: "apps-b"})
	if _, _, err := s.UpsertService(ctx, "apps-two", UpsertServiceRequest{
		Branch: ptr("main"), AvailableOnEnv: new(true), HealthPath: ptr("/two/q/health"), EnvironmentIds: []string{a.ID, b.ID},
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.UpsertService(ctx, "apps-none", UpsertServiceRequest{}); err != nil {
		t.Fatal(err)
	}
	apps, err := s.AllApplications(ctx)
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]ApplicationDTO{}
	for _, app := range apps {
		byID[app.ID] = app
	}
	if len(apps) != 3 {
		t.Fatalf("apps = %+v", apps)
	}
	none, ok := byID[":apps-none"]
	if !ok || none.EnvironmentID != nil || none.EnvironmentName != nil || none.RepoID != "apps-none" {
		t.Fatalf("unlinked application = %+v", none)
	}
	for _, env := range []EnvironmentDTO{a, b} {
		app, ok := byID[env.ID+":apps-two"]
		if !ok || *app.EnvironmentID != env.ID || *app.EnvironmentName != env.Name || !app.AvailableOnEnv ||
			*app.Branch != "main" || *app.HealthPath != "/two/q/health" {
			t.Fatalf("application in %s = %+v", env.Name, app)
		}
	}
}

func TestEnvToDTOMirrorsDesignatedIntoPlatform(t *testing.T) {
	s, _, _ := newService(t)
	env := mustCreate(t, s, CreateEnvironmentRequest{Name: "dto-env", Designated: ptr(true)})
	if !env.Platform || !env.Designated {
		t.Fatalf("platform mirrors designated: %+v", env)
	}
}

func TestLogFallsBackToTheDefaultAndUsesTheInjectedOne(t *testing.T) {
	s := &Service{}
	if s.log() != slog.Default() {
		t.Fatal("no logger configured uses slog.Default")
	}
	l := slog.New(slog.NewTextHandler(io.Discard, nil))
	s.Log = l
	if s.log() != l {
		t.Fatal("an injected logger is used")
	}
}

func TestWriteFailuresSurface(t *testing.T) {
	ctx := context.Background()

	t.Run("create insert", func(t *testing.T) {
		s, _, _ := newService(t)
		failOn(t, s.Pool, "pd_environment", "INSERT")
		_, err := s.CreateEnvironment(ctx, CreateEnvironmentRequest{Name: "wf-insert"})
		wantPlainError(t, err)
	})
	t.Run("create designate", func(t *testing.T) {
		s, _, _ := newService(t)
		mustCreate(t, s, CreateEnvironmentRequest{Name: "wf-holder", Designated: ptr(true)})
		failOn(t, s.Pool, "pd_environment", "UPDATE")
		_, err := s.CreateEnvironment(ctx, CreateEnvironmentRequest{Name: "wf-designate", Designated: ptr(true)})
		wantPlainError(t, err)
	})
	t.Run("update", func(t *testing.T) {
		s, _, _ := newService(t)
		holder := mustCreate(t, s, CreateEnvironmentRequest{Name: "wf-u-holder", Designated: ptr(true)})
		env := mustCreate(t, s, CreateEnvironmentRequest{Name: "wf-u"})
		failOn(t, s.Pool, "pd_environment", "UPDATE")
		_, err := s.UpdateEnvironment(ctx, env.ID, UpdateEnvironmentRequest{Designated: ptr(true)})
		wantPlainError(t, err)
		_, err = s.UpdateEnvironment(ctx, holder.ID, UpdateEnvironmentRequest{Name: ptr("wf-u-renamed")})
		wantPlainError(t, err)
	})
	t.Run("delete links", func(t *testing.T) {
		s, _, _ := newService(t)
		env := mustCreate(t, s, CreateEnvironmentRequest{Name: "wf-del"})
		if _, _, err := s.UpsertService(ctx, "wf-del-svc", UpsertServiceRequest{EnvironmentIds: []string{env.ID}}); err != nil {
			t.Fatal(err)
		}
		failOn(t, s.Pool, "pd_service_link", "DELETE")
		wantPlainError(t, s.DeleteEnvironment(ctx, env.ID))
		wantPlainError(t, s.DeleteService(ctx, "wf-del-svc"))
		_, _, err := s.UpsertService(ctx, "wf-del-svc", UpsertServiceRequest{})
		wantPlainError(t, err)
	})
	t.Run("delete environment row", func(t *testing.T) {
		s, _, _ := newService(t)
		env := mustCreate(t, s, CreateEnvironmentRequest{Name: "wf-del-row"})
		failOn(t, s.Pool, "pd_environment", "DELETE")
		wantPlainError(t, s.DeleteEnvironment(ctx, env.ID))
	})
	t.Run("environment vanishes during teardown", func(t *testing.T) {
		s, d, a := newService(t)
		env := mustCreate(t, s, CreateEnvironmentRequest{Name: "wf-vanish"})
		d.duringReap = func() {
			if _, err := s.Pool.Exec(ctx, `DELETE FROM pd_environment WHERE id = $1`, env.ID); err != nil {
				t.Error(err)
			}
		}
		wantStatus(t, s.DeleteEnvironment(ctx, env.ID), http.StatusNotFound)
		if len(a.deleted) != 0 {
			t.Fatal("nothing is announced when the row was already gone")
		}
	})
	t.Run("environment table fails during teardown", func(t *testing.T) {
		s, d, _ := newService(t)
		env := mustCreate(t, s, CreateEnvironmentRequest{Name: "wf-table-gone"})
		d.duringReap = func() { hideTable(t, s.Pool, "pd_environment") }
		wantPlainError(t, s.DeleteEnvironment(ctx, env.ID))
	})
	t.Run("service insert", func(t *testing.T) {
		s, _, _ := newService(t)
		failOn(t, s.Pool, "pd_service", "INSERT")
		_, _, err := s.UpsertService(ctx, "wf-svc-insert", UpsertServiceRequest{})
		wantPlainError(t, err)
	})
	t.Run("service update", func(t *testing.T) {
		s, _, _ := newService(t)
		if _, _, err := s.UpsertService(ctx, "wf-svc-update", UpsertServiceRequest{}); err != nil {
			t.Fatal(err)
		}
		failOn(t, s.Pool, "pd_service", "UPDATE")
		_, _, err := s.UpsertService(ctx, "wf-svc-update", UpsertServiceRequest{})
		wantPlainError(t, err)
	})
	t.Run("service delete", func(t *testing.T) {
		s, _, _ := newService(t)
		if _, _, err := s.UpsertService(ctx, "wf-svc-delete", UpsertServiceRequest{}); err != nil {
			t.Fatal(err)
		}
		failOn(t, s.Pool, "pd_service", "DELETE")
		wantPlainError(t, s.DeleteService(ctx, "wf-svc-delete"))
	})
	t.Run("link insert", func(t *testing.T) {
		s, _, _ := newService(t)
		env := mustCreate(t, s, CreateEnvironmentRequest{Name: "wf-link-insert"})
		failOn(t, s.Pool, "pd_service_link", "INSERT")
		_, _, err := s.UpsertService(ctx, "wf-link-svc", UpsertServiceRequest{EnvironmentIds: []string{env.ID}})
		wantPlainError(t, err)
	})
	t.Run("link environment lookup", func(t *testing.T) {
		s, _, _ := newService(t)
		if _, _, err := s.UpsertService(ctx, "wf-lookup-svc", UpsertServiceRequest{}); err != nil {
			t.Fatal(err)
		}
		hideTable(t, s.Pool, "pd_environment")
		_, _, err := s.UpsertService(ctx, "wf-lookup-svc", UpsertServiceRequest{EnvironmentIds: []string{"x"}})
		wantPlainError(t, err)
	})
}
