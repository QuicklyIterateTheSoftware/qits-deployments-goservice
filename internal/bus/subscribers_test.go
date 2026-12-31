package bus

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"slices"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

var quiet = slog.New(slog.NewTextHandler(discard{}, nil))

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

type receivedRelease struct {
	eventID string
	payload SoftwareReleasePayload
}

type fakeReleases struct {
	got []receivedRelease
	err error
}

func (f *fakeReleases) HandleSoftwareRelease(_ context.Context, eventID string, p SoftwareReleasePayload) error {
	f.got = append(f.got, receivedRelease{eventID, p})
	return f.err
}

func listener(t *testing.T, ls []eventstream.Listener, consumer string) eventstream.Listener {
	t.Helper()
	for _, l := range ls {
		if l.ConsumerID == consumer {
			return l
		}
	}
	t.Fatalf("no listener %q", consumer)
	return eventstream.Listener{}
}

func TestSubscribersAreTheFiveDurableConsumers(t *testing.T) {
	ls := Subscribers(nil, nil, nil, nil, nil, nil) // nil logger defaults
	if len(ls) != 5 {
		t.Fatalf("listeners = %d", len(ls))
	}
	// pd-software-released starts at the head: an epoch replay would redeploy the release history.
	rel := listener(t, ls, ConsumerSoftwareReleased)
	if !slices.Equal(rel.Names, []string{"SoftwareRelease"}) || rel.ReplayFromEpoch {
		t.Fatalf("software released: %+v", rel)
	}
	// pd-repository-rename replays the whole log: a converging name correction.
	ren := listener(t, ls, ConsumerRepositoryRenamed)
	if !slices.Equal(ren.Names, []string{"RepositoryRenamed"}) || !ren.ReplayFromEpoch {
		t.Fatalf("repository renamed: %+v", ren)
	}
	// pd-project-lifecycle replays the whole log: pd_project has no other source.
	proj := listener(t, ls, "pd-project-lifecycle")
	if !slices.Equal(proj.Names, []string{"ProjectCreated", "ProjectChanged", "ProjectDeleted"}) || !proj.ReplayFromEpoch {
		t.Fatalf("project lifecycle: %+v", proj)
	}
	cert := listener(t, ls, ConsumerCertificateRollout)
	if !slices.Equal(cert.Names, []string{"CertificateIssued", "CertificateExpiring"}) || cert.ReplayFromEpoch {
		t.Fatalf("certificate rollout: %+v", cert)
	}
	auto := listener(t, ls, ConsumerAutoResolve)
	if !slices.Equal(auto.Names, []string{"ReleaseRequestStateChanged", "ToggleChanged"}) || auto.ReplayFromEpoch {
		t.Fatalf("auto-resolve: %+v", auto)
	}
	if ConsumerAutoResolve != "pd-auto-resolve" || ConsumerSoftwareReleased != "pd-software-released" || ConsumerRepositoryRenamed != "pd-repository-rename" || ConsumerCertificateRollout != "pd-certificate-rollout" {
		t.Fatal("consumer ids are storage and must not drift")
	}
}

// Ported from PdBusReleaseIntakeTest.onlyDockerArtifactsAreEvenLookedAt, extended for daemon public-ingress (qits-6061).
func TestOnlyDockerAndPublicIngressDaemonReleasesAreSelected(t *testing.T) {
	l := listener(t, Subscribers(nil, nil, nil, nil, nil, quiet), ConsumerSoftwareReleased)
	frame := func(payload string) eventstream.Frame {
		return eventstream.Frame{ID: "e-1", Name: "SoftwareRelease", Payload: payload}
	}
	for _, docker := range []string{"docker", "DOCKER", " Docker "} {
		if !l.Selects(frame(`{"repoId":"r","version":"1","packageType":"` + docker + `","packageName":"qits/app"}`)) {
			t.Fatalf("%q is selected", docker)
		}
	}
	for _, daemon := range []string{"public-ingress-linux-amd64", "public-ingress-linux-arm64"} {
		if !l.Selects(frame(`{"repoId":"r","version":"1","packageType":"daemon","packageName":"` + daemon + `"}`)) {
			t.Fatalf("daemon %q must be selected", daemon)
		}
		if !l.Selects(frame(`{"repoId":"r","version":"1","packageType":" DAEMON ","packageName":" ` + daemon + ` "}`)) {
			t.Fatalf("daemon %q (case/whitespace) must be selected", daemon)
		}
	}
	for _, rejected := range []struct{ pkgType, pkgName string }{
		{"maven", "qits/app"},
		{"npm", "qits/app"},
		{"docs", "qits/app"},
		{"", "qits/app"},
		{"daemon", "qits-ci-daemon"},
		{"daemon", "public-ingress-linux-"},
		{"daemon", "public-ingress-linux-amd64.sig"},
		{"daemon", "public-ingress"},
	} {
		if l.Selects(frame(`{"repoId":"r","version":"1","packageType":"` + rejected.pkgType + `","packageName":"` + rejected.pkgName + `"}`)) {
			t.Fatalf("%q/%q must not be selected", rejected.pkgType, rejected.pkgName)
		}
	}
	if l.Selects(frame("not json")) {
		t.Fatal("an unreadable payload is not selected")
	}
}

// Ported from PdBusReleaseIntakeTest: the decode the receiver is handed.
func TestADockerReleaseIsHandedToTheReceiverDecoded(t *testing.T) {
	ctx := context.Background()
	rec := &fakeReleases{}
	l := listener(t, Subscribers(nil, rec, nil, nil, nil, quiet), ConsumerSoftwareReleased)

	err := l.Handle(ctx, nil, eventstream.Frame{ID: "e-1", Name: "SoftwareRelease", Payload: `{"repoId":"6d0c2b1e-3a44-4b0e-9a5b-2b1c0d9e4f88",` +
		`"projectId":"qits","repoName":"bus-named-repo","version":"2026.903.113443","packageType":"docker",` +
		`"packageName":"qits/bus-plain-app","priority":"HIGHER","deployHold":true,"releaseRequestQualifiedId":"qits-rr-7"}`})
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.got) != 1 {
		t.Fatalf("received %d", len(rec.got))
	}
	got := rec.got[0]
	p := got.payload
	if got.eventID != "e-1" || p.RepoID != "6d0c2b1e-3a44-4b0e-9a5b-2b1c0d9e4f88" || p.Version != "2026.903.113443" ||
		p.PackageName != "qits/bus-plain-app" || p.PackageType != "docker" {
		t.Fatalf("decoded: %+v", got)
	}
	if *p.ProjectID != "qits" || *p.RepoName != "bus-named-repo" || *p.Priority != "HIGHER" || !*p.DeployHold || *p.ReleaseRequestQualifiedID != "qits-rr-7" {
		t.Fatalf("optional fields: %+v", p)
	}

	// No projectId, no repoName, no priority: absent stays absent (NON_NULL publisher), never invented.
	rec.got = nil
	if err := l.Handle(ctx, nil, eventstream.Frame{ID: "e-2", Payload: `{"repoId":"r","version":"1","packageType":"docker","packageName":"qits/x"}`}); err != nil {
		t.Fatal(err)
	}
	p = rec.got[0].payload
	if p.ProjectID != nil || p.RepoName != nil || p.Priority != nil || p.DeployHold != nil || p.ReleaseRequestQualifiedID != nil {
		t.Fatalf("absent fields became present: %+v", p)
	}
}

func TestReleaseHandlerSwallowsAnUnreadablePayloadAndPassesReceiverErrors(t *testing.T) {
	ctx := context.Background()
	rec := &fakeReleases{}
	l := listener(t, Subscribers(nil, rec, nil, nil, nil, quiet), ConsumerSoftwareReleased)

	// A throw would leave the poison event owed forever.
	if err := l.Handle(ctx, nil, eventstream.Frame{ID: "poison", Payload: "not json"}); err != nil {
		t.Fatalf("unreadable payload must be settled, got %v", err)
	}
	if len(rec.got) != 0 {
		t.Fatal("an unreadable payload reaches no receiver")
	}

	rec.err = errors.New("db down")
	if err := l.Handle(ctx, nil, eventstream.Frame{ID: "e-3", Payload: `{"packageType":"docker"}`}); !errors.Is(err, rec.err) {
		t.Fatalf("receiver error is the claim's to roll back, got %v", err)
	}

	// No receiver wired: nothing to do.
	none := listener(t, Subscribers(nil, nil, nil, nil, nil, quiet), ConsumerSoftwareReleased)
	if err := none.Handle(ctx, nil, eventstream.Frame{ID: "e-4", Payload: `{"packageType":"docker"}`}); err != nil {
		t.Fatal(err)
	}
}

// --- RepositoryRenamed --------------------------------------------------------------------------

type fakeNames struct {
	got []string
	err error
}

func (f *fakeNames) Renamed(_ context.Context, project, repoID string) error {
	f.got = append(f.got, project+"/"+repoID)
	return f.err
}

// The event only says which repository it is. One that says nothing is settled, one whose correction
// failed is not.
func TestARenameNamesItsRepository(t *testing.T) {
	names := &fakeNames{}
	l := listener(t, Subscribers(nil, nil, names, nil, nil, quiet), ConsumerRepositoryRenamed)
	hear := func(payload string) error {
		return l.Handle(context.Background(), nil, eventstream.Frame{ID: "e", Name: "RepositoryRenamed", Payload: payload})
	}
	for _, payload := range []string{"not json", `{"projectId":"qits","newName":"b"}`, `{"projectId":"qits","repositoryId":" "}`,
		`{"projectId":" qits ","repositoryId":" r1 ","oldName":"a","newName":"b"}`} {
		if err := hear(payload); err != nil {
			t.Fatalf("%s: %v", payload, err)
		}
	}
	if !slices.Equal(names.got, []string{"qits/r1"}) {
		t.Fatalf("got %v", names.got)
	}
	names.err = errors.New("the githost is away")
	if err := hear(`{"projectId":"qits","repositoryId":"r1"}`); !errors.Is(err, names.err) {
		t.Fatalf("the event must come again: %v", err)
	}
}

// --- CertificateIssued / CertificateExpiring routing --------------------------------------------

func TestCertificateEventsAreRoutedByName(t *testing.T) {
	ctx := context.Background()
	asked := 0
	// The listing is not known: the rollout stops right after asking, which is all routing needs.
	driver := swarmtest.Listing(t, func() ([]domain.LabelledService, bool) { asked++; return nil, false })
	mgr := &certs.Manager{
		Driver:        driver,
		QueueRedeploy: func(context.Context, string, string, string) error { return nil },
		Log:           quiet,
	}
	l := listener(t, Subscribers(nil, nil, nil, mgr, nil, quiet), ConsumerCertificateRollout)

	// Issued: a real serial reaches the rollout, which lists the swarm services.
	if err := l.Handle(ctx, nil, eventstream.Frame{Name: "CertificateIssued", Payload: `{"kind":"public","serial":"0a1b"}`}); err != nil {
		t.Fatal(err)
	}
	if asked != 1 {
		t.Fatalf("issued: asked %d times", asked)
	}

	// Expiring, with the expiring serial being the current one: OnExpiring stops before the
	// rollout. Misrouted to OnIssued, the same payload would list services again.
	if err := l.Handle(ctx, nil, eventstream.Frame{Name: "CertificateExpiring", Payload: `{"serial":"0a1b","currentSerial":"0a1b"}`}); err != nil {
		t.Fatal(err)
	}
	if asked != 1 {
		t.Fatalf("expiring with current serial must not roll out: asked %d times", asked)
	}
	// Expiring with a newer current serial does reach the rollout.
	if err := l.Handle(ctx, nil, eventstream.Frame{Name: "CertificateExpiring", Payload: `{"serial":"0a1b","currentSerial":"0c2d"}`}); err != nil {
		t.Fatal(err)
	}
	if asked != 2 {
		t.Fatalf("expiring: asked %d times", asked)
	}

	// Unreadable payloads and unknown names are settled without effect.
	for _, f := range []eventstream.Frame{
		{Name: "CertificateIssued", Payload: "not json"},
		{Name: "CertificateExpiring", Payload: "not json"},
		{Name: "CertificateRevoked", Payload: `{"serial":"0a1b"}`},
	} {
		if err := l.Handle(ctx, nil, f); err != nil {
			t.Fatalf("%s: %v", f.Name, err)
		}
	}
	if asked != 2 {
		t.Fatalf("no further rollout: asked %d times", asked)
	}

	// No manager wired: nothing to do.
	none := listener(t, Subscribers(nil, nil, nil, nil, nil, quiet), ConsumerCertificateRollout)
	if err := none.Handle(ctx, nil, eventstream.Frame{Name: "CertificateIssued", Payload: `{"serial":"0a1b"}`}); err != nil {
		t.Fatal(err)
	}
}

type fakeCriteria struct {
	got []string
	err error
}

func (f *fakeCriteria) ReleaseRequestChanged(_ context.Context, id string) error {
	f.got = append(f.got, "request "+id)
	return f.err
}

func (f *fakeCriteria) ToggleChanged(_ context.Context, slug string) error {
	f.got = append(f.got, "toggle "+slug)
	return f.err
}

func TestWhatHeldDeploymentsWaitForIsHandedOn(t *testing.T) {
	ctx := context.Background()
	rec := &fakeCriteria{}
	l := listener(t, Subscribers(nil, nil, nil, nil, rec, quiet), ConsumerAutoResolve)
	frame := func(name, payload string) eventstream.Frame {
		return eventstream.Frame{ID: "e-1", Name: name, Payload: payload}
	}
	for _, f := range []eventstream.Frame{
		frame("ReleaseRequestStateChanged", `{"releaseRequestId":"1","releaseRequestQualifiedId":"qits-rr-7","state":"FINALIZED","previousState":"RELEASED"}`),
		frame("ToggleChanged", `{"slug":"new-ui","version":3,"change":"RULES","changedAt":"2026-12-25T10:00:00Z"}`),
		frame("ToggleChanged", `{"slug":"old-ui","version":null,"change":"DELETED","changedAt":"2026-12-25T10:00:00Z"}`),
		// These name nothing, and must not stop the events behind them.
		frame("ReleaseRequestStateChanged", `{}`),
		frame("ToggleChanged", `{}`),
		frame("ReleaseRequestStateChanged", `no json`),
		frame("ToggleChanged", `no json`),
	} {
		if err := l.Handle(ctx, nil, f); err != nil {
			t.Fatalf("%s: %v", f.Payload, err)
		}
	}
	if !slices.Equal(rec.got, []string{"request qits-rr-7", "toggle new-ui", "toggle old-ui"}) {
		t.Fatalf("handed on %v", rec.got)
	}
	// The database's error is returned, so that the event comes again.
	rec.err = errors.New("the database is away")
	if err := l.Handle(ctx, nil, frame("ToggleChanged", `{"slug":"new-ui"}`)); !errors.Is(err, rec.err) {
		t.Fatal(err)
	}
	none := listener(t, Subscribers(nil, nil, nil, nil, nil, quiet), ConsumerAutoResolve)
	if err := none.Handle(ctx, nil, frame("ToggleChanged", `{"slug":"new-ui"}`)); err != nil {
		t.Fatal(err)
	}
}
