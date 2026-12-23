package bus

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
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

func TestSubscribersAreTheFourDurableConsumers(t *testing.T) {
	ls := Subscribers(nil, nil, nil, nil) // nil logger defaults
	if len(ls) != 4 {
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
	if ConsumerSoftwareReleased != "pd-software-released" || ConsumerRepositoryRenamed != "pd-repository-rename" || ConsumerCertificateRollout != "pd-certificate-rollout" {
		t.Fatal("consumer ids are storage and must not drift")
	}
}

// Ported from PdBusReleaseIntakeTest.onlyDockerArtifactsAreEvenLookedAt.
func TestOnlyDockerReleasesAreSelected(t *testing.T) {
	l := listener(t, Subscribers(nil, nil, nil, quiet), ConsumerSoftwareReleased)
	frame := func(payload string) eventstream.Frame {
		return eventstream.Frame{ID: "e-1", Name: "SoftwareRelease", Payload: payload}
	}
	for _, docker := range []string{"docker", "DOCKER", " Docker "} {
		if !l.Selects(frame(`{"repoId":"r","version":"1","packageType":"` + docker + `","packageName":"qits/app"}`)) {
			t.Fatalf("%q is selected", docker)
		}
	}
	for _, other := range []string{"maven", "npm", "docs", ""} {
		if l.Selects(frame(`{"repoId":"r","version":"1","packageType":"` + other + `","packageName":"qits/app"}`)) {
			t.Fatalf("%q is not selected", other)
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
	l := listener(t, Subscribers(nil, rec, nil, quiet), ConsumerSoftwareReleased)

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
	l := listener(t, Subscribers(nil, rec, nil, quiet), ConsumerSoftwareReleased)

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
	none := listener(t, Subscribers(nil, nil, nil, quiet), ConsumerSoftwareReleased)
	if err := none.Handle(ctx, nil, eventstream.Frame{ID: "e-4", Payload: `{"packageType":"docker"}`}); err != nil {
		t.Fatal(err)
	}
}

// --- RepositoryRenamed (ported from PdRepositoryRenameTest) ------------------------------------

func openPool(t *testing.T) *db.Pool {
	t.Helper()
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := db.Migrate(ctx, pool, migrations.FS, db.MigrateOptions{}); err != nil {
		t.Fatal(err)
	}
	return pool
}

type owedRow struct {
	repoID    *string
	projectID *string
	repoName  *string
	settledAt *time.Time
}

func owe(t *testing.T, pool *db.Pool, repoID string, projectID *string, repoName string) string {
	t.Helper()
	id := ids.New().String()
	_, err := store.New(pool).UpsertOwedRelease(context.Background(), store.UpsertOwedReleaseParams{
		ID: id, EventID: ids.New().String(), ApplicationName: "app", Version: "1",
		RepoID: &repoID, ProjectID: projectID, RepoName: &repoName, AcceptedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func rowOf(t *testing.T, pool *db.Pool, id string) owedRow {
	t.Helper()
	var r owedRow
	if err := pool.QueryRow(context.Background(),
		`SELECT repo_id, project_id, repo_name, settled_at FROM pd_owed_release WHERE id = $1`, id,
	).Scan(&r.repoID, &r.projectID, &r.repoName, &r.settledAt); err != nil {
		t.Fatal(err)
	}
	return r
}

func renamed(projectID, repoID, oldName, newName string) eventstream.Frame {
	return eventstream.Frame{ID: ids.New().String(), Name: "RepositoryRenamed", Payload: `{"projectId":"` + projectID +
		`","repositoryId":"` + repoID + `","oldName":"` + oldName + `","newName":"` + newName + `"}`}
}

func TestAnOwedReleaseOfARenamedRepositoryAddressesTheNewName(t *testing.T) {
	pool := openPool(t)
	l := listener(t, Subscribers(pool, nil, nil, quiet), ConsumerRepositoryRenamed)
	repoID := ids.New().String()
	id := owe(t, pool, repoID, s("qits"), "rename-plain-old")

	if err := l.Handle(context.Background(), nil, renamed("qits", repoID, "rename-plain-old", " rename-plain-new ")); err != nil {
		t.Fatal(err)
	}
	r := rowOf(t, pool, id)
	if *r.repoName != "rename-plain-new" || *r.repoID != repoID {
		t.Fatalf("row: name %q id %q", *r.repoName, *r.repoID)
	}
}

func TestARenameFillsANullProjectAndLeavesADifferentOne(t *testing.T) {
	pool := openPool(t)
	l := listener(t, Subscribers(pool, nil, nil, quiet), ConsumerRepositoryRenamed)
	repoID := ids.New().String()
	half := owe(t, pool, repoID, nil, "rename-project-old")
	other := owe(t, pool, repoID, s("elsewhere"), "rename-project-old")

	if err := l.Handle(context.Background(), nil, renamed("qits", repoID, "rename-project-old", "rename-project-new")); err != nil {
		t.Fatal(err)
	}
	if r := rowOf(t, pool, half); r.projectID == nil || *r.projectID != "qits" || *r.repoName != "rename-project-new" {
		t.Fatalf("a null project is the one thing filled in: %+v", r)
	}
	if r := rowOf(t, pool, other); *r.projectID != "elsewhere" || *r.repoName != "rename-project-new" {
		t.Fatalf("a rename is not a move: %+v", r)
	}
}

func TestASettledRowIsRenamedToo(t *testing.T) {
	pool := openPool(t)
	ctx := context.Background()
	l := listener(t, Subscribers(pool, nil, nil, quiet), ConsumerRepositoryRenamed)
	repoID := ids.New().String()
	settled := owe(t, pool, repoID, s("qits"), "rename-settled-old")
	if _, err := pool.Exec(ctx, `UPDATE pd_owed_release SET settled_at = now(), outcome = 'EXHAUSTED' WHERE id = $1`, settled); err != nil {
		t.Fatal(err)
	}
	stillOwed := owe(t, pool, repoID, s("qits"), "rename-settled-old")

	if err := l.Handle(ctx, nil, renamed("qits", repoID, "rename-settled-old", "rename-settled-new")); err != nil {
		t.Fatal(err)
	}
	r := rowOf(t, pool, settled)
	if *r.repoName != "rename-settled-new" || r.settledAt == nil {
		t.Fatalf("renamed, not resurrected: %+v", r)
	}
	if r := rowOf(t, pool, stillOwed); *r.repoName != "rename-settled-new" {
		t.Fatalf("owed row: %+v", r)
	}
}

func TestARenameOfAnotherRepositoryTouchesNoRows(t *testing.T) {
	pool := openPool(t)
	l := listener(t, Subscribers(pool, nil, nil, quiet), ConsumerRepositoryRenamed)
	bystander := owe(t, pool, ids.New().String(), s("qits"), "rename-bystander-name")

	if err := l.Handle(context.Background(), nil, renamed("qits", ids.New().String(), "x", "y")); err != nil {
		t.Fatal(err)
	}
	if r := rowOf(t, pool, bystander); *r.repoName != "rename-bystander-name" || *r.projectID != "qits" {
		t.Fatalf("bystander touched: %+v", r)
	}
}

func TestAnUnreadableOrIncompleteRenameIsSettledAndWritesNothing(t *testing.T) {
	pool := openPool(t)
	ctx := context.Background()
	l := listener(t, Subscribers(pool, nil, nil, quiet), ConsumerRepositoryRenamed)
	repoID := ids.New().String()
	id := owe(t, pool, repoID, s("qits"), "rename-poison-old")

	frames := []eventstream.Frame{
		{ID: "poison", Payload: "not json"},
		{ID: "no-repo", Payload: `{"projectId":"qits","newName":"rename-poison-new"}`},
		{ID: "no-name", Payload: `{"projectId":"qits","repositoryId":"` + repoID + `"}`},
		{ID: "blank-name", Payload: `{"projectId":"qits","repositoryId":"` + repoID + `","newName":"  "}`},
	}
	for _, f := range frames {
		if err := l.Handle(ctx, nil, f); err != nil {
			t.Fatalf("%s: must be settled, got %v", f.ID, err)
		}
	}
	if r := rowOf(t, pool, id); *r.repoName != "rename-poison-old" {
		t.Fatalf("nothing is written: %+v", r)
	}
}

// --- CertificateIssued / CertificateExpiring routing --------------------------------------------

type countingRunner struct {
	mu    sync.Mutex
	calls [][]string
}

func (r *countingRunner) Run(_ context.Context, _ []string, _ string, _ string, args ...string) (swarm.CmdResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, slices.Clone(args))
	// Refuse the listing: the rollout stops right after asking, which is all routing needs.
	return swarm.CmdResult{ExitCode: 1}, nil
}

func (r *countingRunner) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

func TestCertificateEventsAreRoutedByName(t *testing.T) {
	ctx := context.Background()
	runner := &countingRunner{}
	mgr := &certs.Manager{
		Driver:        swarm.NewDriver(swarm.Config{}, runner),
		QueueRedeploy: func(context.Context, string, string, string) error { return nil },
		Log:           quiet,
	}
	l := listener(t, Subscribers(nil, nil, mgr, quiet), ConsumerCertificateRollout)

	// Issued: a real serial reaches the rollout, which lists the swarm services.
	if err := l.Handle(ctx, nil, eventstream.Frame{Name: "CertificateIssued", Payload: `{"kind":"public","serial":"0a1b"}`}); err != nil {
		t.Fatal(err)
	}
	if runner.count() != 1 || strings.Join(runner.calls[0], " ") != "service ls -q" {
		t.Fatalf("issued: runner calls = %v", runner.calls)
	}

	// Expiring, with the expiring serial being the current one: OnExpiring stops before the
	// rollout. Misrouted to OnIssued, the same payload would list services again.
	if err := l.Handle(ctx, nil, eventstream.Frame{Name: "CertificateExpiring", Payload: `{"serial":"0a1b","currentSerial":"0a1b"}`}); err != nil {
		t.Fatal(err)
	}
	if runner.count() != 1 {
		t.Fatalf("expiring with current serial must not roll out: %v", runner.calls)
	}
	// Expiring with a newer current serial does reach the rollout.
	if err := l.Handle(ctx, nil, eventstream.Frame{Name: "CertificateExpiring", Payload: `{"serial":"0a1b","currentSerial":"0c2d"}`}); err != nil {
		t.Fatal(err)
	}
	if runner.count() != 2 {
		t.Fatalf("expiring: runner calls = %v", runner.calls)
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
	if runner.count() != 2 {
		t.Fatalf("no further rollout: %v", runner.calls)
	}

	// No manager wired: nothing to do.
	none := listener(t, Subscribers(nil, nil, nil, quiet), ConsumerCertificateRollout)
	if err := none.Handle(ctx, nil, eventstream.Frame{Name: "CertificateIssued", Payload: `{"serial":"0a1b"}`}); err != nil {
		t.Fatal(err)
	}
}
