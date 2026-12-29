package bus

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-eventstream-golib"
)

// The Announcer is exercised through a real eventstream.Bus whose qits-events is an httptest
// server: what is asserted is the envelope that reaches the wire, so a fake at the seam would only
// assert this test's own model of the library.

type staticTokens struct{}

func (staticTokens) Token(context.Context) (string, error) { return "a-machine-token", nil }

// noDB is the bus's outbox store. Every publish in these tests is delivered inline, so the outbox
// is never touched; if it were, the test fails loudly rather than reaching a database.
type noDB struct{}

var errNoDB = errors.New("the outbox was touched")

func (noDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, errNoDB
}
func (noDB) Query(context.Context, string, ...any) (pgx.Rows, error) { return nil, errNoDB }
func (noDB) QueryRow(context.Context, string, ...any) pgx.Row        { return errRow{} }
func (noDB) Begin(context.Context) (pgx.Tx, error)                   { return nil, errNoDB }

type errRow struct{}

func (errRow) Scan(...any) error { return errNoDB }

type wireEnvelope struct {
	Name       string `json:"name"`
	OccurredAt string `json:"occurredAt"`
	Payload    string `json:"payload"`
	Keep       string `json:"keep"`
}

type eventsStub struct {
	mu        sync.Mutex
	envelopes []wireEnvelope
	auth      []string
	paths     []string
}

func (s *eventsStub) handle(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	var env wireEnvelope
	_ = json.Unmarshal(raw, &env)
	s.mu.Lock()
	s.envelopes = append(s.envelopes, env)
	s.auth = append(s.auth, r.Header.Get("Authorization"))
	s.paths = append(s.paths, r.Method+" "+r.URL.Path)
	s.mu.Unlock()
	w.WriteHeader(http.StatusCreated)
}

func (s *eventsStub) only(t *testing.T) wireEnvelope {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.envelopes) != 1 {
		t.Fatalf("published %d events, want 1", len(s.envelopes))
	}
	return s.envelopes[0]
}

func (s *eventsStub) reset() {
	s.mu.Lock()
	s.envelopes, s.auth, s.paths = nil, nil, nil
	s.mu.Unlock()
}

func newAnnouncer(t *testing.T, prefix func(context.Context) string) (*Announcer, *eventsStub) {
	t.Helper()
	stub := &eventsStub{}
	srv := httptest.NewServer(http.HandlerFunc(stub.handle))
	t.Cleanup(srv.Close)
	b, err := eventstream.New(eventstream.Options{
		EventsURL:      srv.URL,
		Tokens:         staticTokens{},
		DB:             noDB{},
		Publisher:      "qits-deployments",
		Environment:    "dev",
		NamePrefix:     prefix,
		PublishTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	return NewAnnouncer(b), stub
}

const (
	version = "2026.812.90042"
	envID   = "9c1a5f2e-0d3b-4f77-9a11-6d5e2c0b7a44"
)

var (
	sha      = strings.Repeat("a", 40)
	queued   = time.Date(2026, 8, 12, 9, 0, 0, 0, time.UTC)
	started  = time.Date(2026, 8, 12, 9, 0, 1, 0, time.UTC)
	finished = time.Date(2026, 8, 12, 9, 0, 42, 0, time.UTC)
)

func s(v string) *string { return &v }

func aQueued() domain.DeploymentQueuedEvent {
	return domain.DeploymentQueuedEvent{
		ApplicationName: "qits-gateway", CommitSha: s(sha), DeploymentID: "d-1",
		EnvironmentID: s("env-1"), EnvironmentName: s("dev"), QueuedAt: queued, RunID: s("run-1"), Version: version,
	}
}

func aStarted() domain.DeploymentStartedEvent {
	return domain.DeploymentStartedEvent{
		ApplicationName: "qits-gateway", CommitSha: s(sha), DeploymentID: "d-1",
		EnvironmentID: s("env-1"), EnvironmentName: s("dev"), StartedAt: started, RunID: s("run-1"), Version: version,
	}
}

func anActive() domain.DeploymentActiveEvent {
	return domain.DeploymentActiveEvent{
		ApplicationName: "qits-gateway", CommitSha: s(sha), ContainerName: "qits-pd-dev-qits-gateway-d1",
		DeploymentID: "d-1", Endpoints: []domain.DeploymentEndpointEvent{}, EnvironmentID: s("env-1"),
		EnvironmentName: s("dev"), Exposure: "public", FinishedAt: finished,
		Navigation: []domain.NavigationEntryEvent{}, RunID: s("run-1"), Version: s(version),
	}
}

func aFailed() domain.DeploymentFailedEvent {
	return domain.DeploymentFailedEvent{
		ApplicationName: "qits-gateway", CommitSha: s(sha), DeploymentID: s("d-1"), Detail: s("container exited 1"),
		EnvironmentID: s("env-1"), EnvironmentName: s("dev"), FinishedAt: finished, RunID: s("run-1"),
		Status: "FAILED", Version: version,
	}
}

func aSkipped() domain.DeploymentSkippedEvent {
	return domain.DeploymentSkippedEvent{
		ApplicationName: "qits-gateway", CommitSha: s(sha), DeploymentID: "d-1", Detail: "nobody asked for it",
		EnvironmentID: s("env-1"), EnvironmentName: s("dev"), FinishedAt: finished, RunID: s("run-1"), Version: version,
	}
}

func aDeclined() domain.DeploymentRequestDeclinedEvent {
	return domain.DeploymentRequestDeclinedEvent{
		AppName: "qits-gateway", DeclinedAt: time.Date(2026, 8, 12, 10, 0, 0, 0, time.UTC), DeclinedBy: s("alice"),
		DeploymentRequestID: "r-1", Environment: "dev", Note: s("wrong change"),
		ReleaseRequestQualifiedID: "qits-gateway-rr-7", Version: version,
	}
}

func aRollback() domain.ApplicationRollbackRequestedEvent {
	return domain.ApplicationRollbackRequestedEvent{
		ApplicationName: "qits-gateway", DeploymentID: "d-1", EnvironmentID: "env-1", EnvironmentName: "dev",
		FromVersion: version, Reason: "the new one 500s", RequestedAt: time.Date(2026, 8, 12, 11, 0, 0, 0, time.UTC),
		RequestedBy: s("alice"), ToVersion: "2026.811.90000",
	}
}

// Ported from EnvironmentEventsTest: the three lifecycle events on the wire.
func TestEnvironmentEventsOnTheWire(t *testing.T) {
	ctx := context.Background()
	a, stub := newAnnouncer(t, nil)

	if err := a.EnvironmentCreated(ctx, domain.EnvironmentCreatedEvent{
		CreatedAt: time.Date(2026, 9, 26, 8, 0, 0, 0, time.UTC), EnvironmentID: envID, EnvironmentName: "preprod",
	}); err != nil {
		t.Fatal(err)
	}
	env := stub.only(t)
	if env.Name != "EnvironmentCreated" {
		t.Fatalf("name = %q", env.Name)
	}
	want := `{"createdAt":"2026-09-26T08:00:00Z","designated":false,"environmentId":"` + envID + `","environmentName":"preprod"}`
	if env.Payload != want {
		t.Fatalf("payload\n got %s\nwant %s", env.Payload, want)
	}
	stub.mu.Lock()
	if stub.auth[0] != "Bearer a-machine-token" || !strings.HasPrefix(stub.paths[0], "PUT /events/api/events/") {
		t.Fatalf("request = %v %v", stub.paths, stub.auth)
	}
	stub.mu.Unlock()

	// A rename is the same id carrying a different name, and no previousName.
	stub.reset()
	if err := a.EnvironmentChanged(ctx, domain.EnvironmentChangedEvent{
		ChangedAt: time.Date(2026, 9, 26, 9, 30, 0, 0, time.UTC), Designated: true, EnvironmentID: envID, EnvironmentName: "staging",
	}); err != nil {
		t.Fatal(err)
	}
	env = stub.only(t)
	want = `{"changedAt":"2026-09-26T09:30:00Z","designated":true,"environmentId":"` + envID + `","environmentName":"staging"}`
	if env.Name != "EnvironmentChanged" || env.Payload != want {
		t.Fatalf("changed: %+v", env)
	}

	// The deletion names the tier without a designation field.
	stub.reset()
	if err := a.EnvironmentDeleted(ctx, domain.EnvironmentDeletedEvent{
		DeletedAt: time.Date(2026, 9, 26, 17, 5, 0, 0, time.UTC), EnvironmentID: envID, EnvironmentName: "staging",
	}); err != nil {
		t.Fatal(err)
	}
	env = stub.only(t)
	want = `{"deletedAt":"2026-09-26T17:05:00Z","environmentId":"` + envID + `","environmentName":"staging"}`
	if env.Name != "EnvironmentDeleted" || env.Payload != want {
		t.Fatalf("deleted: %+v", env)
	}
	if strings.Contains(env.Payload, "designated") || strings.Contains(env.Payload, "eventId") {
		t.Fatalf("payload leaks fields: %s", env.Payload)
	}
}

// Ported from DeployEventsTest: the exact payloads of the deployment lifecycle.
func TestDeploymentEventPayloadShapes(t *testing.T) {
	ctx := context.Background()
	a, stub := newAnnouncer(t, nil)

	cases := []struct {
		name    string
		publish func() error
		want    string
	}{
		{"DeploymentQueued", func() error { return a.DeploymentQueued(ctx, aQueued()) },
			`{"applicationName":"qits-gateway","commitSha":"` + sha + `","deploymentId":"d-1","environmentId":"env-1",` +
				`"environmentName":"dev","queuedAt":"2026-08-12T09:00:00Z","runId":"run-1","version":"` + version + `"}`},
		{"DeploymentStarted", func() error { return a.DeploymentStarted(ctx, aStarted()) },
			`{"applicationName":"qits-gateway","commitSha":"` + sha + `","deploymentId":"d-1","environmentId":"env-1",` +
				`"environmentName":"dev","runId":"run-1","startedAt":"2026-08-12T09:00:01Z","version":"` + version + `"}`},
		{"DeploymentFailed", func() error { return a.DeploymentFailed(ctx, aFailed()) },
			`{"applicationName":"qits-gateway","commitSha":"` + sha + `","deploymentId":"d-1","detail":"container exited 1",` +
				`"environmentId":"env-1","environmentName":"dev","finishedAt":"2026-08-12T09:00:42Z","runId":"run-1",` +
				`"status":"FAILED","version":"` + version + `"}`},
		{"DeploymentSkipped", func() error { return a.DeploymentSkipped(ctx, aSkipped()) },
			`{"applicationName":"qits-gateway","commitSha":"` + sha + `","deploymentId":"d-1","detail":"nobody asked for it",` +
				`"environmentId":"env-1","environmentName":"dev","finishedAt":"2026-08-12T09:00:42Z","runId":"run-1",` +
				`"version":"` + version + `"}`},
		{"DeploymentRequestDeclined", func() error { return a.DeploymentRequestDeclined(ctx, aDeclined()) },
			`{"appName":"qits-gateway","declinedAt":"2026-08-12T10:00:00Z","declinedBy":"alice","deploymentRequestId":"r-1",` +
				`"environment":"dev","note":"wrong change","releaseRequestQualifiedId":"qits-gateway-rr-7","version":"` + version + `"}`},
		{"ApplicationRollbackRequested", func() error { return a.ApplicationRollbackRequested(ctx, aRollback()) },
			`{"applicationName":"qits-gateway","deploymentId":"d-1","environmentId":"env-1","environmentName":"dev",` +
				`"fromVersion":"` + version + `","reason":"the new one 500s","requestedAt":"2026-08-12T11:00:00Z",` +
				`"requestedBy":"alice","toVersion":"2026.811.90000"}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			stub.reset()
			if err := c.publish(); err != nil {
				t.Fatal(err)
			}
			env := stub.only(t)
			if env.Name != c.name {
				t.Fatalf("name = %q", env.Name)
			}
			if env.Payload != c.want {
				t.Fatalf("payload\n got %s\nwant %s", env.Payload, c.want)
			}
		})
	}
}

func TestActiveEventCarriesTheResolvedEndpointSnapshot(t *testing.T) {
	ctx := context.Background()
	a, stub := newAnnouncer(t, nil)

	ev := anActive()
	ev.ApplicationName = "qits-refinement"
	ev.ContainerName = "dev-qits-refinement"
	ev.BrowserHost = s("refinement")
	ev.ApiDocsPath = s("/refinement/q/swagger-ui")
	ev.Navigation = []domain.NavigationEntryEvent{
		{Slot: "services.details", Label: "Refinement", Position: 3},
		{Slot: "platform", Label: "Refinement", Position: 1, Subpath: s("/board")},
	}
	ev.Endpoints = []domain.DeploymentEndpointEvent{
		{Path: "/refinement", UpstreamHost: "dev-qits-refinement", UpstreamPort: 8080},
		{Path: "/refinement/api", UpstreamHost: "dev-qits-refinement", UpstreamPort: 8080},
	}
	if err := a.DeploymentActive(ctx, ev); err != nil {
		t.Fatal(err)
	}
	env := stub.only(t)
	if env.Name != "DeploymentActive" {
		t.Fatalf("name = %q", env.Name)
	}
	p := env.Payload
	for _, want := range []string{
		`"path":"/refinement"`, `"upstreamHost":"dev-qits-refinement"`, `"upstreamPort":8080`,
		`"browserHost":"refinement"`, `"apiDocsPath":"/refinement/q/swagger-ui"`,
		// An entry with no subpath spells exactly what it always did.
		`{"label":"Refinement","position":3,"slot":"services.details"}`,
		`{"label":"Refinement","position":1,"slot":"platform","subpath":"/board"}`,
		`"exposure":"public"`,
	} {
		if !strings.Contains(p, want) {
			t.Fatalf("payload lacks %s: %s", want, p)
		}
	}
	var back domain.DeploymentActiveEvent
	if err := json.Unmarshal([]byte(p), &back); err != nil {
		t.Fatal(err)
	}
	if len(back.Endpoints) != 2 || len(back.Navigation) != 2 || *back.BrowserHost != "refinement" {
		t.Fatalf("round trip: %+v", back)
	}
}

func TestOptionalFieldsAreOmittedNotNulled(t *testing.T) {
	ctx := context.Background()
	a, stub := newAnnouncer(t, nil)

	// No tier, no host, no routes: the tier is omitted, the snapshot is an explicit empty list.
	active := anActive()
	active.EnvironmentID, active.EnvironmentName, active.CommitSha = nil, nil, nil
	if err := a.DeploymentActive(ctx, active); err != nil {
		t.Fatal(err)
	}
	p := stub.only(t).Payload
	for _, absent := range []string{"environmentId", "environmentName", "null", "browserHost", "commitSha", "projectId", "ingress", "publicName", "variant"} {
		if strings.Contains(p, absent) {
			t.Fatalf("payload carries %s: %s", absent, p)
		}
	}
	for _, present := range []string{`"endpoints":[]`, `"navigation":[]`, `"version":"` + version + `"`, `"containerName":"qits-pd-dev-qits-gateway-d1"`} {
		if !strings.Contains(p, present) {
			t.Fatalf("payload lacks %s: %s", present, p)
		}
	}

	// A failure with no detail and no run omits both.
	stub.reset()
	failed := aFailed()
	failed.Detail, failed.RunID, failed.Status = nil, nil, "IMAGE_MISSING"
	if err := a.DeploymentFailed(ctx, failed); err != nil {
		t.Fatal(err)
	}
	p = stub.only(t).Payload
	if strings.Contains(p, "detail") || strings.Contains(p, "runId") || !strings.Contains(p, `"status":"IMAGE_MISSING"`) {
		t.Fatalf("failed payload: %s", p)
	}

	// A decline with no note, a rollback by nobody named.
	stub.reset()
	declined := aDeclined()
	declined.Note = nil
	if err := a.DeploymentRequestDeclined(ctx, declined); err != nil {
		t.Fatal(err)
	}
	if p = stub.only(t).Payload; strings.Contains(p, "note") {
		t.Fatalf("declined payload: %s", p)
	}
	stub.reset()
	rollback := aRollback()
	rollback.RequestedBy = nil
	if err := a.ApplicationRollbackRequested(ctx, rollback); err != nil {
		t.Fatal(err)
	}
	if p = stub.only(t).Payload; strings.Contains(p, "requestedBy") {
		t.Fatalf("rollback payload: %s", p)
	}
}

// Ported from DeployEventsTest: every deployment event carries its project under projectId.
func TestEveryDeploymentEventCarriesItsProject(t *testing.T) {
	ctx := context.Background()
	a, stub := newAnnouncer(t, nil)
	q, st, ac, f, sk, d, r := aQueued(), aStarted(), anActive(), aFailed(), aSkipped(), aDeclined(), aRollback()
	q.ProjectID, st.ProjectID, ac.ProjectID, f.ProjectID, sk.ProjectID, d.ProjectID, r.ProjectID = s("qits"), s("qits"), s("qits"), s("qits"), s("qits"), s("qits"), s("qits")
	for _, publish := range []func() error{
		func() error { return a.DeploymentQueued(ctx, q) },
		func() error { return a.DeploymentStarted(ctx, st) },
		func() error { return a.DeploymentActive(ctx, ac) },
		func() error { return a.DeploymentFailed(ctx, f) },
		func() error { return a.DeploymentSkipped(ctx, sk) },
		func() error { return a.DeploymentRequestDeclined(ctx, d) },
		func() error { return a.ApplicationRollbackRequested(ctx, r) },
	} {
		stub.reset()
		if err := publish(); err != nil {
			t.Fatal(err)
		}
		env := stub.only(t)
		if !strings.Contains(strings.ToLower(env.Payload), `"projectid":"qits"`) {
			t.Fatalf("%s lacks projectId: %s", env.Name, env.Payload)
		}
	}
}

// Every exported method, a new one too, publishes a name that has a retention, and keeps holds no
// other name.
func TestEveryEventDeclaresItsKeep(t *testing.T) {
	a, stub := newAnnouncer(t, nil)
	methods := reflect.ValueOf(a)
	published := map[string]bool{}
	for i := range methods.NumMethod() {
		method := methods.Method(i)
		stub.reset()
		out := method.Call([]reflect.Value{reflect.ValueOf(context.Background()), reflect.Zero(method.Type().In(1))})
		if err, _ := out[0].Interface().(error); err != nil {
			t.Fatalf("%s: %v", methods.Type().Method(i).Name, err)
		}
		env := stub.only(t)
		want := "30d"
		if env.Name == "DeploymentActive" {
			want = "forever"
		}
		if env.Keep != want {
			t.Errorf("%s: keep = %q, want %q", env.Name, env.Keep, want)
		}
		published[env.Name] = true
	}
	if len(published) != len(keeps) {
		t.Errorf("%d names published, %d in keeps", len(published), len(keeps))
	}
	if err := a.publish(context.Background(), "X", nil); err == nil {
		t.Error("an event without a retention was published")
	}
}

func TestANilBusPublishesNothing(t *testing.T) {
	ctx := context.Background()
	for _, a := range []*Announcer{NewAnnouncer(nil), nil} {
		for _, err := range everyMethod(ctx, a) {
			if err != nil {
				t.Fatalf("a nil bus is a no-op, got %v", err)
			}
		}
	}
}

func TestEveryMethodReturnsThePublishError(t *testing.T) {
	ctx := context.Background()
	// A prefix the library refuses: Publish fails before anything is sent or stored.
	a, stub := newAnnouncer(t, func(context.Context) string { return "1-not-a-prefix" })
	errs := everyMethod(ctx, a)
	if len(errs) != 10 {
		t.Fatalf("methods = %d", len(errs))
	}
	for i, err := range errs {
		if err == nil || !strings.Contains(err.Error(), "eventstream") {
			t.Fatalf("method %d: want the publish error, got %v", i, err)
		}
	}
	stub.mu.Lock()
	defer stub.mu.Unlock()
	if len(stub.envelopes) != 0 {
		t.Fatalf("a refused publish sent %d events", len(stub.envelopes))
	}
}

func everyMethod(ctx context.Context, a *Announcer) []error {
	return []error{
		a.EnvironmentCreated(ctx, domain.EnvironmentCreatedEvent{EnvironmentID: envID, EnvironmentName: "dev"}),
		a.EnvironmentChanged(ctx, domain.EnvironmentChangedEvent{EnvironmentID: envID, EnvironmentName: "dev"}),
		a.EnvironmentDeleted(ctx, domain.EnvironmentDeletedEvent{EnvironmentID: envID, EnvironmentName: "dev"}),
		a.DeploymentQueued(ctx, aQueued()),
		a.DeploymentStarted(ctx, aStarted()),
		a.DeploymentActive(ctx, anActive()),
		a.DeploymentFailed(ctx, aFailed()),
		a.DeploymentSkipped(ctx, aSkipped()),
		a.DeploymentRequestDeclined(ctx, aDeclined()),
		a.ApplicationRollbackRequested(ctx, aRollback()),
	}
}

// A verdict that a restart sends again must be the same event to qits-events (qits-5758).
func TestAVerdictGoesOutUnderItsOwnIDAndTime(t *testing.T) {
	ctx := context.Background()
	a, stub := newAnnouncer(t, nil)
	const id = "0198c0de-0000-7000-8000-000000000001"
	at := time.Date(2026, 8, 12, 9, 0, 42, 123456000, time.UTC)
	active, failed, skipped := anActive(), aFailed(), aSkipped()
	active.EventID, active.OccurredAt = id, at
	failed.EventID, failed.OccurredAt = id, at
	skipped.EventID, skipped.OccurredAt = id, at
	for name, publish := range map[string]func() error{
		"active":  func() error { return a.DeploymentActive(ctx, active) },
		"failed":  func() error { return a.DeploymentFailed(ctx, failed) },
		"skipped": func() error { return a.DeploymentSkipped(ctx, skipped) },
	} {
		stub.reset()
		if err := publish(); err != nil {
			t.Fatal(err)
		}
		env := stub.only(t)
		if env.OccurredAt != "2026-08-12T09:00:42.123456Z" || !strings.HasSuffix(stub.paths[0], "/"+id) {
			t.Fatalf("%s: %s at %s", name, stub.paths[0], env.OccurredAt)
		}
		if strings.Contains(strings.ToLower(env.Payload), "eventid") || strings.Contains(strings.ToLower(env.Payload), "occurredat") {
			t.Fatalf("%s: the payload has them too: %s", name, env.Payload)
		}
	}
}
