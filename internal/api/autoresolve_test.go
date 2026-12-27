package api

// What a held deployment waits for (qits-5209), through the doors. The rules are tested in
// internal/deploy; here it is what a caller sends and sees.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

type noToken struct{}

func (noToken) Token(context.Context) (string, error) { return "tok", nil }

// owners are what the criteria are read from: a qits-release and a qits-toggles.
type owners struct {
	mu       sync.Mutex
	releases map[string]string // the state of each release request; "" is an answer of 500
	toggles  map[string]bool
	broken   bool // no toggle can be read
}

func (o *owners) is(request, state string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.releases[request] = state
}

func (o *owners) turns(toggle string, value bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.toggles[toggle] = value
}

func (o *owners) breaks(broken bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.broken = broken
}

func (o *owners) Value(_ context.Context, slug string) (bool, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.broken {
		return false, errors.New("qits-toggles answered 503")
	}
	value, declared := o.toggles[slug]
	if !declared {
		return false, peers.ErrUndeclaredToggle
	}
	return value, nil
}

func (o *owners) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
	o.mu.Lock()
	state, known := o.releases[id]
	o.mu.Unlock()
	switch {
	case !known:
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"code":"NO_SUCH_RELEASE_REQUEST","message":"none"}`)
	case state == "":
		w.WriteHeader(http.StatusInternalServerError)
	default:
		repository, _, _ := strings.Cut(id, "-rr-")
		_, _ = fmt.Fprintf(w, `{"request":{"qualifiedId":%q,"state":%q,"projectSlug":"qits","repoName":%q,"sources":[{"name":"main"}]}}`, id, state, repository)
	}
}

// waiting is the REST surface with a deployer that can deploy, and those two owners.
type waiting struct {
	*harness
	*owners
	t      *testing.T
	envID  string
	queued chan string // the applications of the DeploymentQueued events
}

func newWaiting(t *testing.T) *waiting {
	t.Helper()
	t.Setenv("QITS_EVENTSTREAM_ENABLED", "true") // an agent's container may switch the bus off
	pool := migratedPool(t)
	w := &waiting{
		harness: newHarness(t, pool, nil, true), t: t, envID: ids.New().String(), queued: make(chan string, 16),
		owners: &owners{releases: map[string]string{}, toggles: map[string]bool{}},
	}
	serve := func(h http.Handler) string {
		srv := httptest.NewServer(h)
		t.Cleanup(srv.Close)
		return srv.URL
	}
	events := serve(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		var e struct{ Name, Payload string }
		var p struct{ ApplicationName string }
		if json.NewDecoder(r.Body).Decode(&e) == nil && e.Name == "DeploymentQueued" && json.Unmarshal([]byte(e.Payload), &p) == nil {
			w.queued <- p.ApplicationName
		}
		rw.WriteHeader(http.StatusCreated)
	}))
	githost := serve(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, ".config/qits/deployments.yml") {
			rw.WriteHeader(http.StatusNotFound)
			return
		}
		rw.Header().Set("Git-Commit-Sha", strings.Repeat("0f", 20))
		_, _ = io.WriteString(rw, "routes: /x\n")
	}))
	stream, err := eventstream.New(eventstream.Options{
		EventsURL: events, Tokens: noToken{}, DB: pool, Publisher: "qits-deployments-goservice", PublishTimeout: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	quiet, announcer := slog.New(slog.DiscardHandler), bus.NewAnnouncer(stream)
	driver := swarm.NewDriver(swarm.DefaultConfig(), swarmtest.New())
	w.h.Deploy = deploy.NewEngine(&deploy.Engine{
		Pool: pool, Driver: driver, Topology: &topology.Service{Pool: pool, Driver: driver, Announcer: announcer},
		Settings: &settings.Service{Pool: pool}, GitHost: &peers.GitHostClient{BaseURL: githost, Tokens: noToken{}},
		Release: &peers.ReleaseClient{BaseURL: serve(w.owners) + "/release/api", Tokens: noToken{}}, Toggles: w.owners,
		Announcer: announcer, PlatformDomain: "example.test", Log: quiet,
	})
	if _, err := store.New(pool).InsertEnvironment(t.Context(), store.InsertEnvironmentParams{
		ID: w.envID, Name: "dev", Network: "qits-env-dev", Designated: true, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	return w
}

// held is the path of a deployment of app that is held, and that the release request own released.
func (w *waiting) held(app, version, own string) string {
	w.t.Helper()
	id, project := ids.New().String(), "qits"
	if _, err := store.New(w.pool).InsertDeploymentRequest(w.t.Context(), store.InsertDeploymentRequestParams{
		ID: id, ApplicationName: app, Version: version, EnvironmentID: &w.envID, RepoID: &app, RepoName: &app, ProjectID: &project,
		QualityGate: "UNMET", CreatedAt: time.Now(), DeployHold: true, ReleaseRequestQualifiedID: &own,
	}); err != nil {
		w.t.Fatal(err)
	}
	return "/deployments/api/deployment-requests/" + id
}

type shownRequest struct {
	DeploymentRequest struct {
		QualityGate, GateDetail string
		ApprovedBy              *string
		AutoResolve             *struct {
			ReleaseRequest, Follows, Toggle, Detail, EndedAt *string
			Value                                            *bool
			State, SetBy, SetAt                              string
			ReleaseRequestProjectSlug                        *string
		}
	}
	Deployment *struct{ Status string }
}

func (w *waiting) ask(method, path, body string, want int) shownRequest {
	w.t.Helper()
	var raw []byte
	if body != "" {
		raw = []byte(body)
	}
	rec := call(w.t, w.mux, method, path, raw, nil)
	if rec.Code != want {
		w.t.Fatalf("%s %s %s = %d %s, want %d", method, path, body, rec.Code, rec.Body, want)
	}
	return decode[shownRequest](w.t, rec)
}

// event gives the listener an event as the stream does.
func (w *waiting) event(name, payload string) {
	w.t.Helper()
	for _, l := range bus.Subscribers(nil, nil, nil, nil, w.h.Deploy.AutoResolve, slog.New(slog.DiscardHandler)) {
		if l.ConsumerID == bus.ConsumerAutoResolve {
			if err := l.Handle(w.t.Context(), nil, eventstream.Frame{ID: ids.New().String(), Name: name, Payload: payload}); err != nil {
				w.t.Fatal(err)
			}
			return
		}
	}
	w.t.Fatal("there is no such listener")
}

func text(s *string) string {
	if s == nil {
		return "<null>"
	}
	return *s
}

func TestAHeldDeploymentIsSetToWaitAndStartsWithTheEvent(t *testing.T) {
	for _, c := range []struct {
		name, body, event, payload string
		before, meet               func(*waiting)
		by, detail, project        string
	}{
		{
			"a release request", `{"releaseRequest":"qits-ci-rr-141"}`,
			"ReleaseRequestStateChanged", `{"releaseRequestQualifiedId":"qits-ci-rr-141","state":"FINALIZED"}`,
			func(w *waiting) { w.is("qits-ci-rr-141", "READY") }, func(w *waiting) { w.is("qits-ci-rr-141", "FINALIZED") },
			"auto-resolve (release request qits-ci-rr-141)", "started by itself: release request qits-ci-rr-141 is FINALIZED", "qits",
		},
		{
			"a toggle", `{"toggle":"new-ui","value":true}`,
			"ToggleChanged", `{"slug":"new-ui","change":"RULES","version":2}`,
			func(w *waiting) { w.turns("new-ui", false) }, func(w *waiting) { w.turns("new-ui", true) },
			"auto-resolve (toggle new-ui is true)", "started by itself: toggle new-ui is true", "<null>",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWaiting(t)
			w.mux, _ = w.h.RouteSet()
			ctx, stop := context.WithCancel(context.Background())
			w.h.Deploy.Run(ctx)
			defer func() {
				stop()
				w.h.Deploy.WaitStopped(time.Minute)
			}()
			started := make(chan struct{}) // the keeper may start deployments once the startup job is over
			w.h.Deploy.Enqueue(func(context.Context) { close(started) })
			<-started

			path := w.held("qits-web", "2026.1201.120000", "qits-web-rr-9")
			if r := w.ask("GET", path, "", 200); r.DeploymentRequest.AutoResolve != nil {
				t.Fatalf("%+v before anything was set", r.DeploymentRequest.AutoResolve)
			}
			c.before(w)
			r := w.ask("PUT", path+"/auto-resolve", c.body, 200)
			if a := r.DeploymentRequest.AutoResolve; a == nil || a.State != "WAITING" || a.SetBy != "an operator" || a.EndedAt != nil || text(a.ReleaseRequestProjectSlug) != c.project || r.Deployment != nil || r.DeploymentRequest.QualityGate != "UNMET" {
				t.Fatalf("after the set: %+v %+v", r, a)
			}

			c.meet(w)
			w.event(c.event, c.payload)
			select {
			case app := <-w.queued:
				if app != "qits-web" {
					t.Fatalf("%s was queued", app)
				}
			case <-time.After(time.Minute):
				t.Fatal("nothing was queued")
			}
			r = w.ask("GET", path, "", 200)
			d := r.DeploymentRequest
			if text(d.ApprovedBy) != c.by || d.GateDetail != c.detail || d.QualityGate != "MET" || r.Deployment == nil {
				t.Errorf("started: %s, %q, %s, %+v", text(d.ApprovedBy), d.GateDetail, d.QualityGate, r.Deployment)
			}
			if a := d.AutoResolve; a == nil || a.State != "MET" || a.EndedAt == nil || a.Detail != nil {
				t.Errorf("the criterion: %+v", a)
			}
		})
	}
}

func TestWhatWaitsForAToggleIsShownAndClaimedUntilItIsTakenBack(t *testing.T) {
	w := newWaiting(t)
	w.mux, _ = w.h.RouteSet()
	path := w.held("qits-web", "2026.1201.120000", "qits-web-rr-9")
	claims := func() string {
		rec := call(t, w.mux, "GET", "/deployments/api/claims/toggles", nil, nil)
		if rec.Code != 200 {
			t.Fatalf("%d %s", rec.Code, rec.Body)
		}
		return strings.TrimSpace(rec.Body.String())
	}
	w.turns("new-ui", true)
	a := w.ask("PUT", path+"/auto-resolve", `{"toggle":"new-ui","value":false}`, 200).DeploymentRequest.AutoResolve
	if a == nil || text(a.Toggle) != "new-ui" || a.Value == nil || *a.Value || a.ReleaseRequest != nil || a.Follows != nil {
		t.Fatalf("%+v", a)
	}
	rec := call(t, w.mux, "GET", "/deployments/api/deployment-requests?environmentId=dev", nil, nil)
	if !strings.Contains(rec.Body.String(), `"toggle":"new-ui","value":false,"state":"WAITING"`) {
		t.Errorf("the list shows %s", rec.Body)
	}
	if got, want := claims(), `{"claims":[{"slug":"new-ui","value":false,"applicationName":"qits-web","version":"2026.1201.120000","environmentName":"dev"}]}`; got != want {
		t.Errorf("claims %s, want %s", got, want)
	}
	for range 2 { // the second time there is nothing to take back
		if r := w.ask("DELETE", path+"/auto-resolve", "", 200); r.DeploymentRequest.AutoResolve != nil || r.DeploymentRequest.QualityGate != "UNMET" {
			t.Errorf("after it was taken back: %+v", r.DeploymentRequest)
		}
	}
	if got := claims(); got != `{"claims":[]}` {
		t.Errorf("claims %s, want none", got)
	}

	// Starting by hand works whatever it waits for.
	w.ask("PUT", path+"/auto-resolve", `{"toggle":"new-ui","value":false}`, 200)
	r := w.ask("POST", path+"/approve", "", 200).DeploymentRequest
	if text(r.ApprovedBy) != "an operator" || r.AutoResolve == nil || r.AutoResolve.State != "NOT_USED" {
		t.Errorf("started by hand: %s, %+v", text(r.ApprovedBy), r.AutoResolve)
	}
}

func TestEveryHeldDeploymentIsListedWithWhatItWaitsFor(t *testing.T) {
	w := newWaiting(t)
	w.mux, _ = w.h.RouteSet()
	w.turns("new-ui", true)
	waits, approved := w.held("qits-web", "2026.1201.120000", "qits-web-rr-9"), w.held("qits-ci", "2026.1201.120000", "qits-ci-rr-3")
	w.ask("PUT", waits+"/auto-resolve", `{"toggle":"new-ui","value":false}`, 200)
	w.ask("POST", approved+"/approve", "", 200)
	const list = "/deployments/api/deployment-requests"
	for query, want := range map[string]int{"held=true": 1, "held=TRUE": 1, "held=true&projectId=qits": 1, "held=true&projectId=other": 0, "held=true&environmentId=dev": 1,
		"environmentId=dev": 2, "held=false&environmentId=dev": 2, "held=maybe&environmentId=dev": 2} {
		rec := call(t, w.mux, "GET", list+"?"+query, nil, nil)
		body := rec.Body.String()
		if rec.Code != 200 || strings.Count(body, `"applicationName"`) != want || want > 0 && !strings.Contains(body, `"toggle":"new-ui","value":false,"state":"WAITING"`) {
			t.Errorf("%s: %d %s, want %d requests", query, rec.Code, body, want)
		}
	}
	for _, query := range []string{"", "held=false", "held=maybe", "applicationName=qits-web"} {
		if rec := call(t, w.mux, "GET", list+"?"+query, nil, nil); rec.Code != 400 || !strings.Contains(message(t, rec), "held=true") {
			t.Errorf("%q: %d %s, want a refusal that names held", query, rec.Code, rec.Body)
		}
	}
}

func TestWhatTheAutoResolveDoorsRefuse(t *testing.T) {
	w := newWaiting(t)
	w.mux, _ = w.h.RouteSet()
	w.is("qits-ci-rr-141", "READY")
	w.is("qits-ci-rr-7", "WITHDRAWN")
	w.is("qits-ci-rr-8", "OBSOLETE")
	w.is("qits-ci-rr-9", "")
	w.is("qits-web-rr-9", "RELEASED")
	w.is("qits-api-rr-3", "RELEASED")
	w.turns("new-ui", false)
	held := w.held("qits-web", "2026.1201.120000", "qits-web-rr-9")
	other := w.held("qits-api", "2026.1201.130000", "qits-api-rr-3")
	w.ask("PUT", other+"/auto-resolve", `{"releaseRequest":"qits-web-rr-9"}`, 200)
	settled := w.held("qits-done", "2026.1201.120000", "qits-done-rr-1")
	w.ask("POST", settled+"/decline", "", 200)
	old := w.held("qits-old", "2026.1201.120000", "qits-old-rr-1")
	w.held("qits-old", "2026.1202.120000", "qits-old-rr-2")
	const none, toggle = "/deployments/api/deployment-requests/nope", `{"toggle":"new-ui","value":true}`

	for _, c := range []struct {
		method, path, body string
		want               int
		says               string
	}{
		{"PUT", held, `{}`, 400, "either a release request or a toggle"},
		{"PUT", held, `null`, 400, "either a release request or a toggle"},
		{"PUT", held, `{"releaseRequest":"qits-ci-rr-141","toggle":"new-ui","value":true}`, 400, "either a release request or a toggle"},
		{"PUT", held, `{"toggle":"new-ui"}`, 400, "true or false"},
		{"PUT", held, `{"toggle":"new-ui","value":"yes"}`, 400, "invalid JSON body"},
		{"PUT", held, `{"releaseRequest":"qits-ci-rr-141","value":true}`, 400, "only a toggle has a value"},
		{"PUT", held, `{"releaseRequest":"141"}`, 400, "Invalid release request id"},
		{"PUT", held, `{"toggle":"New UI","value":true}`, 400, "Invalid toggle slug"},
		{"PUT", held, `{"releaseRequest":"qits-ci-rr-999"}`, 400, "knows no release request qits-ci-rr-999"},
		{"PUT", held, `{"toggle":"no-such-toggle","value":true}`, 400, "No toggle no-such-toggle is declared"},
		{"PUT", none, toggle, 404, "No deployment request nope"},
		{"PUT", settled, toggle, 409, ""},
		{"PUT", old, toggle, 409, "no longer the newest release"},
		{"PUT", held, `{"releaseRequest":"qits-web-rr-9"}`, 409, "is the release request of this deployment"},
		{"PUT", held, `{"releaseRequest":"qits-api-rr-3"}`, 409, "qits-api-rr-3 waits for this deployment"},
		{"PUT", held, `{"releaseRequest":"qits-ci-rr-7"}`, 409, "was withdrawn"},
		{"PUT", held, `{"releaseRequest":"qits-ci-rr-8"}`, 409, "is obsolete"},
		{"PUT", held, `{"releaseRequest":"qits-ci-rr-9"}`, 503, "nothing was changed"},
		{"DELETE", none, "", 404, "No deployment request nope"},
		{"DELETE", settled, "", 409, ""},
	} {
		var body []byte
		if c.body != "" {
			body = []byte(c.body)
		}
		rec := call(t, w.mux, c.method, c.path+"/auto-resolve", body, nil)
		if says := message(t, rec); rec.Code != c.want || says == "" || !strings.Contains(says, c.says) {
			t.Errorf("%s %s = %d %q, want %d %q", c.method, c.body, rec.Code, says, c.want, c.says)
		}
	}
	w.breaks(true)
	rec := call(t, w.mux, "PUT", held+"/auto-resolve", []byte(toggle), nil)
	if rec.Code != 503 || !strings.Contains(message(t, rec), "nothing was changed") {
		t.Errorf("without qits-toggles: %d %s", rec.Code, rec.Body)
	}
	if r := w.ask("GET", held, "", 200); r.DeploymentRequest.AutoResolve != nil {
		t.Errorf("a refusal left %+v", r.DeploymentRequest.AutoResolve)
	}
	w.ask("DELETE", old+"/auto-resolve", "", 200) // also when a newer release has taken its place
}
