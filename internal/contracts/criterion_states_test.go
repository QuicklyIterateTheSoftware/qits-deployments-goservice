package contracts_test

// The states of a held deployment that waits for something (qits-5209). The web app, the qits CLI and
// qits-toggles build on their recordings.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// criteriaOwners stand in for qits-release and qits-toggles.
type criteriaOwners struct {
	url string

	mu sync.Mutex
	// requests are the states of the release requests. Each read takes the next one, and the last one
	// stays. A state that starts with "OBSOLETE " names the successor.
	requests map[string][]string
	toggles  map[string]bool
}

// unreadable is a release request that qits-release cannot read.
const unreadable = "503"

func newCriteriaOwners(t testing.TB) *criteriaOwners {
	o := &criteriaOwners{requests: map[string][]string{}, toggles: map[string]bool{}}
	srv := httptest.NewServer(o)
	t.Cleanup(srv.Close)
	o.url = srv.URL
	return o
}

func (o *criteriaOwners) client() *peers.ReleaseClient {
	return &peers.ReleaseClient{BaseURL: o.url + "/release/api", Tokens: staticToken("tok")}
}

func (o *criteriaOwners) Value(_ context.Context, slug string) (bool, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	value, declared := o.toggles[slug]
	if !declared {
		return false, peers.ErrUndeclaredToggle
	}
	return value, nil
}

func (o *criteriaOwners) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
	o.mu.Lock()
	states := o.requests[id]
	if len(states) > 1 {
		o.requests[id] = states[1:]
	}
	o.mu.Unlock()
	switch {
	case len(states) == 0:
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"message":"No release request ` + id + `.","code":"NO_SUCH_RELEASE_REQUEST"}`))
	case states[0] == unreadable:
		w.WriteHeader(http.StatusServiceUnavailable)
	default:
		state, successor, _ := strings.Cut(states[0], " ")
		project, repository := "qits", "qits-projects-goservice"
		if id == foreignRequest {
			project, repository = "shop", "shop-web"
		}
		_, _ = w.Write([]byte(`{"request":{"qualifiedId":"` + id + `","state":"` + state + `","supersededByQualifiedId":"` + successor +
			`","projectSlug":"` + project + `","repoName":"` + repository + `","sources":[{"name":"main"}]}}`))
	}
}

const (
	ownRequest   = "qlana-rr-141" // released the held deployment
	otherRequest = "qprgs-rr-203" // what it waits for
	successor    = "qprgs-rr-207" // took the place of that one
	awaited      = "new-ui"       // or this toggle

	foreignRequest = "shop-web-rr-12" // or this release request of another project
)

// seedCriterionState sets a state up, or reports that it is none of these. What the deployment waits
// for is set as a caller sets it, so the recorded texts are the service's own.
func seedCriterionState(t testing.TB, b *stateBackend, state string) (map[string]string, bool) {
	ctx := context.Background()
	q, now := store.New(b.pool), time.Now().UTC().Truncate(time.Millisecond)
	fatal := func(err error) {
		if err != nil {
			t.Fatal(err)
		}
	}
	str := func(s string) *string { return &s }
	yes := true
	forRequest, forToggle := deploy.AutoResolveCriterion{ReleaseRequest: otherRequest}, deploy.AutoResolveCriterion{Toggle: awaited, Value: &yes}

	var envID string
	held := func(app, own string) string {
		id := ids.New().String()
		_, err := q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
			ID: id, ApplicationName: app, Version: "2026.1224.101500", EnvironmentID: &envID,
			PackageName: str("qits/" + app), Priority: str("MEDIUM"),
			RepoID: str(ids.New().String()), RepoName: &app, ProjectID: str("qits"), QualityGate: "UNMET",
			GateDetail: str("held for manual deployment on " + own), CreatedAt: now, DeployHold: true, ReleaseRequestQualifiedID: &own,
		})
		fatal(err)
		return id
	}
	// seed holds a deployment, lets it wait for c, unless that is nil, and answers its params.
	seed := func(c *deploy.AutoResolveCriterion, requestStates ...string) map[string]string {
		envID = ids.New().String()
		_, err := q.InsertEnvironment(ctx, store.InsertEnvironmentParams{ID: envID, Name: "dev", Network: "qits-env-dev", Designated: true, CreatedAt: now})
		fatal(err)
		_, err = q.UpsertProject(ctx, store.UpsertProjectParams{Slug: "qits", ProjectID: "qits", Present: true, EventID: ids.New().String(), OccurredAt: now})
		fatal(err)
		b.blobs[".config/qits/deployments.yml"] = "routes: /\n"
		b.owners.requests[otherRequest], b.owners.toggles[awaited] = requestStates, false
		id := held("qits-landing-app", ownRequest)
		if c != nil {
			_, err := b.engine.AutoResolve.Set(ctx, id, *c, "an-operator")
			fatal(err)
		}
		return map[string]string{"id": id, "projectSlug": "qits"}
	}

	switch state {
	case "a held deployment request that can wait for a release request":
		return seed(nil, "READY"), true
	case "a held deployment request that can wait for a toggle":
		return seed(nil), true
	case "a held deployment request that waits for a release request":
		return seed(&forRequest, "READY"), true
	case "a held deployment request asked for with every held one":
		seed(&forRequest, "READY")
		return map[string]string{}, true
	case "no deployment is held for manual deployment": // the only one was held, and started
		seed(&forRequest, "FINALIZED")
		return map[string]string{}, true
	case "a held deployment request that waits for a release request of another project":
		b.owners.requests[foreignRequest] = []string{"READY"}
		return seed(&deploy.AutoResolveCriterion{ReleaseRequest: foreignRequest}), true
	case "a held deployment request that waits for a toggle":
		return seed(&forToggle), true
	case "a held deployment request that waits for a successor":
		b.owners.requests[successor] = []string{"READY"}
		return seed(&forRequest, "OBSOLETE "+successor), true
	case "a held deployment request whose criterion could not be read":
		return seed(&forRequest, "READY", unreadable), true
	case "a held deployment request whose criterion can no longer be met":
		return seed(&forRequest, "READY", "WITHDRAWN"), true
	case "a deployment request started by its criterion":
		return seed(&forRequest, "FINALIZED"), true
	case "a held deployment request whose own release request is asked for":
		b.owners.requests[ownRequest] = []string{"RELEASED"}
		return seed(nil), true
	case "a held deployment request that another one waits for":
		b.owners.requests[ownRequest] = []string{"RELEASED"}
		params := seed(nil, "RELEASED")
		_, err := b.engine.AutoResolve.Set(ctx, held("qits-projects-goservice", otherRequest), deploy.AutoResolveCriterion{ReleaseRequest: ownRequest}, "an-operator")
		fatal(err)
		return params, true
	case "a held deployment request and a release request nobody knows":
		return seed(nil), true
	case "a toggle a held deployment waits for":
		seed(&forToggle)
		return map[string]string{}, true
	case "no held deployment waits for a toggle":
		seed(nil)
		return map[string]string{}, true
	}
	return nil, false
}
