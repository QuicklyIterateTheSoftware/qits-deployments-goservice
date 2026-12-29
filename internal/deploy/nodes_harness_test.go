package deploy

// nodes-control for the scenarios (qits-5343): it keeps requests by id as its contract says, and changes the
// services of the scripted docker itself, so that what the deployer asks docker for stays apart.

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

type nodeService struct {
	name, application string
	last              string // the body of the last definition
	results           []nodescontrol.Result
	ending            bool // it is removed, and no manager has confirmed that
}

type fakeNodes struct {
	*httptest.Server
	docker *fakeDocker

	mu       sync.Mutex
	services map[string]*nodeService
	calls    []string // method and path, of those that ask for a change
	bodies   []nodescontrol.Request
	down     bool
	asked    int  // every call, also those that got no answer
	foreign  int  // so many next calls are answered by something else, with a 404
	allOf    bool // it answers the results of every deployment, whichever was asked for
	// lose answers nothing to the next change, after it was made.
	lose bool
	// outcome is what the next generations end with; healthy by default, "pending" for no end.
	outcome    string
	failed     []nodescontrol.FailedTask
	swarmAway  bool // no manager calls
	keeps      bool // the tasks, whatever is defined
	comparison *nodescontrol.Comparison
	room       *nodescontrol.Room // what a comparison says of it, nil as from before nodes-75
	noCompare  string             // the code that a comparison is refused with
	replaces   []string           // what the comparisons named that goes
	slow       time.Duration      // how long a comparison takes
	compared   int                // how often one was asked for
	noScale    bool               // there is no room for a scale
	full       bool               // nor for a definition
	keys       []string           // the applications that takeovers asked for
	// before and after are called with the number of each call, before it is taken up and before it is answered.
	before, after func(call int)
	beside        []string // the services that were made while their hand-started copy was there
}

func newFakeNodes(t *testing.T, docker *fakeDocker) *fakeNodes {
	n := &fakeNodes{docker: docker, services: map[string]*nodeService{}, outcome: nodescontrol.OutcomeHealthy}
	n.Server = httptest.NewServer(http.HandlerFunc(n.serve))
	t.Cleanup(n.Close)
	return n
}

// secondHome gives the driver nodes-control, as main.go does.
func (h *harness) secondHome() {
	h.t.Helper()
	if h.nodes == nil {
		h.nodes = newFakeNodes(h.t, h.docker)
	}
	loaded, err := homes.Load(h.ctx, h.pool)
	if err != nil {
		h.t.Fatal(err)
	}
	h.driver.UseNodes(&swarm.NodesHome{
		NewToken: h.newToken, NewServices: h.newServices, KeepCopies: []string{resources.PrivatePostgresApp, "nodes-control"},
		Homes: loaded, Client: nodescontrol.New(h.nodes.URL, "", staticTokens{}), Username: "deployer", Password: "pull-secret",
		Pace: swarm.Pace{Poll: time.Millisecond, Patience: 10 * time.Millisecond, Busy: 50 * time.Millisecond, Away: 10 * time.Millisecond,
			Overdue: 100 * time.Millisecond, Removal: 50 * time.Millisecond, LabelsGone: 10 * time.Millisecond, Drained: 10 * time.Millisecond,
			Asked: 200 * time.Millisecond, Compared: 2 * time.Second, Unanswered: time.Hour},
	})
}

func (n *fakeNodes) set(fn func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	fn()
}

func (n *fakeNodes) called() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.calls)
}

func (n *fakeNodes) defined() []nodescontrol.Request {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.bodies)
}

// finish ends the pending generation of a service.
func (n *fakeNodes) finish(id, outcome string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	s := n.services[id]
	s.results[0].Outcome = outcome
	if outcome == nodescontrol.OutcomeHealthy && s.last != "" {
		var req nodescontrol.Request
		_ = json.Unmarshal([]byte(s.last), &req)
		n.apply(id, s, req)
	}
}

// apply is the agent making the service what is defined. The caller holds mu.
func (n *fakeNodes) apply(id string, s *nodeService, req nodescontrol.Request) {
	n.docker.Mu.Lock()
	defer n.docker.Mu.Unlock()
	svc := n.docker.Services[s.name]
	if svc == nil {
		svc = &fakeSvc{Networks: []string{"qits-net"}}
		n.docker.Services[s.name] = svc
	}
	svc.DeploymentID, svc.Replicas, svc.Tasks = req.Deployment, req.Replicas, "Running 1 second ago"
	if !n.keeps {
		svc.Image, svc.TaskDep, svc.UpdateState = req.Image, req.Deployment, "completed"
	}
	svc.Aliases = nil
	for _, network := range req.Networks {
		svc.Aliases = append(svc.Aliases, network.Aliases...)
	}
	svc.Labels = map[string]string{nodescontrol.LabelID: id}
	for k, v := range req.Labels {
		svc.Labels[k] = v
	}
}

func (n *fakeNodes) label(name, id string) {
	n.docker.Mu.Lock()
	defer n.docker.Mu.Unlock()
	if svc := n.docker.Services[name]; svc != nil && id != "" {
		svc.Labels[nodescontrol.LabelID] = id
	} else if svc != nil {
		delete(svc.Labels, nodescontrol.LabelID)
	}
}

func (n *fakeNodes) serve(w http.ResponseWriter, r *http.Request) {
	n.mu.Lock()
	defer n.mu.Unlock()
	refuse := func(status int, code string) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]string{"code": code, "message": "said " + code})
	}
	n.asked++
	if n.before != nil {
		n.before(n.asked)
	}
	if n.after != nil {
		defer n.after(n.asked)
	}
	if n.down {
		refuse(http.StatusServiceUnavailable, "")
		return
	}
	if n.foreign > 0 {
		n.foreign--
		http.NotFound(w, r)
		return
	}
	if r.Header.Get("Authorization") != "Bearer test-token" {
		refuse(http.StatusForbidden, "forbidden")
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, "/nodes/api/services/")
	id, sub, _ := strings.Cut(rest, "/")
	raw := make([]byte, 0)
	if r.Body != nil {
		var body json.RawMessage
		if json.NewDecoder(r.Body).Decode(&body) == nil {
			raw = body
		}
	}
	if rest == "comparison" {
		n.compared++
		if slow := n.slow; slow > 0 {
			n.mu.Unlock()
			select {
			case <-r.Context().Done():
			case <-time.After(slow):
			}
			n.mu.Lock()
		}
		var req nodescontrol.Request
		_ = json.Unmarshal(raw, &req)
		yes, no := true, false
		c := nodescontrol.Comparison{Swarm: req.Swarm, Name: req.Name, Found: &yes, ReplacesTasks: &no,
			Changes: []nodescontrol.Change{{Field: "labels", Name: sp("qits.platform.deployments.spec-hash"), Change: "changed"}}}
		if n.comparison != nil {
			c = *n.comparison
			c.Name = req.Name
		} else if n.docker.Service(req.Name) == nil {
			c.Found, c.Changes = &no, nil
		}
		for id, svc := range n.services {
			if svc.name == req.Name {
				c.Service = &id
			}
		}
		c.Room = n.room
		n.replaces = append(n.replaces, r.URL.Query().Get("replaces"))
		if status := map[string]int{"too-large": 409, "invalid-request": 400, "unknown-swarm": 404, "agent-too-old": 409, "no-answer": 504, "node-away": 503}[n.noCompare]; status != 0 {
			refuse(status, n.noCompare)
			return
		}
		_ = json.NewEncoder(w).Encode(c)
		return
	}
	s := n.services[id]
	if r.Method != http.MethodGet {
		n.calls = append(n.calls, strings.TrimSpace(r.Method+" "+sub))
	}
	answer := func(status int, body any) {
		if n.lose && r.Method != http.MethodGet {
			n.lose = false
			refuse(http.StatusBadGateway, "")
			return
		}
		w.WriteHeader(status)
		if body != nil {
			_ = json.NewEncoder(w).Encode(body)
		}
	}
	show := func() map[string]any {
		out := map[string]any{"id": id, "name": s.name, "state": "running", "wanted": "running", "generation": len(s.results)}
		if s.ending {
			out["state"] = nodescontrol.StateEnding
		}
		if n.swarmAway {
			out["state"] = nodescontrol.StateSwarmAway
		}
		if len(s.results) > 0 {
			out["result"] = s.results[0]
		}
		healthy := 0
		for _, res := range s.results {
			if res.Operation == "deploy" && res.Outcome == "healthy" {
				if healthy++; healthy == 2 {
					out["versionBefore"] = map[string]any{"generation": res.Generation, "deployment": res.Deployment}
				}
			}
		}
		return out
	}
	begin := func(operation, deployment string) {
		res := nodescontrol.Result{Generation: int64(len(s.results) + 1), Operation: operation, Deployment: &deployment, Outcome: n.outcome, Kept: n.keeps}
		if n.outcome == nodescontrol.OutcomeRolledBack || n.outcome == nodescontrol.OutcomeFailed {
			res.FailedTasks, res.Problem, res.Reason = n.failed, sp("the health check said no"), sp("unhealthy")
		}
		s.results = append([]nodescontrol.Result{res}, s.results...)
	}
	var lever struct {
		Deployment, Application string
		Replicas                int
	}
	_ = json.Unmarshal(raw, &lever)
	repeated := s != nil && len(s.results) > 0 && deref(s.results[0].Deployment) == lever.Deployment
	busy := s != nil && len(s.results) > 0 && s.results[0].Outcome == nodescontrol.OutcomePending
	hasName := func(name string) bool {
		for other, svc := range n.services {
			if other != id && svc.name == name {
				return true
			}
		}
		return false
	}
	switch {
	case s != nil && s.ending && r.Method != http.MethodGet && r.Method != http.MethodDelete:
		refuse(http.StatusConflict, nodescontrol.CodeEnded)
	case sub == "replicas" && n.noScale, r.Method == http.MethodPut && sub == "" && n.full:
		refuse(http.StatusConflict, "no-space")
	case sub == "takeover":
		n.keys = append(n.keys, lever.Application)
		if s == nil {
			s = &nodeService{application: lever.Application}
			n.docker.Mu.Lock()
			for name, svc := range n.docker.Services {
				if svc.Labels[domain.LabelApplication] == lever.Application {
					if s.name != "" {
						s.name = ""
						break
					}
					s.name = name
				}
			}
			n.docker.Mu.Unlock()
			if s.name == "" {
				refuse(http.StatusNotFound, "unknown-service")
				return
			}
			n.services[id] = s
			begin(nodescontrol.OperationTakeover, "")
			if n.outcome == nodescontrol.OutcomeHealthy {
				n.label(s.name, id)
			}
		}
		answer(http.StatusCreated, show())
	case s == nil && r.Method == http.MethodPut && sub == "":
		var req nodescontrol.Request
		_ = json.Unmarshal(raw, &req)
		if hasName(req.Name) {
			refuse(http.StatusConflict, "name-taken")
			return
		}
		if n.docker.Service("qits_"+req.Name) != nil {
			n.beside = append(n.beside, req.Name)
		}
		s = &nodeService{name: req.Name}
		n.services[id] = s
		fallthrough
	case r.Method == http.MethodPut && sub == "":
		if string(raw) != s.last {
			if busy {
				refuse(http.StatusConflict, "update-running")
				return
			}
			var req nodescontrol.Request
			_ = json.Unmarshal(raw, &req)
			n.bodies = append(n.bodies, req)
			s.last = string(raw)
			begin(nodescontrol.OperationDeploy, req.Deployment)
			if n.outcome == nodescontrol.OutcomeHealthy {
				n.apply(id, s, req)
			}
		}
		answer(http.StatusOK, show())
	case s == nil:
		refuse(http.StatusNotFound, "unknown-service")
	case r.Method == http.MethodGet && sub == "":
		answer(http.StatusOK, show())
	case sub == "results":
		out := []nodescontrol.Result{}
		for _, res := range s.results {
			if want := r.URL.Query().Get("deployment"); want == "" || n.allOf || want == deref(res.Deployment) {
				out = append(out, res)
			}
		}
		answer(http.StatusOK, out)
	case busy && !repeated && (sub == "restart" || sub == "replicas" || sub == "rollback"):
		refuse(http.StatusConflict, "update-running")
	case sub == "restart", sub == "replicas":
		if !repeated {
			begin(map[string]string{"restart": "restart", "replicas": "scale"}[sub], lever.Deployment)
		}
		if sub == "replicas" {
			n.docker.Mu.Lock()
			if svc := n.docker.Services[s.name]; svc != nil {
				if svc.Replicas, svc.Tasks = lever.Replicas, "Running"; lever.Replicas == 0 {
					svc.Tasks = ""
				}
			}
			n.docker.Mu.Unlock()
		}
		answer(http.StatusOK, show())
	case sub == "rollback":
		begin(nodescontrol.OperationDeploy, lever.Deployment)
		answer(http.StatusOK, show())
	case sub == "handback":
		n.label(s.name, "")
		delete(n.services, id)
		answer(http.StatusAccepted, nil)
	case r.Method == http.MethodDelete:
		n.docker.Mu.Lock()
		delete(n.docker.Services, s.name)
		n.docker.Mu.Unlock()
		delete(n.services, id)
		answer(http.StatusAccepted, nil)
	default:
		refuse(http.StatusNotFound, "unknown-route")
	}
}

// atNodes puts an application that runs version 1.0.0 at home at nodes-control.
func (h *harness) atNodes(app string) (id string) {
	h.t.Helper()
	live := h.atDocker(app)
	id = ids.New().String()
	h.nodes.set(func() {
		h.nodes.services[id] = &nodeService{name: "dev-" + app, application: domain.ApplicationKeyOf(&h.env.ID, app), results: []nodescontrol.Result{
			{Generation: 1, Operation: "deploy", Deployment: &live, Outcome: "healthy"}}}
		h.nodes.label("dev-"+app, id)
	})
	h.home(app, homes.Nodes, id)
	return id
}

func (h *harness) home(app string, state homes.State, id string) {
	h.t.Helper()
	if err := h.driver.Nodes.Homes.Set(h.ctx, homes.Home{Service: "dev-" + app, Application: domain.ApplicationKeyOf(&h.env.ID, app),
		State: state, ID: id, ChangedBy: "test"}); err != nil {
		h.t.Fatal(err)
	}
}

// atDocker has an application live at version 1.0.0, and returns its deployment.
func (h *harness) atDocker(app string) string {
	h.t.Helper()
	live := h.served(app, "1.0.0")
	h.docker.Put("dev-"+app, &fakeSvc{Image: "x/" + app + ":1.0.0", DeploymentID: live.ID, Tasks: "Running", Replicas: 1,
		UpdateState: "completed", StartedAt: "2026-01-01 00:00:00 +0000 UTC", Labels: map[string]string{
			domain.LabelEnvironment: h.env.ID, domain.LabelAppName: app, domain.LabelApplication: domain.ApplicationKeyOf(&h.env.ID, app),
			domain.LabelDeployment: live.ID, domain.LabelExposure: "public"}})
	return live.ID
}

// dockerWrites are the commands that would change a service and name it, whatever they do.
func (h *harness) dockerWrites(service string) []string {
	h.docker.Mu.Lock()
	defer h.docker.Mu.Unlock()
	var out []string
	for _, args := range h.docker.Calls {
		if len(args) < 2 || args[0] != "service" || slices.Contains([]string{"inspect", "ls", "ps", "logs"}, args[1]) {
			continue
		}
		for _, a := range args[2:] {
			if a == service || strings.HasPrefix(a, service+"=") {
				out = append(out, strings.Join(args, " "))
				break
			}
		}
	}
	return out
}
