package deploy

// qits-5347: port 443 moves from one stop-first application to another, and back by two rollbacks.

import (
	"net/http"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

const (
	stopFirst  = "update_order: stop-first\npublish_mode: host\n"
	aHas443    = stopFirst + "publishes: 443:8443\n"
	bHas8443   = stopFirst + "publishes: 8443:8443\n"
	bHasBoth   = stopFirst + "publishes: 443:8444, 8443:8443\n"
	port443A   = "443:8443/tcp/host"
	port443B   = "443:8444/tcp/host"
	port8443   = "8443:8443/tcp/host"
	portOfBoth = "publishes a port that another service has: 443/tcp is already published by "
)

func (h *harness) rollsBack(app, version string) {
	h.t.Helper()
	if _, err := h.e.Rollback(h.ctx, h.appID(app), &RollbackRequest{Version: version, Reason: "the switch failed", AcceptDowntime: bp(true)}, "desk"); err != nil {
		h.t.Fatal(err)
	}
	h.drain()
}

// blocked wants the newest deployment of app failed for port 443, and nothing applied for it.
func (h *harness) blocked(app string) {
	h.t.Helper()
	d := h.deployments(app)[0]
	if d.Status != "FAILED" || !strings.Contains(deref(d.Detail), portOfBoth) || !strings.Contains(deref(d.Detail), "nothing was changed") {
		h.t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	if got := h.applied("dev-" + app); len(got) != 0 {
		h.t.Fatalf("%v", got)
	}
}

func TestAPortMovesToAnotherApplicationAndBackByTwoRollbacks(t *testing.T) {
	h := newHarness(t)
	h.ships("a", "1.0.0", "proj-1", aHas443, "")
	h.ships("b", "2.0.0", "proj-1", bHas8443, "")
	h.wantHas("a 443/tcp, b 8443/tcp")

	h.docker.ResetCalls()
	h.ships("b", "2.0.1", "proj-1", bHasBoth, "") // too early
	h.blocked("b")
	h.wantPorts("dev-b", port8443)

	h.ships("a", "1.0.1", "proj-1", stopFirst, "")
	h.wantPorts("dev-a")
	h.ships("b", "2.0.2", "proj-1", bHasBoth, "")
	h.wantActive("b", "")
	h.wantPorts("dev-b", port443B, port8443)
	h.wantHas("b 443/tcp, b 8443/tcp")

	h.docker.ResetCalls()
	h.rollsBack("a", "1.0.0") // too early
	h.blocked("a")
	h.wantPorts("dev-a")

	h.rollsBack("b", "2.0.0")
	h.wantActive("b", "")
	h.wantPorts("dev-b", port8443)
	h.wantHas("b 8443/tcp")
	h.rollsBack("a", "1.0.0")
	h.wantActive("a", "")
	h.wantPorts("dev-a", port443A)
	h.wantHas("a 443/tcp, b 8443/tcp")
	if n := len(h.docker.CallsLike("service", "create")) + len(h.docker.CallsLike("service", "rm")); n != 0 {
		t.Fatalf("a service was created again: %d", n)
	}
}

// The same with the ingress itself, whose shape and certificate are checked too.
func TestTheIngressTakesPort443AndGivesItBack(t *testing.T) {
	both := strings.Replace(ingressFile, "8443:8443", "443:8444, 8443:8443", 1)
	h := newIngressHarness(t)
	ships := func(version, file string) {
		h.spec(version, file)
		h.announce(rel{app: ingressApp, version: version, project: "public", repoName: "public-ingress-goservice"})
	}
	h.ships("a", "0.0.1", "proj-1", aHas443, "")
	h.runsIngress("1.0.0")
	h.docker.ResetCalls()
	ships("1.0.1", both)
	h.blocked(ingressApp)
	h.ships("a", "0.0.2", "proj-1", stopFirst, "")
	ships("1.0.2", both)
	h.ingressIsActive()
	h.wantPorts(ingressService, port443B, port8443)
	argv := strings.Join(h.applied(ingressService)[0], " ")
	mustContain(t, argv, "--publish-add published=443,target=8444,protocol=tcp,mode=host")
	mustContain(t, argv, "--health-cmd curl -fsS http://localhost:8080/q/health/ready || exit 1 ")
	if strings.Contains(argv, "--publish-rm") {
		t.Fatalf("8443 is touched: %s", argv)
	}
	h.wantHas("public-ingress 443/tcp, public-ingress 8443/tcp")
	h.rollsBack(ingressApp, "1.0.0")
	h.ingressIsActive()
	h.wantPorts(ingressService, port8443)
	h.rollsBack("a", "0.0.1")
	h.wantHas("a 443/tcp, public-ingress 8443/tcp")
}

func TestAStopFirstRollbackNeedsTheDowntimeAccepted(t *testing.T) {
	h := newHarness(t)
	h.ships("a", "1.0.0", "proj-1", aHas443, "")
	h.ships("a", "1.0.1", "proj-1", aHas443, "")
	for _, accept := range []*bool{nil, bp(false)} {
		_, err := h.e.Rollback(h.ctx, h.appID("a"), &RollbackRequest{Version: "1.0.0", Reason: "r", AcceptDowntime: accept}, "desk")
		if statusOf(t, err) != http.StatusConflict {
			t.Fatal(err)
		}
		mustContain(t, err.Error(), "is stop-first at 1.0.0")
		mustContain(t, err.Error(), "acceptDowntime: true in the request allows it")
	}
	h.rollsBack("a", "1.0.0")
	h.wantActive("a", "")
	ev := h.events.named("ApplicationRollbackRequested")
	if len(ev) != 1 || ev[0].Payload["reason"] != "the switch failed (downtime accepted)" {
		t.Fatalf("%+v", ev)
	}
}

func TestTheDeployerIsNeverRolledBack(t *testing.T) {
	const live = "qits-deployments-goservice"
	for _, c := range []struct {
		name, app, self, started string // self "" is a docker that does not answer
		status                   int
	}{
		{"the live name", live, "dev-" + live, live, http.StatusConflict},
		{"the old name while docker is silent", "qits-deployments", "", live, http.StatusConflict},
		{"a later name, by docker", "qits-deployer", "dev-qits-deployer", "", http.StatusConflict},
		{"a name nobody can tell while docker is silent", "qits-deployer", "", "", http.StatusBadGateway},
	} {
		for _, accept := range []*bool{nil, bp(true)} {
			if accept == nil && c.status == http.StatusBadGateway {
				continue // refused as stop-first
			}
			t.Run(c.name, func(t *testing.T) {
				h := newHarness(t)
				t.Setenv(domain.EnvApplication, c.started)
				old := h.served(c.app, "1.0.0")
				if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET status = 'DECOMMISSIONED' WHERE id = $1", old.ID); err != nil {
					t.Fatal(err)
				}
				h.served(c.app, "1.0.1")
				h.spec("1.0.0", stopFirst)
				h.docker.Self = c.self
				_, err := h.e.Rollback(h.ctx, h.appID(c.app), &RollbackRequest{Version: "1.0.0", Reason: "r", AcceptDowntime: accept}, "desk")
				if got := statusOf(t, err); got != c.status || len(h.e.workCh) != 0 {
					t.Fatalf("%d %v, queued %d", got, err, len(h.e.workCh))
				}
				mustContain(t, err.Error(), "this deployer")
			})
		}
	}
}
