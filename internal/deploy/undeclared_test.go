package deploy

// A deployment that no longer declares a resource loses its keys on the update, and an idp client
// it no longer declares is retired once the deployment is live, never before (qits-5000).

import (
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

const undeclaredVer = "1.1.0"

// envRemovals are the idp client's keys that the updates of svc do not state.
func (h *renameHarness) envRemovals(svc string) []string {
	var out []string
	for _, c := range h.docker.CallsLike("service", "update") {
		if c[len(c)-1] == svc {
			handed := strings.Join(argsAfter(c, "--env"), "\n")
			for _, k := range []string{"QITS_RESOURCE_IDP_CLIENT_ID", "QITS_RESOURCE_IDP_CLIENT_SECRET", "QITS_RESOURCE_IDP_URL"} {
				if !strings.Contains(handed, k+"=") {
					out = append(out, k)
				}
			}
		}
	}
	return out
}

func TestAnIdpClientTheDeploymentNoLongerDeclaresLeavesTheServiceAndTheIdpOnceLive(t *testing.T) {
	h := newRenameHarness(t)
	h.deployPredecessor(idpOnly + "routes: /old\n")
	if h.claim(oldApp, "idp") == nil {
		t.Fatal("the idp client was provisioned")
	}
	h.docker.ResetCalls()

	h.spec(undeclaredVer, "routes: /old\n")
	h.announce(rel{app: oldApp, version: undeclaredVer})
	if d := h.deployments(oldApp)[0]; d.Status != "ACTIVE" {
		t.Fatalf("deployment %+v", d)
	}
	rm := h.envRemovals(oldSvc)
	for _, k := range []string{"QITS_RESOURCE_IDP_CLIENT_ID", "QITS_RESOURCE_IDP_CLIENT_SECRET", "QITS_RESOURCE_IDP_URL"} {
		if !slices.Contains(rm, k) {
			t.Errorf("%s stays on the service: without %q", k, rm)
		}
	}
	if got := h.idp.deletes(); !slices.Equal(got, []string{oldSvc}) {
		t.Fatalf("idp deletes %v", got)
	}
	if h.claim(oldApp, "idp") != nil {
		t.Fatal("the claim goes with the client")
	}
	if logs := h.logs.String(); !strings.Contains(logs, "retired the idp client the deployment no longer declares") ||
		strings.Contains(logs, "the-client-secret") {
		t.Fatalf("logs:\n%s", logs)
	}
}

func TestADeclaredIdpClientStays(t *testing.T) {
	h := newRenameHarness(t)
	h.deployPredecessor(idpOnly)
	h.spec(undeclaredVer, idpOnly+"routes: /old\n")
	h.announce(rel{app: oldApp, version: undeclaredVer})
	if d := h.deployments(oldApp)[0]; d.Status != "ACTIVE" {
		t.Fatalf("deployment %+v", d)
	}
	if got := h.idp.deletes(); len(got) != 0 || h.claim(oldApp, "idp") == nil {
		t.Fatalf("a declared client is kept: deletes %v", got)
	}
	if rm := h.envRemovals(oldSvc); slices.ContainsFunc(rm, func(k string) bool { return strings.HasPrefix(k, "QITS_RESOURCE_IDP_") }) {
		t.Fatalf("a declared client's keys stay: without %q", rm)
	}
}

func TestAFailedDeploymentKeepsTheClientThePreviousVersionUses(t *testing.T) {
	h := newRenameHarness(t)
	h.deployPredecessor(idpOnly)
	h.failConvergence(oldSvc, nil)
	h.spec(undeclaredVer, "routes: /old\n")
	h.announce(rel{app: oldApp, version: undeclaredVer})
	if d := h.deployments(oldApp)[0]; d.Status == "ACTIVE" {
		t.Fatalf("deployment %+v", d)
	}
	if got := h.idp.deletes(); len(got) != 0 || h.claim(oldApp, "idp") == nil {
		t.Fatalf("a rollback must still find its client: deletes %v", got)
	}
}

func TestOnlyAnIdpClientResourceCountsAsDeclaringOne(t *testing.T) {
	if declaresIdpClient(nil) || declaresIdpClient([]resources.Resolved{{Type: spec.ResourcePostgres, Name: "db"}}) {
		t.Fatal("no idp client declared")
	}
	if !declaresIdpClient([]resources.Resolved{{Type: spec.ResourcePostgres, Name: "db"}, {Type: spec.ResourceIdpClient, Name: "idp"}}) {
		t.Fatal("an idp client declared")
	}
}
