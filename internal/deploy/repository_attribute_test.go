package deploy

import (
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// The repository a deployment was released from reaches its container as the qits.repository.id
// resource attribute (qits-5088).

func otelAttributesOf(t *testing.T, env []string) string {
	t.Helper()
	for _, kv := range env {
		if v, ok := strings.CutPrefix(kv, "OTEL_RESOURCE_ATTRIBUTES="); ok {
			return v
		}
	}
	t.Fatalf("no OTEL_RESOURCE_ATTRIBUTES in %q", env)
	return ""
}

func TestADeploymentStatesTheRepositoryItWasReleasedFrom(t *testing.T) {
	h := newHarness(t)
	s := h.e.specToDeploy(h.ctx, "qits-x", h.env, domain.Project{}, spec.Defaults(), "", "abc", "repo-qits-x")
	if s.RepositoryID != "repo-qits-x" {
		t.Fatalf("repository %q", s.RepositoryID)
	}
	if got := otelAttributesOf(t, h.driver.StagedEnvVars(s, false)); !strings.HasSuffix(got, ",qits.repository.id=repo-qits-x") {
		t.Errorf("resource attributes %q", got)
	}
	s = h.e.specToDeploy(h.ctx, "qits-x", h.env, domain.Project{}, spec.Defaults(), "", "abc", "")
	if got := otelAttributesOf(t, h.driver.StagedEnvVars(s, false)); strings.Contains(got, "qits.repository.id") {
		t.Errorf("an unknown repository is left out: %q", got)
	}
}

func TestTheStagedEnvironmentStatesTheReleasesRepository(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "")
	row := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1.0.0", container: "dev-qits-x"})
	h.seedRequest(reqSeed{app: "qits-x", version: "1.0.0", repo: "repo-qits-x", settled: true, depID: row.ID})
	staged, _, err := h.e.StagedEnvironment(h.ctx, "qits-x", h.env, &row)
	if err != nil {
		t.Fatal(err)
	}
	if got := otelAttributesOf(t, staged); !strings.HasSuffix(got, ",qits.repository.id=repo-qits-x") {
		t.Errorf("resource attributes %q", got)
	}
}

func TestAnAdoptedRowKeepsItsRequestsRepository(t *testing.T) {
	h := newHarness(t)
	row := h.seedDeployment(depSeed{app: "qits-x", status: "STARTING", version: "1.0.0", container: "dev-qits-x"})
	h.seedRequest(reqSeed{app: "qits-x", version: "1.0.0", repo: "repo-qits-x", settled: true, depID: row.ID})
	if got := h.e.rowSpec(h.ctx, row).spec.RepositoryID; got != "repo-qits-x" {
		t.Errorf("repository %q", got)
	}
	orphan := h.seedDeployment(depSeed{app: "qits-y", status: "STARTING", version: "1.0.0", container: "dev-qits-y"})
	if got := h.e.rowSpec(h.ctx, orphan).spec.RepositoryID; got != "" {
		t.Errorf("a row without a request states no repository: %q", got)
	}
}

func TestARestoreStatesThePreviousDeploymentsRepository(t *testing.T) {
	h := newHarness(t)
	failed := swarm.ServiceSpec{ServiceName: "dev-qits-x", ApplicationName: "qits-x", EnvironmentName: h.env.Name, RepositoryID: "repo-failed",
		ImageRef: "registry.qits.wohlben.eu/qits/qits-x:1.0.1"}
	previous := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "1.0.0", container: "dev-qits-x"})
	h.seedRequest(reqSeed{app: "qits-x", version: "1.0.0", repo: "repo-previous", settled: true, depID: previous.ID})
	if got := h.e.restoredSpec(h.ctx, h.env, failed, resolverRestore{previous: &previous}).RepositoryID; got != "repo-previous" {
		t.Errorf("repository %q", got)
	}
	unrecorded := h.seedDeployment(depSeed{app: "qits-x", status: "ACTIVE", version: "0.9.0", container: "dev-qits-x"})
	declared := spec.Defaults()
	got := h.e.restoredSpec(h.ctx, h.env, failed, resolverRestore{previous: &unrecorded, declared: &declared})
	if got.RepositoryID != "repo-failed" {
		t.Errorf("without a request on record the failed deployment's repository is kept: %q", got.RepositoryID)
	}
}
