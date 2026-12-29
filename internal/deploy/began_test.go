package deploy

import (
	"net/http"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
)

const withData = "routes: /a\nvolumes: private:data:/data\nupdate_order: stop-first\n"

// withoutStored is what a deployer before qits-5906 left: nothing stored.
func (h *harness) withoutStored() {
	h.t.Helper()
	if _, err := h.pool.Exec(h.ctx, "DELETE FROM pd_prepared_spec"); err != nil {
		h.t.Fatal(err)
	}
}

// answers are what the git host may say about the file in the middle of a deployment.
var answers = map[string]func(h *harness, version string){
	"no file": func(h *harness, v string) {
		h.git.forget(v, specPath)
		h.git.atCommit("sha-"+v, specPath, http.StatusNotFound, "")
	},
	"an empty body": func(h *harness, v string) {
		h.git.answer(v, specPath, http.StatusOK, "")
		h.git.atCommit("sha-"+v, specPath, http.StatusOK, "")
	},
	"another file": func(h *harness, v string) {
		h.git.answer(v, specPath, http.StatusOK, "routes: /other\n")
		h.git.atCommit("sha-"+v, specPath, http.StatusOK, "routes: /other\n")
	},
	"no repository": func(h *harness, v string) { h.git.lose("refs/tags/"+v, "sha-"+v) },
}

// The deployer is restarted in the middle of a deployment, and the git host answers something else then.
func TestAResumedDeploymentKeepsTheDefinitionItBeganWith(t *testing.T) {
	for name, answer := range answers {
		t.Run(name+", at nodes-control", func(t *testing.T) {
			h := newHarness(t)
			h.secondHome()
			h.atNodes("a")
			h.docker.Service("dev-a").Mounts = []string{"a-data|/data"}
			h.spec("2.0.0", withData)
			h.nodes.set(func() { h.nodes.down = true })
			h.announce(rel{app: "a", version: "2.0.0"})
			h.isNow("a", "2.0.0 QUEUED")
			answer(h, "2.0.0")
			h.nodes.set(func() { h.nodes.down = false })
			h.nextProcess()
			h.isNow("a", "2.0.0 ACTIVE")
			got := h.nodes.defined()
			if len(got) != 1 || len(got[0].Volumes) != 1 || got[0].Volumes[0].Name != "a-data" || got[0].Update.Order != "stop-first" {
				t.Fatalf("requested %+v", got)
			}
			if d := h.deployments("a")[0]; deref(d.Routes) != "/a" || deref(d.CommitSha) != "sha-2.0.0" {
				t.Fatalf("%+v", d)
			}
		})
		t.Run(name+", in docker", func(t *testing.T) {
			h := newHarness(t)
			h.spec("1.0.0", withData)
			h.announce(rel{app: "a", version: "1.0.0"})
			live := *h.docker.Service("dev-a")
			live.Mounts = []string{"a-data|/data"}
			h.spec("2.0.0", withData)
			h.announce(rel{app: "a", version: "2.0.0"})
			// As if it had been stopped before swarm heard of it.
			h.docker.Put("dev-a", &live)
			if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET status = CASE version WHEN '1.0.0' THEN 'ACTIVE' ELSE 'QUEUED' END, container_name = NULL, finished_at = NULL"); err != nil {
				t.Fatal(err)
			}
			answer(h, "2.0.0")
			h.docker.ResetCalls()
			h.e.SweepInFlight(h.ctx)
			h.drain()
			h.isNow("a", "2.0.0 ACTIVE")
			if got := h.applied("dev-a"); len(got) != 1 || argAfter(got[0], "--update-order") != "stop-first" {
				t.Fatalf("%q", got)
			}
			if d := h.deployments("a")[0]; deref(d.Routes) != "/a" {
				t.Fatalf("%+v", d)
			}
		})
	}
}

// The variants of a release come after it, so a restart in between runs the whole release again.
func TestAReleaseThatIsRunAgainForItsVariantsKeepsItsDefinition(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", withData+"variants: edge\n")
	h.git.file("1.0.0", ".config/qits/deployments.edge.yml", "application: a-edge\n", "sha-1.0.0")
	h.announce(rel{app: "a", version: "1.0.0"})
	h.isNow("a-edge", "1.0.0 ACTIVE")
	first := h.deployments("a")[0].ID
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET status = 'QUEUED', container_name = NULL, finished_at = NULL WHERE id = $1", first); err != nil {
		t.Fatal(err)
	}
	h.git.answer("1.0.0", specPath, http.StatusOK, "routes: /other\n")
	h.e.SweepInFlight(h.ctx)
	h.drain()
	if d := h.deployments("a")[0]; d.ID == first || d.Status != "ACTIVE" || deref(d.Routes) != "/a" {
		t.Fatalf("%+v", d)
	}
}

func TestAMissingDefinitionFailsAServiceThatHadOne(t *testing.T) {
	const had = "a@1.0.0, which was deployed last, had one"
	for _, stored := range []bool{true, false} {
		for _, file := range []string{"no file", "an empty body"} {
			serves := func(t *testing.T) *harness {
				h := newHarness(t)
				h.spec("1.0.0", withData)
				h.announce(rel{app: "a", version: "1.0.0"})
				h.isNow("a", "1.0.0 ACTIVE")
				if !stored {
					h.withoutStored()
				}
				answers[file](h, "2.0.0")
				h.docker.ResetCalls()
				return h
			}
			untouched := func(t *testing.T, h *harness) {
				t.Helper()
				if got := h.dockerWrites("dev-a"); len(got) != 0 {
					t.Fatalf("it was changed: %q", got)
				}
			}
			name := file
			if !stored {
				name += ", and the live one is of an older deployer"
			}
			t.Run(name+": a release", func(t *testing.T) {
				h := serves(t)
				h.announce(rel{app: "a", version: "2.0.0"})
				reqs := h.requests("a")
				if len(reqs) != 2 || reqs[0].Version != "2.0.0" {
					t.Fatalf("%+v", reqs)
				}
				mustContain(t, deref(reqs[0].GateDetail), had)
				h.isNow("a", "1.0.0 ACTIVE")
				untouched(t, h)
			})
			t.Run(name+": under another name", func(t *testing.T) {
				h := serves(t)
				h.announce(rel{app: "b", repo: "repo-a", version: "2.0.0"})
				if len(h.deployments("b")) != 0 {
					t.Fatal("deployed")
				}
				mustContain(t, deref(h.requests("b")[0].GateDetail), had)
			})
			t.Run(name+": resumed, with nothing stored", func(t *testing.T) {
				h := serves(t)
				owed := "ask:1"
				row := h.seedDeployment(depSeed{app: "a", status: "QUEUED", version: "2.0.0"})
				h.seedRequest(reqSeed{app: "a", version: "2.0.0", repo: "repo-a", settled: true, depID: row.ID})
				if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment_request SET owed_id = $1 WHERE deployment_id = $2", owed, row.ID); err != nil {
					t.Fatal(err)
				}
				h.e.SweepInFlight(h.ctx)
				h.drain()
				if d := h.deployment(row.ID); d.Status != "FAILED" {
					t.Fatalf("%+v", d)
				}
				mustContain(t, deref(h.deployment(row.ID).Detail), had)
				untouched(t, h)
			})
			t.Run(name+": approved", func(t *testing.T) {
				h := serves(t)
				held := h.seedRequest(reqSeed{app: "a", version: "2.0.0", repo: "repo-a", gate: "UNMET", hold: true})
				_, err := h.e.ApproveRequest(h.ctx, held.ID, "someone")
				if err == nil || !strings.Contains(err.Error(), had) {
					t.Fatalf("%v", err)
				}
				untouched(t, h)
			})
		}
	}
}

// A repository that never had the file goes on with the defaults, at every release.
func TestAServiceThatNeverHadADefinitionKeepsTheDefaults(t *testing.T) {
	for _, stored := range []bool{true, false} {
		h := newHarness(t)
		for _, v := range []string{"1.0.0", "1.0.1", "1.0.2"} {
			h.announce(rel{app: "a", version: v})
			h.isNow("a", v+" ACTIVE")
			if !stored {
				h.withoutStored()
			}
		}
		// And begins with one whenever it has one.
		h.spec("1.0.3", withData)
		h.announce(rel{app: "a", version: "1.0.3"})
		h.isNow("a", "1.0.3 ACTIVE")
	}
}

func TestAnUpdateAtNodesControlDropsNoMount(t *testing.T) {
	at := func(t *testing.T) *harness {
		h := newHarness(t)
		h.secondHome()
		h.atNodes("a")
		h.docker.Service("dev-a").Mounts = []string{"a-data|/data", "/sys/fs/cgroup|/host"}
		return h
	}
	for name, c := range map[string]struct{ file, refused string }{
		"as it is":           {withData + "binds: /sys/fs/cgroup:/host:ro\n", ""},
		"without the volume": {"binds: /sys/fs/cgroup:/host:ro\n", "a-data at /data"},
		"without the bind":   {withData, "/sys/fs/cgroup at /host"},
		"with other words":   {withData + "retired-mounts: /data\n", "say `retired-mounts: /host`"},
		"said in words":      {"retired-mounts: /data, /host\n", ""},
	} {
		t.Run(name, func(t *testing.T) {
			h := at(t)
			h.spec("2.0.0", c.file)
			h.announce(rel{app: "a", version: "2.0.0"})
			if c.refused == "" {
				h.isNow("a", "2.0.0 ACTIVE")
				return
			}
			h.isNow("a", "2.0.0 FAILED")
			mustContain(t, deref(h.deployments("a")[0].Detail), c.refused)
			if len(h.nodes.defined()) != 0 || h.homeOf("a").State != homes.Nodes {
				t.Fatalf("requested %+v", h.nodes.defined())
			}
		})
	}
	t.Run("a retirement is no update", func(t *testing.T) {
		h := at(t)
		h.retire("a")
		if h.docker.Service("dev-a") != nil {
			t.Fatal("it runs on")
		}
	})
}
