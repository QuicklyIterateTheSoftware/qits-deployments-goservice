package deploy

// qits-5103: a declared variant whose file cannot be used never passes silently.

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

const bluePath = ".config/qits/deployments.blue.yml"

// wantRows compares the "version status" of an application's deployments, newest first.
func (h *harness) wantRows(app string, want ...string) {
	h.t.Helper()
	var got []string
	for _, d := range h.deployments(app) {
		got = append(got, deref(d.Version)+" "+d.Status)
	}
	if !slices.Equal(got, want) {
		h.t.Fatalf("%s: %q, want %q", app, got, want)
	}
}

func TestAVariantFileThatDoesNotAnswerHoldsTheReleaseUntilItDoes(t *testing.T) {
	for _, status := range []int{http.StatusServiceUnavailable, http.StatusInternalServerError, http.StatusUnauthorized, http.StatusForbidden, http.StatusTooManyRequests} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			h := newHarness(t)
			h.spec("1.0.0", "routes: /x\nvariants: blue\n")
			h.git.answer("1.0.0", bluePath, status, "")
			h.announce(rel{app: "qits-x", version: "1.0.0"})
			// Nothing of the release is deployed: its main application may be what the git host needs.
			h.wantRows("qits-x", "1.0.0 SPEC_UNREADABLE")
			detail := deref(h.deployments("qits-x")[0].Detail)
			mustContain(t, detail, bluePath+" of qits-x@1.0.0 (variant blue)")
			mustContain(t, detail, "githost answered")
			h.e.RetrySpecReads(h.ctx)
			h.e.RetrySpecReads(h.ctx)
			h.wantRows("qits-x", "1.0.0 SPEC_UNREADABLE") // one row, however often it is asked

			h.git.file("1.0.0", bluePath, "routes: /blue\n", "sha")
			h.e.RetrySpecReads(h.ctx)
			h.e.RetrySpecReads(h.ctx)
			h.wantRows("qits-x", "1.0.0 ACTIVE", "1.0.0 SPEC_UNREADABLE")
			h.wantRows("qits-x-blue", "1.0.0 ACTIVE")
			h.wantEvents("DeploymentFailed", 0)
			h.wantEvents("DeploymentActive", 2)
		})
	}
}

func TestADeclaredVariantWithoutAUsableFileIsRecordedAsFailed(t *testing.T) {
	for name, tc := range map[string]struct {
		status       int // 0 is no such file
		file, reason string
	}{
		"missing":                             {reason: "`variants:` names `blue`, and the release has no " + bluePath},
		"unparsable":                          {status: 200, file: "nonsense line\n", reason: bluePath + " of qits-x@1.0.0:1"},
		"an answer that stays":                {status: 400, reason: "githost answered 400"},
		"naming the main application":         {status: 200, file: "application: qits-x\n", reason: "cannot equal main application"},
		"a variant with variants of its own":  {status: 200, file: "variants: green\n", reason: "variant file cannot declare variants"},
		"a variant that renames another away": {status: 200, file: "renamed_from: qits-y\n", reason: "variant file cannot declare renamed_from"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.spec("1.0.0", "routes: /x\nvariants: blue,green\n")
			if tc.status != 0 {
				h.git.answer("1.0.0", bluePath, tc.status, tc.file)
			}
			h.git.file("1.0.0", ".config/qits/deployments.green.yml", "routes: /green\n", "sha")
			h.announce(rel{app: "qits-x", version: "1.0.0", qid: sp("qits-rr-1")})
			h.wantRows("qits-x", "1.0.0 ACTIVE")
			h.wantRows("qits-x-green", "1.0.0 ACTIVE")
			h.wantRows("qits-x-blue", "1.0.0 FAILED")
			detail := deref(h.deployments("qits-x-blue")[0].Detail)
			mustContain(t, detail, "[variant blue unusable: ")
			mustContain(t, detail, tc.reason)
			reqs := h.requests("qits-x-blue")
			if len(reqs) != 1 || deref(reqs[0].Variant) != "blue" || deref(reqs[0].DeploymentStatus) != "FAILED" {
				t.Fatalf("requests %+v", reqs)
			}
			failed := h.events.named("DeploymentFailed")
			if len(failed) != 1 || failed[0].Payload["variant"] != "blue" || !strings.Contains(failed[0].Payload["detail"].(string), tc.reason) {
				t.Fatalf("events %v", failed)
			}
			if h.e.isHeldOnSpec("qits-x") {
				t.Fatal("nothing waits for an answer that was given")
			}
		})
	}
}

// Without a client the main file is unknown too, so no variant is known to be declared. A variant
// that an earlier process left is not dropped.
func TestWithoutAGitHostClientADeclaredVariantStaysOwed(t *testing.T) {
	h := newHarness(t)
	client := h.e.GitHost
	h.e.GitHost = nil
	h.announce(rel{app: "qits-plain", version: "1.0.0"})
	h.wantRows("qits-plain", "1.0.0 ACTIVE")

	h.spec("1.0.0", "routes: /x\nvariants: blue\n")
	h.git.file("1.0.0", bluePath, "routes: /blue\n", "sha")
	ev := h.seedMainWithoutItsVariants("qits-x", "1.0.0", "blue")
	h.e.OwedReleaseSweep(h.ctx)
	h.drain()
	h.wantRows("qits-x-blue", "1.0.0 SPEC_UNREADABLE")
	if out := owedOutcome(h, ev); out != "" {
		t.Fatalf("settled as %s", out)
	}
	h.e.GitHost = client
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x-blue", "1.0.0 ACTIVE", "1.0.0 SPEC_UNREADABLE")
	h.wantRows("qits-x", "1.0.0 ACTIVE")
}

// seedMainWithoutItsVariants is what a process leaves that ended between a main application and its
// variants.
func (h *harness) seedMainWithoutItsVariants(app, version, variants string) (eventID string) {
	h.t.Helper()
	d := h.seedDeployment(depSeed{app: app, status: "ACTIVE", version: version, container: "dev-" + app})
	req := h.seedRequest(reqSeed{app: app, version: version, repo: "repo-" + app, settled: true, depID: d.ID, pkg: "qits/" + app})
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment_request SET declared_variants = $2 WHERE id = $1", req.ID, variants); err != nil {
		h.t.Fatal(err)
	}
	return h.seedOrphan(owedSeed{app: app, version: version})
}

// expire makes the hold of a released name older than SpecRetryDeadline.
func (h *harness) expire(app string) {
	h.t.Helper()
	h.e.retryMu.Lock()
	defer h.e.retryMu.Unlock()
	h.e.specRetries[app].firstAt = time.Now().Add(-2 * SpecRetryDeadline)
}

// The git host's own release: every file was read before the deployment takes the git host away.
func TestAReleaseThatStopsTheGitHostStillDeploysItsVariant(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\nvariants: blue\n")
	h.git.file("1.0.0", bluePath, "routes: /blue\n", "sha")
	h.docker.setScript(func(args []string) (swarmRes, bool) {
		if args[0] == "pull" {
			h.git.answer("1.0.0", bluePath, http.StatusBadGateway, "")
			h.git.answer("1.0.0", specPath, http.StatusBadGateway, "")
		}
		return swarmRes{}, false
	})
	h.announce(rel{app: "qits-githost-goservice", version: "1.0.0"})
	h.wantRows("qits-githost-goservice", "1.0.0 ACTIVE")
	h.wantRows("qits-githost-goservice-blue", "1.0.0 ACTIVE")
}

func TestANewerReleaseReplacesOneThatWaitsForAVariant(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\nvariants: blue\n")
	h.spec("1.0.1", "routes: /x\nvariants: blue\n")
	h.git.answer("1.0.0", bluePath, http.StatusServiceUnavailable, "")
	h.git.answer("1.0.1", bluePath, http.StatusServiceUnavailable, "")
	older, newer := h.takeRelease("qits-x", "1.0.0"), ""
	h.drain()
	h.expire("qits-x") // the older one's wait does not shorten the newer one's
	newer = h.takeRelease("qits-x", "1.0.1")
	h.drain()
	h.wantRows("qits-x", "1.0.1 SPEC_UNREADABLE", "1.0.0 SPEC_UNREADABLE")
	h.git.file("1.0.0", bluePath, "routes: /blue\n", "sha")
	h.git.file("1.0.1", bluePath, "routes: /blue\n", "sha")
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.0.1 ACTIVE", "1.0.1 SPEC_UNREADABLE", "1.0.0 SPEC_UNREADABLE")
	h.wantRows("qits-x-blue", "1.0.1 ACTIVE")
	if out := owedOutcome(h, newer); out != "DISCHARGED" {
		t.Fatalf("newer %q", out)
	}
	h.newProcess()
	h.e.SweepHeldSpecReads(h.ctx)
	h.e.OwedReleaseSweep(h.ctx)
	h.drain()
	if out := owedOutcome(h, older); out != "SUPERSEDED" {
		t.Fatalf("older %q", out)
	}
	h.wantRows("qits-x", "1.0.1 ACTIVE", "1.0.1 SUPERSEDED", "1.0.0 SUPERSEDED")
	h.wantRows("qits-x-blue", "1.0.1 ACTIVE")
}

func TestARestartKeepsAReleaseThatWaitsForAVariant(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\nvariants: blue,green\n")
	h.git.answer("1.0.0", bluePath, http.StatusServiceUnavailable, "")
	h.git.file("1.0.0", ".config/qits/deployments.green.yml", "routes: /green\n", "sha")
	ev := h.takeRelease("qits-x", "1.0.0")
	h.drain()
	h.wantRows("qits-x-green")
	h.newProcess()
	h.e.SweepInFlight(h.ctx)
	h.e.SweepHeldSpecReads(h.ctx)
	h.e.OwedReleaseSweep(h.ctx) // still out
	h.drain()
	h.wantRows("qits-x", "1.0.0 SPEC_UNREADABLE", "1.0.0 FAILED")
	h.git.file("1.0.0", bluePath, "routes: /blue\n", "sha")
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.0.0 ACTIVE", "1.0.0 SPEC_UNREADABLE", "1.0.0 FAILED")
	h.wantRows("qits-x-blue", "1.0.0 ACTIVE")
	h.wantRows("qits-x-green", "1.0.0 ACTIVE")
	if out := owedOutcome(h, ev); out != "DISCHARGED" {
		t.Fatalf("%q", out)
	}
}

// The main file answers and the variant's does not, for an hour: that is no outage of the git host,
// and the fix of what is wrong may be this very release.
func TestAVariantDelaysItsMainApplicationByTheDeadlineAndIsDeployedLater(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\nvariants: blue,green\n")
	h.git.answer("1.0.0", bluePath, http.StatusInternalServerError, "")
	h.git.file("1.0.0", ".config/qits/deployments.green.yml", "routes: /green\n", "sha")
	ev := h.takeRelease("qits-x", "1.0.0")
	h.drain()
	h.expire("qits-x")
	h.e.RetrySpecReads(h.ctx)
	h.e.RetrySpecReads(h.ctx)
	mains := []string{"1.0.0 ACTIVE", "1.0.0 SPEC_UNREADABLE"}
	h.wantRows("qits-x", mains...)
	h.wantRows("qits-x-green", "1.0.0 ACTIVE")
	h.wantRows("qits-x-blue", "1.0.0 SPEC_UNREADABLE")
	if out := owedOutcome(h, ev); out != "" {
		t.Fatalf("settled as %s while a variant is owed", out)
	}

	h.newProcess()
	h.e.SweepInFlight(h.ctx)
	h.e.SweepHeldSpecReads(h.ctx)
	h.e.OwedReleaseSweep(h.ctx)
	h.drain()
	h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "") // now the main file does not answer either
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x-blue", "1.0.0 SPEC_UNREADABLE", "1.0.0 FAILED")
	h.spec("1.0.0", "routes: /x\nvariants: blue,green\n")
	h.git.file("1.0.0", bluePath, "routes: /blue\n", "sha")
	h.e.RetrySpecReads(h.ctx)
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x-blue", "1.0.0 ACTIVE", "1.0.0 SPEC_UNREADABLE", "1.0.0 FAILED")
	h.wantRows("qits-x", "1.0.0 ACTIVE", "1.0.0 SUPERSEDED") // the main application was not deployed again
	h.wantRows("qits-x-green", "1.0.0 ACTIVE")
	if out := owedOutcome(h, ev); out != "DISCHARGED" {
		t.Fatalf("%q", out)
	}
}

func TestANewerReleaseReplacesAVariantThatWaitsAlone(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\nvariants: blue\n")
	h.git.answer("1.0.0", bluePath, http.StatusInternalServerError, "")
	ev := h.takeRelease("qits-x", "1.0.0")
	h.drain()
	h.expire("qits-x")
	h.e.RetrySpecReads(h.ctx)
	h.spec("1.0.1", "routes: /x\nvariants: blue\n")
	h.git.file("1.0.1", bluePath, "routes: /blue\n", "sha")
	h.git.file("1.0.0", bluePath, "routes: /blue\n", "sha")
	h.takeRelease("qits-x", "1.0.1")
	h.drain()
	h.e.RetrySpecReads(h.ctx)
	h.newProcess()
	h.e.OwedReleaseSweep(h.ctx)
	h.drain()
	h.wantRows("qits-x-blue", "1.0.1 ACTIVE", "1.0.0 SPEC_UNREADABLE")
	if out := owedOutcome(h, ev); out != "SUPERSEDED" {
		t.Fatalf("%q", out)
	}
}

// The process ends while the main application is deployed: swarm finishes that, and the next process
// deploys the variant alone.
func TestARestartBetweenAMainApplicationAndItsVariantLosesNothing(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\nvariants: blue\n")
	h.git.file("1.0.0", bluePath, "routes: /blue\n", "sha")
	h.newProcess()
	ev := h.takeRelease("qits-x", "1.0.0")
	ctx, cancel := contextWithCancel(h)
	h.docker.setScript(func(args []string) (swarmRes, bool) {
		if len(args) > 2 && args[0] == "service" && args[1] == "ps" {
			cancel() // the service is created, and is being waited for
		}
		return swarmRes{}, false
	})
	(<-h.e.workCh)(ctx)
	h.docker.setScript(nil)
	h.wantRows("qits-x-blue")
	h.newProcess()
	h.e.SweepInFlight(h.ctx)
	h.wantRows("qits-x", "1.0.0 ACTIVE")
	h.wantRows("qits-x-blue")
	h.e.OwedReleaseSweep(h.ctx)
	h.e.OwedReleaseSweep(h.ctx)
	h.drain()
	h.wantRows("qits-x", "1.0.0 ACTIVE")
	h.wantRows("qits-x-blue", "1.0.0 ACTIVE")
	if out := owedOutcome(h, ev); out != "DISCHARGED" {
		t.Fatalf("%q", out)
	}
}

func TestADeclinedReleaseOwesNoVariant(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\nvariants: blue\n")
	h.git.file("1.0.0", bluePath, "routes: /blue\n", "sha")
	ev := h.seedMainWithoutItsVariants("qits-x", "1.0.0", "blue")
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment_request SET deploy_hold = true, declined_at = now()"); err != nil {
		t.Fatal(err)
	}
	h.e.OwedReleaseSweep(h.ctx)
	h.wantRows("qits-x-blue")
	if out := owedOutcome(h, ev); out != "ALREADY_REQUESTED" {
		t.Fatalf("%q", out)
	}
}

// A release held for approval stays held: its requests come once every file was read.
func TestAHeldReleaseGetsItsRequestsOnceTheVariantCanBeRead(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\nvariants: blue,gone\n")
	h.git.answer("1.0.0", bluePath, http.StatusForbidden, "")
	h.announce(rel{app: "qits-x", version: "1.0.0", hold: true, qid: sp("qits-rr-1")})
	if n := len(h.requests("qits-x")); n != 0 {
		t.Fatalf("%d requests of a release that nobody could deploy", n)
	}
	h.git.file("1.0.0", bluePath, "routes: /blue\n", "sha")
	h.e.RetrySpecReads(h.ctx)
	for _, app := range []string{"qits-x", "qits-x-blue"} {
		if r := h.requests(app); len(r) != 1 || !r[0].DeployHold || r[0].GateSettledAt != nil {
			t.Fatalf("%s: %+v", app, r)
		}
	}
	h.wantRows("qits-x-gone", "1.0.0 FAILED")
	if _, err := h.e.ApproveRequest(h.ctx, h.requests("qits-x")[0].ID, Decider{Name: "alice"}); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.wantRows("qits-x", "1.0.0 ACTIVE", "1.0.0 SPEC_UNREADABLE")
}

func TestAStopWhileAVariantIsReadRecordsNothing(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\nvariants: blue\n")
	ctx, cancel := contextWithCancel(h)
	cancel()
	in := h.input(rel{app: "qits-x", version: "1.0.0"})
	vs := h.e.readVariants(ctx, in, "qits-x", spec.Defaults(), []string{"blue"})
	if !h.e.holdForVariants(ctx, in, "qits-x", vs, nil) || h.e.isHeldOnSpec("qits-x") || len(h.deployments("qits-x")) != 0 {
		t.Fatal("a stopped process neither deploys nor records")
	}
}
