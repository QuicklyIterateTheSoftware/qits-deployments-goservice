package deploy

// qits-5297: a release that somebody asks for by hand is neither lost nor deployed twice. The answers of
// the door are tested in internal/api.

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// keyed is an ask for a version of qits-x under a key, or without one.
func (h *harness) keyed(version, key string) ReleaseInput {
	in := h.input(rel{app: "qits-x", version: version, qid: sp("x-rr-1")})
	if key != "" {
		in.EventID = askPrefix + key
	}
	return in
}

// deployed is how often swarm was told to run a service.
func (h *harness) deployed(service string) int {
	n := 0
	for _, args := range append(h.docker.CallsLike("service", "create"), h.docker.CallsLike("service", "update")...) {
		if slices.Contains(args, service) && slices.ContainsFunc(args, func(a string) bool { return strings.Contains(a, "qits-x") && strings.Contains(a, ":1.") }) {
			n++
		}
	}
	return n
}

func (h *harness) designate(on bool) {
	h.t.Helper()
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_environment SET designated = $1", on); err != nil {
		h.t.Fatal(err)
	}
}

func TestAnAskOutlivesARestartBeforeItsDeployment(t *testing.T) {
	for name, file := range map[string]string{"declared": "routes: /x\n", "without a deployments.yml": ""} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			if file != "" {
				h.spec("1.0.0", file)
			}
			h.newProcess()
			h.ask(h.keyed("1.0.0", "k"))
			h.restart()
			h.wantRows("qits-x", "1.0.0 ACTIVE")
			h.wantOutcome("ask:k", "DISCHARGED")
			h.restart()
			h.wantRows("qits-x", "1.0.0 ACTIVE")
		})
	}
}

func TestAnAskForARetiredApplicationIsNotHeldAfterARestart(t *testing.T) {
	h := newHarness(t)
	h.retired("qits-x", "routes: /x\n")
	in := h.keyed("1.1.0", "k")
	in.ReleaseRequestQualifiedID = nil
	h.ask(in)
	h.restart()
	if got := h.rowsIn(h.env, "qits-x"); got[0] != "1.1.0 ACTIVE" {
		t.Fatalf("%q", got)
	}
}

func TestAKeyDeploysOnce(t *testing.T) {
	for name, between := range map[string]func(h *harness){
		"while the first ask is queued":     func(*harness) {},
		"once it was deployed":              func(h *harness) { h.drain() },
		"after a restart, before the sweep": func(h *harness) { h.newProcess() },
		"after a restart and the sweep":     func(h *harness) { h.restart() },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.spec("1.0.0", "routes: /x\n")
			h.newProcess()
			h.ask(h.keyed("1.0.0", "k"))
			between(h)
			h.ask(h.keyed("1.0.0", "k"))
			h.drain()
			h.e.OwedReleaseSweep(h.ctx)
			h.drain()
			h.wantRows("qits-x", "1.0.0 ACTIVE")
			h.wantOutcome("ask:k", "DISCHARGED")
		})
	}
	t.Run("while it waits for its file", func(t *testing.T) {
		h := newHarness(t)
		h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
		for range 2 {
			h.ask(h.keyed("1.0.0", "k"))
			h.drain()
		}
		h.wantRows("qits-x", "1.0.0 SPEC_UNREADABLE")
		h.spec("1.0.0", "routes: /x\n")
		h.e.RetrySpecReads(h.ctx)
		h.wantRows("qits-x", "1.0.0 ACTIVE", "1.0.0 SPEC_UNREADABLE")
	})
}

// What failed is on record for its version. It answers the ask that it belongs to, and no other.
func TestOnlyANewAskDeploysAVersionAgainThatFailed(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	h.docker.SetScript(func(args []string) (swarmRes, bool) { return failRes("no such image"), args[0] == "pull" })
	h.ask(h.keyed("1.0.0", "first"))
	h.drain()
	h.docker.SetScript(nil)
	want := []string{"1.0.0 FAILED"}
	h.wantRows("qits-x", want...)
	h.ask(h.keyed("1.0.0", "first"))
	h.drain()
	h.restart()
	h.wantRows("qits-x", want...)
	for _, key := range []string{"second", "", ""} {
		h.ask(h.keyed("1.0.0", key))
		h.restart() // it is taken up from the tables
		if len(want) > 1 {
			want[0] = "1.0.0 DECOMMISSIONED"
		}
		want = append([]string{"1.0.0 ACTIVE"}, want...)
		h.wantRows("qits-x", want...)
	}
	for _, r := range h.requests("qits-x") {
		row, err := h.q.GetDeploymentRequestByID(h.ctx, r.ID)
		if err != nil || row.OwedID == nil || deref(h.deployment(deref(row.DeploymentID)).OwedID) != *row.OwedID {
			t.Fatalf("%+v %v", row, err)
		}
	}
}

// The process ends while the main application is deployed, so its variant has no row yet.
func TestARestartDuringAnAskWithVariantsDeploysEachApplicationOnceMore(t *testing.T) {
	for _, tc := range []struct {
		name      string
		causation *string
		live      string // a newer version that runs
		gitIsOut  bool   // at the restart
	}{
		{name: "without a cause"},
		{name: "with a cause", causation: sp(ids.New().String())},
		{name: "of an older version than the live one", live: "1.0.1"},
		{name: "while the file cannot be read", gitIsOut: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			file := "routes: /x\nvariants: blue\n"
			for _, v := range []string{"1.0.0", "1.0.1"} {
				h.spec(v, file)
				h.git.file(v, bluePath, "routes: /blue\n", "sha")
			}
			var before []string
			if tc.live != "" {
				h.announce(rel{app: "qits-x", version: tc.live})
				before = []string{tc.live + " DECOMMISSIONED"}
			}
			h.newProcess()
			in := h.keyed("1.0.0", "k")
			in.CausationID = tc.causation
			h.ask(in)
			ctx, cancel := contextWithCancel(h)
			h.docker.SetScript(func(args []string) (swarmRes, bool) {
				if args[0] == "service" && (args[1] == "create" || args[1] == "update") && slices.Contains(args, "dev-qits-x") {
					cancel()
					return failRes("stopped"), true
				}
				return swarmRes{}, false
			})
			(<-h.e.workCh)(ctx)
			if got := h.rowsIn(h.env, "qits-x"); got[0] != "1.0.0 STARTING" {
				t.Fatalf("%q", got)
			}
			h.docker.SetScript(nil)
			h.docker.ResetCalls()
			main := []string{"1.0.0 ACTIVE", "1.0.0 FAILED"}
			if tc.gitIsOut {
				h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
				h.restart()
				h.spec("1.0.0", file)
				h.e.RetrySpecReads(h.ctx)
				main = []string{"1.0.0 ACTIVE", "1.0.0 SPEC_UNREADABLE", "1.0.0 FAILED"}
			}
			h.restart()
			if tc.gitIsOut {
				main[1] = "1.0.0 SUPERSEDED"
			}
			h.restart()
			h.wantRows("qits-x", append(main, before...)...)
			h.wantRows("qits-x-blue", append([]string{"1.0.0 ACTIVE"}, before...)...)
			for _, service := range []string{"dev-qits-x", "dev-qits-x-blue"} {
				if n := h.deployed(service); n != 1 {
					t.Fatalf("%s was deployed %d times after the restart: %v", service, n, h.docker.Calls)
				}
			}
			if owedOutcome(h, "ask:k") == "" {
				t.Fatal("not settled")
			}
		})
	}
}

func TestAnAskWaitsBesideAReleaseOfTheSameVersion(t *testing.T) {
	for _, askFirst := range []bool{true, false} {
		h := newHarness(t)
		h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
		var ev string
		if askFirst {
			h.ask(h.keyed("1.0.0", "k"))
			h.drain()
		}
		ev = h.takeRelease("qits-x", "1.0.0")
		h.drain()
		if !askFirst {
			h.ask(h.keyed("1.0.0", "k"))
			h.drain()
		}
		if n := len(h.holdsOf("qits-x")); n != 2 {
			t.Fatalf("%d wait", n)
		}
		h.spec("1.0.0", "routes: /x\n")
		h.e.RetrySpecReads(h.ctx)
		h.wantOutcome(ev, "DISCHARGED")
		h.wantOutcome("ask:k", "DISCHARGED")
		if got := h.rowsIn(h.env, "qits-x"); got[0] != "1.0.0 ACTIVE" {
			t.Fatalf("%q", got)
		}
		if n := len(h.holdsOf("qits-x")); n != 0 {
			t.Fatalf("%d still wait", n)
		}
	}
}

func TestAnAskThatCannotBeStoredDeploysNothing(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	h.served("qits-x", "1.0.0")
	for state, want := range map[string]int{
		"53100": http.StatusServiceUnavailable,
		"22001": http.StatusBadRequest, // the same ask is refused each time, so nobody should repeat it
	} {
		repair := h.breaks("pd_owed_release", "INSERT", "true", state)
		if err := h.e.Ask(h.ctx, h.keyed("1.0.0", "k")); statusOf(t, err) != want {
			t.Fatalf("%s: %v", state, err)
		}
		repair()
	}
	repair := h.hides("pd_owed_release")
	if _, err := h.e.Start(h.ctx, h.appID("qits-x")); statusOf(t, err) != http.StatusServiceUnavailable {
		t.Fatalf("start: %v", err)
	}
	repair()
	if n := len(h.e.workCh); n != 0 {
		t.Fatalf("%d queued", n)
	}
	var stored int
	if err := h.pool.QueryRow(h.ctx, "SELECT count(*) FROM pd_owed_release").Scan(&stored); err != nil || stored != 0 {
		t.Fatalf("%d stored, %v", stored, err)
	}
	h.wantRows("qits-x", "1.0.0 ACTIVE")
	for range 2 {
		h.ask(h.keyed("1.0.0", "k"))
	}
	if n := len(h.e.workCh); n != 1 {
		t.Fatalf("%d queued", n)
	}
	h.drain()
	h.wantRows("qits-x", "1.0.0 ACTIVE", "1.0.0 DECOMMISSIONED")
}

// postgres stored the ask and the answer was lost: whoever asks again must not be told that it runs.
func TestAnAskStoredWithoutAnAnswerIsQueuedByItsRepeat(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	if _, err := h.q.InsertAsk(h.ctx, store.InsertAskParams{
		ID: ids.New().String(), EventID: "ask:k", ApplicationName: "qits-x", Version: "1.0.0", RepoID: sp("repo-qits-x"),
		AcceptedBy: &h.e.instanceID, AcceptedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	h.e.unanswered.Store("ask:k", true)
	h.ask(h.keyed("1.0.0", "k"))
	h.ask(h.keyed("1.0.0", "k"))
	if n := len(h.e.workCh); n != 1 {
		t.Fatalf("%d queued", n)
	}
	h.drain()
	h.wantRows("qits-x", "1.0.0 ACTIVE")
}

func TestAStartOutlivesARestart(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	h.served("qits-x", "1.0.0")
	h.newProcess()
	if _, err := h.e.Start(h.ctx, h.appID("qits-x")); err != nil {
		t.Fatal(err)
	}
	h.restart()
	h.restart()
	h.wantRows("qits-x", "1.0.0 ACTIVE", "1.0.0 DECOMMISSIONED")
}

func TestAnAskEndsOnlyWithANewerVersionThatCameAfterIt(t *testing.T) {
	newerRelease := func(h *harness) { h.takeRelease("qits-x", "1.0.1") }
	for _, tc := range []struct {
		name          string
		before, after func(h *harness)
		file          string
		ends          bool
	}{
		{name: "nothing newer"},
		{name: "a newer release before it", before: newerRelease},
		{name: "a newer release after it", after: newerRelease, ends: true},
		{name: "a newer request before it", before: func(h *harness) { h.seedRequest(reqSeed{app: "qits-x", version: "1.0.1", settled: true}) }},
		{name: "a newer request after it", after: func(h *harness) { h.seedRequest(reqSeed{app: "qits-x", version: "1.0.1", settled: true}) }, ends: true},
		{name: "a newer ask after it", after: func(h *harness) { h.ask(h.keyed("1.0.1", "newer")) }, ends: true},
		{name: "the same version after it", after: func(h *harness) { h.ask(h.keyed("1.0.0", "same")) }},
		{name: "an older version after it", after: func(h *harness) { h.ask(h.keyed("0.9.0", "older")) }},
		{name: "a newer request under the name of its file", file: "application: qits-other\n", ends: true,
			after: func(h *harness) {
				h.seedRequest(reqSeed{app: "qits-other", version: "1.0.1", settled: true})
			}},
	} {
		for _, restarts := range []bool{true, false} {
			if !restarts && tc.file != "" {
				continue // only the sweep has to tell
			}
			t.Run(tc.name+map[bool]string{true: ", restart"}[restarts], func(t *testing.T) {
				h := newHarness(t)
				for _, v := range []string{"0.9.0", "1.0.0", "1.0.1"} {
					h.spec(v, "routes: /x\n"+tc.file)
				}
				h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
				run := func(f func(*harness)) {
					if f != nil {
						f(h)
						h.drain()
					}
				}
				run(tc.before)
				h.ask(h.keyed("1.0.0", "k"))
				h.drain()
				run(tc.after)
				h.wantOutcome("ask:k", "")
				h.spec("1.0.0", "routes: /x\n"+tc.file)
				if restarts {
					h.restart()
				} else {
					h.e.RetrySpecReads(h.ctx)
				}
				if tc.ends {
					h.wantOutcome("ask:k", "SUPERSEDED")
				} else {
					h.wantOutcome("ask:k", "DISCHARGED")
				}
				pulled := slices.ContainsFunc(h.docker.CallsLike("pull"), func(a []string) bool { return strings.HasSuffix(a[len(a)-1], ":1.0.0") })
				if pulled == tc.ends {
					t.Fatalf("pulled %t", pulled)
				}
			})
		}
	}
}

func TestAnAskWaitsForTheFirstEnvironment(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	h.designate(false)
	h.ask(h.keyed("1.0.0", "k"))
	h.drain()
	h.wantOutcome("ask:k", "")
	h.designate(true)
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.0.0 ACTIVE")
	h.wantOutcome("ask:k", "DISCHARGED")
}

// The version it asks for runs already, which is what an ask usually finds. Its wait goes on all the same,
// on the one row, and so does its limit.
func TestTheWaitOfAnAskForTheLiveVersionOutlivesRestarts(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	h.announce(rel{app: "qits-x", version: "1.0.0"})
	h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
	h.ask(h.keyed("1.0.0", "k"))
	h.drain()
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET created_at = $1 WHERE status = 'SPEC_UNREADABLE'", time.Now().Add(-20*time.Minute)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		h.restart()
		h.wantRows("qits-x", "1.0.0 SPEC_UNREADABLE", "1.0.0 ACTIVE")
	}
	if waited := time.Since(h.holdsOf("qits-x")[0].firstAt); waited < 19*time.Minute {
		t.Fatalf("the wait began %s ago", waited)
	}
	h.expire("qits-x")
	h.e.RetrySpecReads(h.ctx)
	h.wantRows("qits-x", "1.0.0 FAILED", "1.0.0 ACTIVE")
	h.wantOutcome("ask:k", "EXHAUSTED")
}

// Both are left by an earlier process, and somebody asked for the older version knowing of the newer one.
func TestAnAskForAnOlderVersionIsTakenUpAfterANewerRelease(t *testing.T) {
	h := newHarness(t)
	h.spec("1.0.0", "routes: /x\n")
	h.spec("1.0.1", "routes: /x\n")
	h.takeRelease("qits-x", "1.0.1")
	h.ask(h.keyed("1.0.0", "k"))
	h.restart()
	h.wantRows("qits-x", "1.0.0 ACTIVE", "1.0.1 DECOMMISSIONED")
}

// What an ask leaves instead of a deployment answers it too, also when the process ends before it is
// settled.
func TestAnAskThatWasRefusedOrSkippedIsNotTakenUpAgain(t *testing.T) {
	for name, tc := range map[string]struct {
		before func(h *harness)
		event  string
	}{
		"refused": {func(h *harness) { h.spec("1.1.0", "nonsense line\n") }, "DeploymentFailed"},
		"skipped": {func(h *harness) { h.retired("qits-x", "routes: /x\n"); h.releaseRequests(true) }, "DeploymentSkipped"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			tc.before(h)
			h.ask(h.keyed("1.1.0", "k"))
			repair := h.breaks("pd_owed_release", "UPDATE", "NEW.settled_at IS NOT NULL", "53100")
			h.drain()
			h.wantOutcome("ask:k", "")
			repair()
			h.restart()
			h.wantOutcome("ask:k", "ALREADY_REQUESTED")
			h.wantEvents(tc.event, 1)
		})
	}
}
