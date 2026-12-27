package swarm

import (
	"context"
	"strings"
	"testing"
	"time"
)

const (
	taskIDQuery   = "service ps dev-qits-gateway --filter desired-state=running --no-trunc --format {{.ID}}"
	taskInspect   = "inspect --type task"
	replicasQuery = "service inspect --format {{if .Spec.Mode.Replicated}}"
	earlier       = "2026-12-21 10:00:00.123456789 +0000 UTC"
	later         = "2026-12-21 11:00:00.5 +0000 UTC"
)

// updating scripts a live service Apply updates. before is the status Apply reads, after the
// ones the wait reads.
func updating(replicas string, before string, after ...string) *scriptRunner {
	answers := []scriptResult{ok(before)}
	for _, a := range after {
		answers = append(answers, ok(a))
	}
	r := newScript().on(statusQuery, answers...).on(replicasQuery, ok(replicas))
	return liveService(r, "dev-qits-gateway", "", "", "", "qits-net")
}

func applyAndAwait(t *testing.T, d *Driver, timeout time.Duration) ConvergeResult {
	t.Helper()
	if _, err := d.Apply(context.Background(), baseSpec()); err != nil {
		t.Fatal(err)
	}
	return d.AwaitConverged(context.Background(), baseSpec(), timeout)
}

func TestAnEarlierUpdatesVerdictIsNotThisOnes(t *testing.T) {
	// The start-first predecessor is Running throughout, as `service ps` really answers.
	predecessor := func(r *scriptRunner) *scriptRunner {
		return r.on(taskIDQuery, ok("old")).on(taskInspect, ok("running|the-predecessor")).on("service ps", ok("Running 2 hours ago\nStarting 1 second ago"))
	}
	for name, stale := range map[string]string{
		"completed": "completed|" + earlier + "|update completed", "rolled back": "rollback_completed|" + earlier + "|x",
		"paused": "paused|" + earlier + "|x", "no status": "||", "no stamp": "completed|<nil>|update completed",
	} {
		t.Run(name, func(t *testing.T) {
			before := stale
			if name == "no stamp" || name == "no status" {
				before = "completed|" + earlier + "|"
			}
			r := predecessor(updating("1", before, stale, stale, "updating|"+later+"|", "completed|"+later+"|update completed"))
			if got := applyAndAwait(t, newTestDriver(t, r), time.Second); got.Status != ConvergeHealthy || r.count(statusQuery) != 5 {
				t.Fatalf("got %+v after %d reads", got, r.count(statusQuery))
			}
			// Without a status of its own the update never succeeds.
			r = predecessor(updating("1", before, stale))
			got := applyAndAwait(t, newTestDriver(t, r), 5*time.Millisecond)
			if got.Status != ConvergeFailed || !strings.Contains(got.Detail, "did not converge within 5ms (swarm ") {
				t.Fatalf("got %+v", got)
			}
		})
	}
}

// The stamps are compared with each other, so a deployer clock hours off changes nothing.
func TestTheManagersClockDecidesWhichUpdateAStatusIs(t *testing.T) {
	r := updating("1", "completed|"+earlier+"|", "completed|"+later+"|").on("service ps", ok("Running 1 second ago"))
	if got := applyAndAwait(t, newTestDriver(t, r), time.Second); got.Status != ConvergeHealthy {
		t.Fatalf("got %+v", got)
	}
	now := time.Now().UTC()
	at := func(d time.Duration) updateStatus {
		return updateStatus{State: "completed", StartedAt: now.Add(d).Format(time.RFC3339Nano)}
	}
	unread := issuedUpdate{at: now}
	for skew, want := range map[time.Duration]bool{time.Hour: true, -2 * time.Second: true, -time.Minute: false} {
		if got := unread.covers(at(skew)); got != want {
			t.Errorf("status before unreadable, started %s from the issue: %v", skew, got)
		}
	}
}

// Swarm starts no update, and writes no status, when the new spec changes nothing for the tasks.
func TestAnUpdateThatChangesNothingDoesNotWaitForItsDeadline(t *testing.T) {
	for _, state := range []string{"||", "completed|" + earlier + "|"} {
		r := updating("1", "completed|"+earlier+"|", state).on(taskIDQuery, ok("t1")).on(taskInspect, ok("running|dep-id\n"))
		if got := applyAndAwait(t, newTestDriver(t, r), time.Hour); got.Status != ConvergeHealthy {
			t.Fatalf("got %+v", got)
		}
	}
}

func TestAServiceBroughtUpFromZeroOrCreatedIsJudgedByItsTasks(t *testing.T) {
	r := updating("0", "completed|"+earlier+"|", "||").on("service ps", ok("Starting 1 second ago"), ok("Running 1 second ago"))
	if got := applyAndAwait(t, newTestDriver(t, r), time.Second); got.Status != ConvergeHealthy {
		t.Fatalf("from zero: %+v", got)
	}
	r = absentService(newScript(), "dev-qits-gateway").on(statusQuery, ok("||")).on("service ps", ok("Running 1 second ago"))
	if got := applyAndAwait(t, newTestDriver(t, r), time.Second); got.Status != ConvergeHealthy {
		t.Fatalf("created: %+v", got)
	}
}

func TestSwarmsOwnRollbackIsWaitedForPastTheDeadlineOnce(t *testing.T) {
	ps := func(r *scriptRunner) *scriptRunner { return r.on("service ps", ok("Running 2 hours ago")) }
	started, done := "rollback_started|"+later+"|", "rollback_completed|"+later+"|update rolled back"
	r := ps(updating("1", "||", started, started, started, done))
	d := newTestDriver(t, r)
	convergePollInterval = 20 * time.Millisecond
	if got := applyAndAwait(t, d, 30*time.Millisecond); got.Status != ConvergeRolledBack {
		t.Fatalf("got %+v", got)
	}
	if got := applyAndAwait(t, newTestDriver(t, ps(updating("1", "||", started))), 10*time.Millisecond); got.Status != ConvergeFailed {
		t.Fatalf("a rollback that never ends does not hold the worker for ever: %+v", got)
	}
}

func TestAnUpdateIsHealthyBeforeSwarmHasItsVerdict(t *testing.T) {
	mine, both := "running|dep-id\n", "running|dep-id\nrunning|the-predecessor\n"
	run := func(tasks []scriptResult, statuses ...string) (told, reads int, got ConvergeResult) {
		r := updating("1", "completed|"+earlier+"|", statuses...).on(taskIDQuery, ok("t")).on(taskInspect, tasks...).on("service ps", ok("Running 2 hours ago"))
		d := newTestDriver(t, r)
		if _, err := d.Apply(context.Background(), baseSpec()); err != nil {
			t.Fatal(err)
		}
		got = d.AwaitWatched(context.Background(), baseSpec(), time.Second, func() { told++; reads = r.count(statusQuery) })
		return told, reads, got
	}
	old, updatingNow, done := "completed|"+earlier+"|", "updating|"+later+"|", "completed|"+later+"|"
	// Apply reads the status once. The status of the update before and a predecessor that runs beside say nothing.
	if told, reads, got := run([]scriptResult{ok("running|the-predecessor"), ok("starting|dep-id"), ok(both), ok(mine)},
		old, updatingNow, updatingNow, updatingNow, updatingNow, updatingNow, done); told != 1 || reads != 5 || got.Status != ConvergeHealthy {
		t.Fatalf("told %d times, after %d reads, %+v", told, reads, got)
	}
	if told, _, got := run([]scriptResult{ok(mine)}, updatingNow, "rollback_started|"+later+"|", "rollback_completed|"+later+"|x"); told != 1 || got.Status != ConvergeRolledBack {
		t.Fatalf("told %d times, %+v", told, got)
	}
	if told, _, got := run([]scriptResult{ok("starting|dep-id")}, updatingNow, "rollback_completed|"+later+"|x"); told != 0 || got.Status != ConvergeRolledBack {
		t.Fatalf("told %d times, %+v", told, got)
	}
	if told, _, got := run([]scriptResult{ok(mine)}, done); told != 0 || got.Status != ConvergeHealthy {
		t.Fatalf("told %d times, %+v", told, got)
	}
}

func TestEveryReplicaAddsTimeToAnUpdate(t *testing.T) {
	d := newTestDriver(t, newScript())
	if got := d.RollingTime(1); got != 0 {
		t.Fatalf("one replica: %s", got)
	}
	if got := d.RollingTime(2); got != 69*time.Second {
		t.Fatalf("two replicas: %s", got)
	}
}

// deadlineRunner records how long each read may take.
type deadlineRunner struct {
	*scriptRunner
	longest time.Duration
}

func (r *deadlineRunner) Run(ctx context.Context, env []string, stdin, name string, args ...string) (CmdResult, error) {
	if at, ok := ctx.Deadline(); ok {
		r.longest = max(r.longest, time.Until(at))
	}
	return r.scriptRunner.Run(ctx, env, stdin, name, args...)
}

func TestAResolversEvidenceIsGatheredInASecondOrTwo(t *testing.T) {
	for app, limit := range map[string]time.Duration{"qits-dns": 3 * resolverEvidenceTimeout, "qits-gateway": 3 * evidenceTimeout} {
		r := &deadlineRunner{scriptRunner: newScript().on(statusQuery, ok("rollback_completed||x"))}
		s := baseSpec()
		s.ApplicationName = app
		newTestDriver(t, r).AwaitConverged(context.Background(), s, time.Second)
		if r.longest > limit || r.longest < limit/2 {
			t.Errorf("%s: a read may take %s", app, r.longest)
		}
	}
	if 3*resolverEvidenceTimeout > 10*time.Second {
		t.Error("names do not resolve while this runs")
	}
}

func TestARestoreRemovesWhatOnlyTheFailedReleaseDeclared(t *testing.T) {
	d := newTestDriver(t, newScript())
	failed := baseSpec()
	failed.Memory = "6m"
	failed.Binds = append(failed.Binds, bind("/a", "/data"), bind("/b", "/kept"))
	s := baseSpec()
	s.Binds = append(s.Binds, bind("/b", "/kept"))
	s.Undoes = &failed
	argv := d.buildUpdateArgv(s, s.ServiceName, nil, nil, map[string]string{"/data": "/a", "/kept": "/b"}, map[string]bool{"qits-net": true}, certSecretPair{}, ResolverMovePlan{})
	mustContain(t, argv, "--limit-memory", "0")
	mustContain(t, argv, "--mount-rm", "/data")
	mustNotContain(t, argv, "--mount-rm", "/kept")
	s.Undoes = nil
	mustNotContain(t, updateArgv(d, s, nil), "--limit-memory", "0")
}

func TestRolledBackSinceIsAboutTheUpdateMadeSince(t *testing.T) {
	since := time.Date(2026, 12, 22, 11, 39, 0, 0, time.UTC)
	for name, tc := range map[string]struct {
		status, want string
	}{
		"rolled back since":          {"rollback_completed|2026-12-22 11:40:00 +0000 UTC|unhealthy", "unhealthy"},
		"being rolled back":          {"rollback_started|2026-12-22 11:40:00 +0000 UTC|", "the successor never went healthy"},
		"an older update's rollback": {"rollback_completed|2026-12-22 10:00:00 +0000 UTC|unhealthy", ""},
		"completed":                  {"completed|2026-12-22 11:40:00 +0000 UTC|", ""},
		"no status":                  {"||", ""},
	} {
		t.Run(name, func(t *testing.T) {
			d := NewDriver(DefaultConfig(), runnerFunc(func([]string) (CmdResult, error) { return CmdResult{Stdout: tc.status}, nil }))
			if why, ok := d.RolledBackSince(context.Background(), "svc", since); why != tc.want || ok != (tc.want != "") {
				t.Fatalf("%q %v", why, ok)
			}
		})
	}
}

// A recreate cut off after its removal is applied again as a create.
func TestACreateWaitsForTheRemovedServicesTasks(t *testing.T) {
	left := 3
	created := false
	d := NewDriver(DefaultConfig(), runnerFunc(func(args []string) (CmdResult, error) {
		switch {
		case args[0] == "ps":
			if left--; left > 0 {
				return CmdResult{Stdout: "old-task\n"}, nil
			}
		case args[0] == "service" && args[1] == "create":
			created = true
			if left > 0 {
				t.Error("created beside the stopping task")
			}
		case args[0] == "service" && args[1] == "inspect":
			return CmdResult{ExitCode: 1, Stderr: "no such service"}, nil
		}
		return CmdResult{}, nil
	}))
	old := drainPollInterval
	drainPollInterval = time.Millisecond
	defer func() { drainPollInterval = old }()
	if _, err := d.Apply(context.Background(), ServiceSpec{ServiceName: "dev-x", ApplicationName: "x", ImageRef: "x:1"}); err != nil || !created {
		t.Fatalf("created %v, %v", created, err)
	}
}

type runnerFunc func(args []string) (CmdResult, error)

func (f runnerFunc) Run(_ context.Context, _ []string, _, _ string, args ...string) (CmdResult, error) {
	return f(args)
}
