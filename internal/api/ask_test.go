package api

// A release that is asked for at the door (qits-5297). What becomes of it is tested in internal/deploy.

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

const softwareReleased = "/deployments/api/events/software-released"

// restart goes on as a new process, which works from now on.
func (w *waiting) restart() {
	w.t.Helper()
	o := w.h.Deploy
	next := deploy.NewEngine(&deploy.Engine{
		Pool: o.Pool, Driver: o.Driver, Topology: o.Topology, Settings: o.Settings, GitHost: o.GitHost, Release: o.Release,
		Toggles: o.Toggles, Announcer: o.Announcer, PlatformDomain: o.PlatformDomain, Log: o.Log, OwedSweepEvery: 5 * time.Millisecond,
	})
	ctx, stop := context.WithCancel(context.Background())
	next.Run(ctx)
	w.t.Cleanup(func() {
		stop()
		next.WaitStopped(time.Minute)
	})
	w.h.Deploy = next
}

// settled waits until nothing is owed any more, and returns the statuses of app, newest first.
func (w *waiting) settled(app string) (statuses []string) {
	w.t.Helper()
	for until := time.Now().Add(time.Minute); ; time.Sleep(5 * time.Millisecond) {
		var owed int
		if err := w.pool.QueryRow(w.t.Context(), "SELECT count(*) FROM pd_owed_release WHERE settled_at IS NULL").Scan(&owed); err != nil {
			w.t.Fatal(err)
		}
		if owed == 0 {
			break
		}
		if time.Now().After(until) {
			w.t.Fatalf("%d releases are still owed", owed)
		}
	}
	rows, err := store.New(w.pool).ListDeploymentsForPlaceDesc(w.t.Context(), store.ListDeploymentsForPlaceDescParams{ApplicationName: app, EnvironmentID: &w.envID})
	if err != nil {
		w.t.Fatal(err)
	}
	for _, r := range rows {
		statuses = append(statuses, r.Status)
	}
	return statuses
}

// The process that answered 202 ends before it deploys anything.
func TestAReleaseAndAStartAnsweredWith202AreDeployedByTheNextProcess(t *testing.T) {
	w := newWaiting(t)
	w.mux, _ = w.h.RouteSet()
	for range 2 {
		w.accepts(`{"repoId":"r","projectId":"qits","application":"qits-web","version":"1.0.0","idempotencyKey":"x-rr-1/deploy/1"}`)
	}
	w.restart()
	if got := w.settled("qits-web"); !slices.Equal(got, []string{"ACTIVE"}) {
		t.Fatalf("%q", got)
	}

	// An engine that is not running answers the start.
	running := w.h.Deploy
	w.h.Deploy = deploy.NewEngine(&deploy.Engine{Pool: w.pool, Driver: running.Driver, PlatformDomain: "example.test", Log: running.Log})
	if rec := call(t, w.mux, "POST", "/deployments/api/applications/"+w.envID+":qits-web/start", nil, nil); rec.Code != http.StatusAccepted {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if got := w.settled("qits-web"); !slices.Equal(got, []string{"ACTIVE", "DECOMMISSIONED"}) {
		t.Fatalf("%q", got)
	}
}

func (w *waiting) accepts(body string) {
	w.t.Helper()
	if rec := call(w.t, w.mux, "POST", softwareReleased, []byte(body), nil); rec.Code != http.StatusAccepted || rec.Body.Len() != 0 {
		w.t.Fatalf("%s = %d %s", body, rec.Code, rec.Body)
	}
}

func TestTheAnswersToAnIdempotencyKey(t *testing.T) {
	hh := newHarness(t, migratedPool(t), nil, true)
	ask := func(key any, change map[string]any) (int, string) {
		t.Helper()
		body := map[string]any{"repoId": "r", "repoName": "qits-web", "version": "1.0.0"}
		if key != nil {
			body["idempotencyKey"] = key
		}
		for k, v := range change {
			body[k] = v
		}
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rec := call(t, hh.mux, "POST", softwareReleased, raw, nil)
		if rec.Code == http.StatusAccepted {
			return rec.Code, ""
		}
		return rec.Code, message(t, rec)
	}
	stored := func() (n int) {
		t.Helper()
		if err := hh.pool.QueryRow(t.Context(), "SELECT count(*) FROM pd_owed_release WHERE door = 'MANUAL'").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	long := strings.Repeat("k", 200)
	for _, c := range []struct {
		name   string
		key    any
		change map[string]any
		want   int
		says   string
		stores int
	}{
		{"a new key", "k", nil, 202, "", 1},
		{"the same again", "k", nil, 202, "", 0},
		{"with space around it", " k\n", nil, 202, "", 0},
		{"for the application by its name", "k", map[string]any{"application": "qits-web"}, 202, "", 0},
		{"for another version", "k", map[string]any{"version": "1.0.1"}, 400, "on record for another release: qits-web@1.0.0", 0},
		{"for another application", "k", map[string]any{"application": "qits-ci"}, 400, "another release", 0},
		{"for another repository", "k", map[string]any{"repoId": "s"}, 400, "another release", 0},
		{"another key", "l", nil, 202, "", 1},
		{"no key", nil, nil, 202, "", 1},
		{"no key again", nil, nil, 202, "", 1},
		{"a blank key", " ", nil, 202, "", 1},
		{"a blank key again", " ", nil, 202, "", 1},
		{"200 characters", long, nil, 202, "", 1},
		{"fewer characters than bytes", strings.Repeat("ä", 101), nil, 202, "", 1},
		{"201 characters", long + "k", nil, 400, "longer than 200 characters", 0},
		{"a key that no table can hold", "a\x00b", nil, 400, "cannot be stored", 0},
	} {
		before := stored()
		code, says := ask(c.key, c.change)
		if code != c.want || !strings.Contains(says, c.says) || stored()-before != c.stores {
			t.Errorf("%s: %d %q and %d stored, want %d %q and %d", c.name, code, says, stored()-before, c.want, c.says, c.stores)
		}
	}

	s := seed(t, hh)
	rename := func(from, to string) {
		t.Helper()
		if _, err := hh.pool.Exec(context.Background(), "ALTER TABLE "+from+" RENAME TO "+to); err != nil {
			t.Fatal(err)
		}
	}
	rename("pd_owed_release", "hidden")
	defer func() { rename("hidden", "pd_owed_release") }()
	if code, says := ask("m", nil); code != 503 || says == "" {
		t.Errorf("not stored: %d %q", code, says)
	}
	if rec := call(t, hh.mux, "POST", "/deployments/api/applications/"+s.envID+":lev-app/start", nil, nil); rec.Code != 503 || message(t, rec) == "" {
		t.Errorf("a start that is not stored: %d %s", rec.Code, rec.Body)
	}
}
