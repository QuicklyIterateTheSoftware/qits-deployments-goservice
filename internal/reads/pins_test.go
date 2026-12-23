package reads

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"
)

// Ported from RollbackPinsTest and PdPinApiTest.

var (
	shaA = strings.Repeat("a", 40)
	shaB = strings.Repeat("b", 40)
	shaC = strings.Repeat("c", 40)
	shaD = strings.Repeat("d", 40)
)

type pinRow struct {
	env, app, sha, status string
}

// pins inserts rows NEWEST FIRST, as RollbackPinsTest lists them, and reads the pins back.
func pins(t *testing.T, rows ...pinRow) []PinDTO {
	t.Helper()
	s := newReads(t)
	envs := map[string]string{}
	for i := len(rows) - 1; i >= 0; i-- {
		r := rows[i]
		if _, ok := envs[r.env]; !ok {
			envs[r.env] = env(t, s, r.env)
		}
		id := envs[r.env]
		deploy(t, s, dep{app: r.app, status: r.status, envID: &id, sha: ptr(r.sha)})
	}
	got, err := s.ListPins(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestPins(t *testing.T) {
	cases := []struct {
		name string
		rows []pinRow
		want []PinDTO
	}{
		{
			name: "the serving sha is pinned even when it is the only deployment",
			rows: []pinRow{{"e1", "qits-artifacts", shaA, "ACTIVE"}},
			want: []PinDTO{{ApplicationName: "qits-artifacts", Shas: []string{shaA}}},
		},
		{
			name: "the rollback target is the newest distinct sha; a redeploy of the same sha is not one",
			rows: []pinRow{
				{"e1", "qits-deployments", shaA, "ACTIVE"},
				{"e1", "qits-deployments", shaA, "DECOMMISSIONED"},
				{"e1", "qits-deployments", shaB, "DECOMMISSIONED"},
				{"e1", "qits-deployments", shaC, "DECOMMISSIONED"},
			},
			want: []PinDTO{{ApplicationName: "qits-deployments", Shas: []string{shaA, shaB}}},
		},
		{
			name: "an application with no active row pins nothing",
			rows: []pinRow{
				{"e1", "qits-spa-home", shaB, "FAILED"},
				{"e1", "qits-spa-home", shaA, "DECOMMISSIONED"},
			},
			want: []PinDTO{},
		},
		{
			name: "the union is per application name, not per environment",
			rows: []pinRow{
				{"staging", "qits-events", shaD, "ACTIVE"},
				{"staging", "qits-events", shaC, "DECOMMISSIONED"},
				{"live", "qits-events", shaB, "ACTIVE"},
				{"live", "qits-events", shaA, "DECOMMISSIONED"},
			},
			want: []PinDTO{{ApplicationName: "qits-events", Shas: []string{shaB, shaD, shaA, shaC}}},
		},
		{
			name: "an attempt that never served is not a rollback target",
			rows: []pinRow{
				{"e1", "qits-projects", shaA, "ACTIVE"},
				{"e1", "qits-projects", shaC, "FAILED"},
				{"e1", "qits-projects", shaD, "IMAGE_MISSING"},
				{"e1", "qits-projects", shaB, "DECOMMISSIONED"},
			},
			want: []PinDTO{{ApplicationName: "qits-projects", Shas: []string{shaA, shaB}}},
		},
		{
			name: "an in-flight row neither pins nor hides the serving one",
			rows: []pinRow{
				{"e1", "qits-workspaces", shaC, "QUEUED"},
				{"e1", "qits-workspaces", shaA, "ACTIVE"},
				{"e1", "qits-workspaces", shaB, "DECOMMISSIONED"},
			},
			want: []PinDTO{{ApplicationName: "qits-workspaces", Shas: []string{shaA, shaB}}},
		},
		{
			name: "the answer is ordered by application name",
			rows: []pinRow{
				{"e2", "qits-stt", shaB, "ACTIVE"},
				{"e1", "qits-artifacts", shaA, "ACTIVE"},
				{"e3", "qits-ci", shaC, "ACTIVE"},
			},
			want: []PinDTO{{ApplicationName: "qits-artifacts", Shas: []string{shaA}}, {ApplicationName: "qits-ci", Shas: []string{shaC}}, {ApplicationName: "qits-stt", Shas: []string{shaB}}},
		},
		{
			name: "a sha serving one environment and rolling back another is reported once",
			rows: []pinRow{
				{"staging", "qits-gateway", shaB, "ACTIVE"},
				{"staging", "qits-gateway", shaA, "DECOMMISSIONED"},
				{"live", "qits-gateway", shaA, "ACTIVE"},
			},
			want: []PinDTO{{ApplicationName: "qits-gateway", Shas: []string{shaA, shaB}}},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := pins(t, c.rows...); !reflect.DeepEqual(got, c.want) {
				t.Fatalf("pins = %+v, want %+v", got, c.want)
			}
		})
	}
}

// PdPinApiTest pins released versions, not commit shas: the version wins over the sha.
func TestPinsNameTheReleasedVersionOverTheSha(t *testing.T) {
	s := newReads(t)
	e := env(t, s, "pins-live")
	deploy(t, s, dep{app: "qits-demo", status: "DECOMMISSIONED", envID: &e, version: ptr("2026.1219.100000"), sha: ptr(shaA)})
	deploy(t, s, dep{app: "qits-demo", status: "DECOMMISSIONED", envID: &e, version: ptr("2026.1219.110000")})
	deploy(t, s, dep{app: "qits-demo", status: "ACTIVE", envID: &e, version: ptr("2026.1220.100000"), sha: ptr(shaB)})
	got, err := s.ListPins(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := []PinDTO{{ApplicationName: "qits-demo", Shas: []string{"2026.1220.100000", "2026.1219.110000"}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("a cutover moves the pins exactly one step: %+v", got)
	}
}

// An active row with neither version nor sha serves no image tag, and a rollback candidate
// with no tag is skipped rather than ending the search.
func TestPinsSkipRowsWithoutATag(t *testing.T) {
	s := newReads(t)
	e := env(t, s, "pins-untagged")
	deploy(t, s, dep{app: "qits-old", status: "DECOMMISSIONED", envID: &e, sha: ptr(shaC)})
	deploy(t, s, dep{app: "qits-old", status: "DECOMMISSIONED", envID: &e})
	deploy(t, s, dep{app: "qits-old", status: "ACTIVE", envID: &e})
	got, err := s.ListPins(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := []PinDTO{{ApplicationName: "qits-old", Shas: []string{shaC}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("pins = %+v, want %+v", got, want)
	}
}

func TestAnApplicationThatNeverDeployedIsAbsentRatherThanEmpty(t *testing.T) {
	s := newReads(t)
	env(t, s, "pins-empty")
	got, err := s.ListPins(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || len(got) != 0 {
		t.Fatalf("pins = %#v, want []", got)
	}
}

func TestSortedKeys(t *testing.T) {
	if got := sortedKeys(map[string]struct{}{"b": {}, "a": {}, "c": {}}); !reflect.DeepEqual(got, []string{"a", "b", "c"}) {
		t.Fatalf("sortedKeys = %v", got)
	}
	if got := sortedKeys(nil); got == nil || len(got) != 0 {
		t.Fatalf("sortedKeys(nil) = %#v, want []", got)
	}
}

// A retirement is a boundary: nothing deployed at or before the newest decommission of the same
// application in the same environment is a rollback target.
func TestPinsStopAtARetirement(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	at := func(m int) time.Time { return t0.Add(time.Duration(m) * time.Minute) }
	type row struct {
		sha, status string
		min         int
		env         string
	}
	type decom struct {
		app, env string
		min      int
	}
	cases := []struct {
		name string
		rows []row // oldest first
		decs []decom
		want []string
	}{
		{
			name: "a row from before the retirement is no rollback target",
			rows: []row{{shaA, "DECOMMISSIONED", 0, "e1"}, {shaB, "ACTIVE", 20, "e1"}},
			decs: []decom{{"qits-stt", "e1", 10}},
			want: []string{shaB},
		},
		{
			name: "a row created exactly at the retirement is on the old side",
			rows: []row{{shaA, "DECOMMISSIONED", 10, "e1"}, {shaB, "ACTIVE", 20, "e1"}},
			decs: []decom{{"qits-stt", "e1", 10}},
			want: []string{shaB},
		},
		{
			name: "a retirement in another environment is no boundary",
			rows: []row{{shaA, "DECOMMISSIONED", 0, "e1"}, {shaB, "ACTIVE", 20, "e1"}},
			decs: []decom{{"qits-stt", "e2", 10}},
			want: []string{shaB, shaA},
		},
		{
			name: "a retirement of another application is no boundary",
			rows: []row{{shaA, "DECOMMISSIONED", 0, "e1"}, {shaB, "ACTIVE", 20, "e1"}},
			decs: []decom{{"qits-other", "e1", 10}},
			want: []string{shaB, shaA},
		},
		{
			name: "versions served after the revival still roll back, the purged ones do not",
			rows: []row{{shaA, "DECOMMISSIONED", 0, "e1"}, {shaB, "DECOMMISSIONED", 20, "e1"}, {shaC, "ACTIVE", 30, "e1"}},
			decs: []decom{{"qits-stt", "e1", 10}},
			want: []string{shaC, shaB},
		},
		{
			name: "the newest retirement is the boundary",
			rows: []row{{shaA, "DECOMMISSIONED", 0, "e1"}, {shaB, "DECOMMISSIONED", 20, "e1"}, {shaC, "ACTIVE", 40, "e1"}},
			decs: []decom{{"qits-stt", "e1", 10}, {"qits-stt", "e1", 30}},
			want: []string{shaC},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := newReads(t)
			envs := map[string]string{}
			envOf := func(n string) string {
				if _, ok := envs[n]; !ok {
					envs[n] = env(t, s, n)
				}
				return envs[n]
			}
			for _, r := range c.rows {
				id := envOf(r.env)
				deploy(t, s, dep{app: "qits-stt", status: r.status, envID: &id, sha: ptr(r.sha), created: at(r.min)})
			}
			for _, d := range c.decs {
				id := envOf(d.env)
				decommission(t, s, d.app, &id, at(d.min), "PURGED", []byte(`[]`), nil, nil)
			}
			got, err := s.ListPins(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			want := []PinDTO{{ApplicationName: "qits-stt", Shas: c.want}}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("pins = %+v, want %+v", got, want)
			}
		})
	}
}
