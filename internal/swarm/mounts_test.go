package swarm

import (
	"context"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// A service that is created again in Docker keeps what it mounts, or is not touched (qits-5906).
func TestARecreateThatWouldDropAMountIsRefused(t *testing.T) {
	const live = "dev-qits-gateway"
	const mounts = "qits-gateway-state|/state\n/var/run/docker.sock|/var/run/docker.sock\n"
	state := []spec.VolumeSpec{{Scope: spec.VolumePrivate, Name: "state", Target: "/state"}}
	socket := []spec.BindSpec{{Source: "/var/run/docker.sock", Target: "/var/run/docker.sock"}}
	for name, c := range map[string]struct {
		change  func(s *ServiceSpec)
		byHand  bool
		written string // of a service that was started by hand
		refused string
	}{
		"it declares both":   {change: func(s *ServiceSpec) { s.Volumes, s.Binds = state, socket }},
		"the volume is gone": {change: func(s *ServiceSpec) { s.Binds = socket }, refused: "qits-gateway-state at /state"},
		"the bind is gone":   {change: func(s *ServiceSpec) { s.Volumes = state }, refused: "/var/run/docker.sock at /var/run/docker.sock"},
		"the defaults":       {change: func(*ServiceSpec) {}, refused: "say `retired-mounts: /state, /var/run/docker.sock`"},
		"another bind instead": {change: func(s *ServiceSpec) {
			s.Volumes, s.Binds = state, []spec.BindSpec{{Source: "/other", Target: "/var/run/docker.sock"}}
		}, refused: "(for /other)"},
		"it says so":                               {change: func(s *ServiceSpec) { s.Binds, s.RetiredMounts = socket, []string{"/state"} }},
		"it says one of two":                       {change: func(s *ServiceSpec) { s.RetiredMounts = []string{"/state"} }, refused: "say `retired-mounts: /var/run/docker.sock`"},
		"it is put back":                           {change: func(s *ServiceSpec) { s.PutsBack = true }},
		"started by hand, and only reads them":     {change: func(*ServiceSpec) {}, byHand: true},
		"started by hand, and writes to its state": {change: func(*ServiceSpec) {}, byHand: true, written: "/state\n", refused: "say `retired-mounts: /state`"},
	} {
		t.Run(name, func(t *testing.T) {
			s := baseSpec()
			c.change(&s)
			labels := `{"` + domain.LabelDeployment + `":"d-1"}`
			if c.byHand {
				labels = `{}`
			}
			r := liveService(newScript(), live, "", "", mounts, "qits-other"). // so it is created again
												on("service inspect --format {{range .Spec.TaskTemplate.ContainerSpec.Mounts}}{{if not .ReadOnly}}", ok(c.written)).
												on("service ls -q", ok("id1\n")).
												on("service inspect --format {{.Spec.Name}}", ok(live+"\t"+labels+"\n"))
			_, err := newTestDriver(t, r).Apply(context.Background(), s)
			if c.refused == "" {
				if err != nil || r.count("service create") != 1 {
					t.Fatalf("%v: %v", err, r.joined())
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), c.refused) {
				t.Fatalf("%v, want %q", err, c.refused)
			}
			if r.count("service rm")+r.count("service create")+r.count("service update") != 0 {
				t.Fatalf("it was changed: %v", r.joined())
			}
		})
	}
}

// An update in Docker leaves a mount that is not declared, and takes one that is retired.
func TestAnUpdateTakesOnlyARetiredMount(t *testing.T) {
	s := baseSpec()
	s.Binds = []spec.BindSpec{{Source: "/kept", Target: "/kept"}}
	for retired, want := range map[string][]string{"": nil, "/state": {"/state"}, "/kept": nil, "/never": nil} {
		if s.RetiredMounts = nil; retired != "" {
			s.RetiredMounts = []string{retired}
		}
		r := liveService(newScript(), "dev-qits-gateway", "", "", "qits-gateway-state|/state\n/kept|/kept\n", "qits-net")
		if _, err := newTestDriver(t, r).Apply(context.Background(), s); err != nil {
			t.Fatal(err)
		}
		if got := valuesOf(r.only(t, "service update"), "--mount-rm"); !slices.Equal(got, want) {
			t.Errorf("retired %q: removed %q", retired, got)
		}
	}
}
