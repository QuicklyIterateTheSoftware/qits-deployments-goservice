package swarm_test

// What nodes-control is asked for, whole: a service in the platform's own swarm, whose definition nothing else changes,
// and one in the swarm of another node (qits-5936).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
)

// fullSpec is a private service with everything that one without local data can have.
func fullSpec(app string) swarm.ServiceSpec {
	s := specOf(app)
	s.Exposure, s.PlacementNetwork, s.Aliases = spec.ExposurePrivate, "qits-private", []string{"dev-" + app, app}
	s.Memory, s.Replicas, s.Sysctls, s.CapAdd = "256m", 2, []string{"net.core.somaxconn=1024"}, []string{"NET_ADMIN"}
	s.Publishes = []spec.PublishSpec{{Published: "9000", Target: 9000, Protocol: "tcp"}}
	s.Access = swarm.AccessShape{TLS: spec.TLSWildcard, ServedHosts: []string{app + ".qits.wohlben.eu"}}
	s.CertificateSerial = "0A:1B"
	s.Resources = []swarm.ResourceBinding{
		{Name: domain.CertificateResource, Values: map[string]string{"SERIAL": "0A:1B"}, CertPEM: "a chain", CertKey: "a key"},
		{Name: "idp", Values: map[string]string{"CLIENT_ID": "dev-" + app, "CLIENT_SECRET": "not-a-real-secret"}},
	}
	s.ExtraEnv = map[string]string{"LOG_LEVEL": "info", "API_TOKEN": "not-a-real-token"}
	s.Routing = swarm.RouteLabels{Hosts: []string{app}, Routes: []string{"/" + app}}
	return s
}

// assertGolden compares the last definition that nodes-control was asked for with a file, or writes it when
// QITS_GOLDEN_UPDATE is true.
func assertGolden(t *testing.T, f *swarmtest.Docker, name string) {
	t.Helper()
	sent := f.Control.Defined()
	got, err := json.MarshalIndent(sent[len(sent)-1], "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	path := filepath.Join("testdata", name)
	if contracts.Updating() {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("the definition is not %s:\n%s", path, got)
	}
}

// definitions requests, in a swarm, a private service that is not there, its next version, and one that is not private.
func definitions(t *testing.T, d *swarm.Driver, in *swarmtest.Docker, id, kind string) {
	t.Helper()
	ctx := context.Background()
	apply := func(s swarm.ServiceSpec, golden string) {
		t.Helper()
		if home := d.HomeOf(s.ServiceName); id != "" && home.State == homes.Docker {
			home.Application, home.Swarm = s.ApplicationID, id
			if err := d.Nodes.Homes.Set(ctx, home); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := d.Apply(ctx, s); err != nil {
			t.Fatal(err)
		}
		assertGolden(t, in, kind+"-"+golden+".json")
	}
	s := fullSpec("x")
	apply(s, "private-new")
	s.DeploymentID, s.Resources[0].CertPEM, s.Resources[0].CertKey = "dep-3", "", "" // it keeps the certificate that it has
	apply(s, "private-next")
	apply(specOf("y"), "public-new")
}

func TestTheDefinitionOfAServiceInThePlatformsOwnSwarm(t *testing.T) {
	d, own, _ := newDriver(t)
	dns := live("qits-dns")
	dns.Networks, dns.Addresses = []string{"qits-private"}, map[string]string{"qits-private": "10.231.0.7"}
	own.Put("dev-qits-dns", dns)
	definitions(t, d, own, "", "own")
}

// A service elsewhere has the network and the DNS servers of its node, and its certificate comes along.
func TestTheDefinitionOfAServiceInTheSwarmOfAnotherNode(t *testing.T) {
	d, _, other, _ := twoSwarms(t)
	definitions(t, d, other, "swarm-2", "elsewhere")
}

// What the definition needs is refused in words when it is missing, and waited for while it is not known.
func TestAServiceElsewhereIsNotChangedWithoutWhatItNeedsThere(t *testing.T) {
	for name, c := range map[string]struct {
		set   func(own, other *swarmtest.Docker, s *swarm.ServiceSpec)
		says  string
		waits bool
	}{
		"its node shares nothing": {func(_, other *swarmtest.Docker, _ *swarm.ServiceSpec) { other.Share = nil },
			"dev-b was not changed: workstation shares no network, so nobody could reach a service there (`qits nodes shares set`)", false},
		"the platform's node shares nothing": {func(own, _ *swarmtest.Docker, _ *swarm.ServiceSpec) { own.Share = nil },
			"dev-b was not changed: n1 shares no network", false},
		"the platform's node shares no DNS": {func(own, _ *swarmtest.Docker, _ *swarm.ServiceSpec) { own.Share.DNS = nil },
			"n1 does not share qits-private with its DNS", false},
		"the machine has no DNS server but the platform's": {func(_, other *swarmtest.Docker, _ *swarm.ServiceSpec) { other.Upstream = []string{"10.231.0.1"} },
			"the DNS servers of workstation are not known", false},
		"there is no certificate": {func(_, _ *swarmtest.Docker, s *swarm.ServiceSpec) { s.Resources = nil },
			"there is no certificate for dev-b, and workstation has none", false},
		"nodes-control does not say what is shared": {func(own, _ *swarmtest.Docker, _ *swarm.ServiceSpec) {
			own.Control.Set(func() { own.Control.NoShares = true })
		}, "the network for dev-b is not known", true},
	} {
		t.Run(name, func(t *testing.T) {
			d, own, other, _ := twoSwarms(t)
			s := fullSpec("b")
			c.set(own, other, &s)
			_, err := d.Apply(context.Background(), s)
			if err == nil || !strings.Contains(err.Error(), c.says) || errors.Is(err, swarm.ErrNotKnown) != c.waits {
				t.Errorf("%v", err)
			}
			if calls := own.Control.Called(); len(calls) != 0 {
				t.Errorf("nodes-control was asked for %q", calls)
			}
			if _, err := d.Apply(context.Background(), fullSpec("a")); err != nil {
				t.Errorf("the platform's own swarm: %v", err)
			}
		})
	}
}

// One without a network needs no shared one.
func TestAnIsolatedServiceElsewhereNeedsNoSharedNetwork(t *testing.T) {
	d, own, other, _ := twoSwarms(t)
	other.Share = nil
	s := specOf("b")
	s.Exposure, s.PlacementNetwork = spec.ExposureIsolated, ""
	if _, err := d.Apply(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	if sent := own.Control.Defined(); len(sent[0].Networks) != 0 || sent[0].DNS != nil || own.Control.Shared != 0 {
		t.Fatalf("%+v", sent[0])
	}
}

// Nobody asks for the shared networks while every service is in the platform's own swarm.
func TestTheSharedNetworksAreAskedForOnlyForAServiceElsewhere(t *testing.T) {
	d, own, _, _ := twoSwarms(t)
	ctx := context.Background()
	if err := d.Nodes.Homes.Forget(ctx, "dev-b"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Apply(ctx, fullSpec("a")); err != nil {
		t.Fatal(err)
	}
	if _, ok := d.ResolverDrift(ctx); !ok || own.Control.Shared != 0 {
		t.Fatalf("%v, %d calls", ok, own.Control.Shared)
	}
}

// The next deployment of a service elsewhere changes no server, and the DNS check knows that.
func TestTheDNSCheckComparesAServiceElsewhereWithItsOwnServers(t *testing.T) {
	d, own, other, _ := twoSwarms(t)
	ctx := context.Background()
	dns := live("qits-dns")
	dns.Networks, dns.Addresses = []string{"qits-private"}, map[string]string{"qits-private": "10.231.0.7"}
	own.Put("dev-qits-dns", dns)
	for _, app := range []string{"a", "b"} {
		if _, err := d.Apply(ctx, fullSpec(app)); err != nil {
			t.Fatal(err)
		}
	}
	verdict := func(service string, wanted ...string) string {
		t.Helper()
		drift, ok := d.ResolverDrift(ctx)
		if !ok || !slices.Equal(drift.Wanted, []string{"10.231.0.7", "185.12.64.1"}) {
			t.Fatalf("%+v, %v", drift, ok)
		}
		for _, s := range drift.Services {
			if s.Service == service {
				if len(wanted) > 0 && !slices.Equal(s.Wanted, wanted) || service == "dev-a" && s.Wanted != nil {
					t.Errorf("%s wants %q", service, s.Wanted)
				}
				return s.Verdict
			}
		}
		return "left out"
	}
	is := func(want string) {
		t.Helper()
		if a, b := verdict("dev-a"), verdict("dev-b"); a != "match" || b != want {
			t.Errorf("a is %s, and b %s, not %s", a, b, want)
		}
	}
	is("match")
	verdict("dev-b", "10.231.0.1", "192.0.2.53")
	other.Mu.Lock()
	other.Services["dev-b"].DNS = []string{"10.231.0.1", "192.0.2.99"}
	other.Mu.Unlock()
	is("rolling")
	own.Control.Set(func() { own.Control.NoShares = true })
	is("unknown")
	own.Control.Set(func() { own.Control.NoShares = false })
	other.Silent(time.Now().Add(-10 * time.Minute))
	is("unreadable")
}

// qits-5946: a service in the platform's own swarm keeps the local Postgres address, while one in another swarm gets
// postgres.qits.<domain>.
func TestPostgresAddressDiffersBetweenPlatformSwarmAndAnotherSwarm(t *testing.T) {
	d, own, other, _ := twoSwarms(t)
	ctx := context.Background()
	dbBinding := swarm.ResourceBinding{
		Name:      "db",
		Values:    map[string]string{"URL": "jdbc:postgresql://dev-qits-oci-postgresql-private:5432/qits_x", "USERNAME": "qits_x", "PASSWORD": "pw"},
		Elsewhere: map[string]string{"URL": "jdbc:postgresql://postgres.qits.wohlben.eu:5432/qits_x"},
	}

	inOwn := fullSpec("a")
	inOwn.Resources = append(inOwn.Resources, dbBinding)
	if _, err := d.Apply(ctx, inOwn); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(own.Service("dev-a").Env, "QITS_RESOURCE_DB_URL="+dbBinding.Values["URL"]) {
		t.Fatalf("own swarm: env = %q, want %q", own.Service("dev-a").Env, dbBinding.Values["URL"])
	}
	if !slices.Contains(d.StagedEnvVars(inOwn, true), "QITS_RESOURCE_DB_URL="+dbBinding.Values["URL"]) {
		t.Errorf("StagedEnvVars own swarm: %q", d.StagedEnvVars(inOwn, true))
	}

	inOther := fullSpec("b")
	inOther.Resources = append(inOther.Resources, dbBinding)
	if _, err := d.Apply(ctx, inOther); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(other.Service("dev-b").Env, "QITS_RESOURCE_DB_URL="+dbBinding.Elsewhere["URL"]) {
		t.Fatalf("other swarm: env = %q, want %q", other.Service("dev-b").Env, dbBinding.Elsewhere["URL"])
	}
	if !slices.Contains(d.StagedEnvVars(inOther, true), "QITS_RESOURCE_DB_URL="+dbBinding.Elsewhere["URL"]) {
		t.Errorf("StagedEnvVars other swarm: %q", d.StagedEnvVars(inOther, true))
	}
}
