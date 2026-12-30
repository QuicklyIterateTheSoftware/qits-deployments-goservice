package swarm_test

// What nodes-control is asked for, whole: a service in the platform's own swarm, whose definition nothing else changes,
// and one in the swarm of another node (qits-5936).

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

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
