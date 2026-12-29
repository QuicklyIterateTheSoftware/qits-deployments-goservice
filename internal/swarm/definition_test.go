package swarm

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// A definition says what a create of the same service says with flags, and what an update leaves as it is.
func TestADefinitionIsComplete(t *testing.T) {
	const live = "dev-qits-web"
	r := newScript().
		on("info ", ok("swarm-1\n")).
		on("service ls --filter label="+domain.LabelAppName+"=", ok("dev-qits-dns\n")).
		on("service ls -q", ok("id1\n")).
		on("service inspect --format {{.Spec.Name}}", ok(live+"\t"+`{"`+domain.LabelCertificateSerial+`":"66f2"}`+"\n")).
		on("service inspect --format {{.ID}} "+live, ok("id1\n")).
		on("service inspect --format {{range .Spec.TaskTemplate.ContainerSpec.Env}}", ok("QITS_RESOURCE_OLD_PASSWORD=kept-password\nGONE=1\n")).
		on("service inspect --format {{range .Spec.TaskTemplate.ContainerSpec.Mounts}}", ok("qits-web-data|/data\n")).
		on("service inspect --format {{range .Spec.TaskTemplate.ContainerSpec.Secrets}}", ok("qits-tls-web-1-key|qits-tls.key\nqits-tls-web-1-crt|qits-tls.crt\n"))
	d := newTestDriver(t, r, func(c *Config) { c.PlatformDomain = "example.org" })
	d.UseNodes(&NodesHome{Homes: &homes.Homes{}, Username: "u", Password: "p"})
	s := ServiceSpec{
		ServiceName: live, EnvironmentID: "e", EnvironmentName: "dev", ApplicationID: "e:qits-web", ApplicationName: "qits-web", DeploymentID: "d2",
		ImageRef: "registry.qits.example.org/qits/qits-web:2", Exposure: spec.ExposurePrivate, PlacementNetwork: "qits-private", HealthPath: "/ready",
		UpdateOrder: spec.UpdateOrderStopFirst, PublishMode: spec.PublishModeHost, Replicas: 1, StopGracePeriod: 90 * time.Second, Memory: "1g",
		CapAdd: []string{"NET_ADMIN"}, Sysctls: []string{"net.ipv4.ip_forward=0"},
		Volumes:   []spec.VolumeSpec{{Scope: spec.VolumePrivate, Name: "data", Target: "/data"}},
		Binds:     []spec.BindSpec{{Source: "/var/run/docker.sock", Target: "/var/run/docker.sock"}},
		Publishes: []spec.PublishSpec{{Published: "47812", Target: 47812, Protocol: "udp"}},
		Access:    AccessShape{Ingress: spec.IngressDirect, TLS: spec.TLSWildcard},
		ExtraEnv:  map[string]string{"LOG_LEVEL": "info", "PLAIN": "flagged"}, SecretEnvKeys: []string{"PLAIN"},
	}
	req, err := d.definition(context.Background(), s, live)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range r.joined() {
		if !strings.HasPrefix(c, "service inspect") && !strings.HasPrefix(c, "service ls") && !strings.HasPrefix(c, "info") && !strings.HasPrefix(c, "network inspect") && !strings.HasPrefix(c, "volume") {
			t.Errorf("a definition asks docker for %q", c)
		}
	}
	if req.Swarm != "swarm-1" || req.MemoryMb != 1024 || req.StopGraceSeconds != 90 || req.Update.Order != "stop-first" ||
		req.TimeoutSeconds < 270 || !slices.Equal(req.Capabilities, []string{"NET_ADMIN"}) || req.Sysctls["net.ipv4.ip_forward"] != "0" {
		t.Errorf("%+v", req)
	}
	if req.DNS == nil || req.DNS.Resolver == nil || *req.DNS.Resolver != (nodescontrol.Resolver{Service: "dev-qits-dns", Network: "qits-private"}) {
		t.Errorf("DNS %+v", req.DNS)
	}
	if len(req.Ports) != 1 || req.Ports[0] != (nodescontrol.Port{Target: 47812, Published: 47812, Protocol: "udp", Mode: "host"}) {
		t.Errorf("ports %+v", req.Ports)
	}
	if len(req.Volumes) != 1 || req.Volumes[0].Name != "qits-web-data" || len(req.Binds) != 1 {
		t.Errorf("volumes %+v, binds %+v", req.Volumes, req.Binds)
	}
	if req.Environment["LOG_LEVEL"] != "info" || req.Secrets["PLAIN"] != "flagged" || req.Secrets["QITS_RESOURCE_OLD_PASSWORD"] != "kept-password" || req.Environment["GONE"] != "" {
		t.Errorf("environment %v and %d secrets", req.Environment, len(req.Secrets))
	}
	// The certificate that the service has, whose content is not known here.
	if len(req.SecretFiles) != 2 || req.SecretFiles[0].Secret != "qits-tls-web-1-crt" || req.SecretFiles[0].Content != nil || req.Labels[domain.LabelCertificateSerial] != "66f2" {
		t.Errorf("files %+v, labels %v", req.SecretFiles, req.Labels)
	}

	// With a new one, its content.
	s.CertificateSerial = "77aa"
	s.Resources = []ResourceBinding{{Name: "certificate", Values: map[string]string{"SERIAL": "77aa"}, CertPEM: "crt", CertKey: "key"}}
	if req, err = d.definition(context.Background(), s, live); err != nil {
		t.Fatal(err)
	}
	if len(req.SecretFiles) != 2 || req.SecretFiles[0].Content == nil || *req.SecretFiles[0].Content != "crt" || *req.SecretFiles[1].Content != "key" || req.Labels[domain.LabelCertificateSerial] != "77aa" {
		t.Errorf("files %+v, labels %v", req.SecretFiles, req.Labels)
	}
	// A resource that a complete list does not have any more leaves with it.
	s.ResourcesComplete = true
	if req, err = d.definition(context.Background(), s, live); err != nil || req.Secrets["QITS_RESOURCE_OLD_PASSWORD"] != "" {
		t.Errorf("a resource that is gone stays: %v", err)
	}
	// Nothing is defined from a service that cannot be read.
	r.rules = append([]*scriptRule{{prefix: "service inspect --format {{range .Spec.TaskTemplate.ContainerSpec.Mounts}}", results: []scriptResult{fail("no answer")}}}, r.rules...)
	if _, err = d.definition(context.Background(), s, live); err == nil {
		t.Error("a definition without the live mounts")
	}
}

func TestMemoryInMebibytes(t *testing.T) {
	for limit, want := range map[string]int{"": 0, "512m": 512, "1g": 1024, "6291456": 6, "6291457b": 7, "2048k": 2} {
		if got, err := memoryMb(limit); err != nil || got != want {
			t.Errorf("%q is %d, %v, want %d", limit, got, err, want)
		}
	}
	if _, err := memoryMb("much"); err == nil {
		t.Error("an unreadable limit is accepted")
	}
}

// What a create would write and an update never adds is no part of the definition of a service that runs
// without it, or its tasks would be replaced by the move. The cases are services as they were found on the
// platform: the deployer before 2026-12-21 gave a service no alias of its own name, and one that became
// isolated kept its DNS servers.
func TestADefinitionKeepsWhatAnUpdateLeavesOfTheNetworkAndTheDNSServers(t *testing.T) {
	const live, own = "dev-qits-web", "dev-qits-web"
	servers := []string{"10.231.0.110", "185.12.64.1", "2a01:4ff:ff00::add:1", "2a01:4ff:ff00::add:2"}
	dns := `{"Nameservers":["` + strings.Join(servers, `","`) + `"]}`
	for name, c := range map[string]struct {
		networks, aliases string // of the live service
		change            func(s *ServiceSpec)
		want              []string
	}{
		"created without an alias": {networks: "net1\n", want: nil},
		"created with its name":    {networks: "net1\n", aliases: own + "\n", want: []string{own}},
		"renamed, the old address only": {networks: "net1\n", aliases: "dev-web\n",
			change: func(s *ServiceSpec) { s.RenamedFrom = "web" }, want: []string{"dev-web"}},
		"a declared alias, and another order": {networks: "net1\n", aliases: "web.internal\n" + own + "\n",
			change: func(s *ServiceSpec) { s.Aliases = append(s.Aliases, "web.internal") }, want: []string{"web.internal", own}},
		"a declared alias that is missing": {networks: "net1\n",
			change: func(s *ServiceSpec) { s.Aliases = append(s.Aliases, "web.internal") }, want: []string{own, "web.internal"}},
		"in another network": {networks: "net2\n", aliases: "x\n", want: []string{own}},
	} {
		t.Run(name, func(t *testing.T) {
			s := ServiceSpec{ServiceName: live, EnvironmentName: "dev", ApplicationName: "qits-web", DeploymentID: "d2", ImageRef: "r/web:2",
				Exposure: spec.ExposurePrivate, PlacementNetwork: "qits-private", Aliases: []string{own}}
			if c.change != nil {
				c.change(&s)
			}
			req, err := definer(t, definedFrom(live, c.networks, c.aliases, dns)).definition(context.Background(), s, live)
			if err != nil {
				t.Fatal(err)
			}
			if len(req.Networks) != 1 || req.Networks[0].Name != "qits-private" || !slices.Equal(req.Networks[0].Aliases, c.want) {
				t.Errorf("networks %+v, want the aliases %q", req.Networks, c.want)
			}
			if req.DNS == nil || req.DNS.Resolver == nil || req.DNS.Servers != nil {
				t.Errorf("a private service asks the resolver, not %+v", req.DNS)
			}
		})
	}

	isolated := ServiceSpec{ServiceName: live, EnvironmentName: "dev", ApplicationName: "qits-web", DeploymentID: "d2", ImageRef: "r/web:2",
		Exposure: spec.ExposureIsolated, Aliases: []string{own}}
	req, err := definer(t, definedFrom(live, "", "", dns)).definition(context.Background(), isolated, live)
	if err != nil {
		t.Fatal(err)
	}
	if req.Networks != nil || req.DNS == nil || req.DNS.Resolver != nil || !slices.Equal(req.DNS.Servers, servers) {
		t.Errorf("isolated: networks %+v, DNS %+v", req.Networks, req.DNS)
	}
	if req, err = definer(t, definedFrom(live, "", "", "null")).definition(context.Background(), isolated, live); err != nil || req.DNS != nil {
		t.Errorf("isolated without servers: DNS %+v, %v", req.DNS, err)
	}

	// What cannot be read is not guessed.
	private := isolated
	private.Exposure, private.PlacementNetwork = spec.ExposurePrivate, "qits-private"
	for query, s := range map[string]ServiceSpec{
		"service inspect --format {{range .Spec.TaskTemplate.Networks}}{{.Target}}": private,
		aliasQuery: private,
		"service inspect --format {{json .Spec.TaskTemplate.ContainerSpec.DNSConfig}}": isolated,
	} {
		r := definedFrom(live, "net1\n", "", dns)
		r.rules = append([]*scriptRule{{prefix: query, results: []scriptResult{fail("no answer")}}}, r.rules...)
		if _, err := definer(t, r).definition(context.Background(), s, live); err == nil {
			t.Errorf("a definition without an answer to %q", query)
		}
	}
}

func definer(t *testing.T, r *scriptRunner) *Driver {
	d := newTestDriver(t, r)
	d.UseNodes(&NodesHome{Homes: &homes.Homes{}})
	return d
}

// definedFrom is a docker with the service live, as far as a definition reads it.
func definedFrom(live, networks, aliases, dns string) *scriptRunner {
	return newScript().
		on("info ", ok("swarm-1\n")).
		on("service ls --filter label="+domain.LabelAppName+"=", ok("dev-qits-dns\n")).
		on("service ls -q", ok("id1\n")).
		on("service inspect --format {{.Spec.Name}}", ok(live+"\t{}\n")).
		on("service inspect --format {{.ID}} "+live, ok("id1\n")).
		on("service inspect --format {{range .Spec.TaskTemplate.ContainerSpec.", ok("")).
		on("service inspect --format {{range .Spec.TaskTemplate.Networks}}{{.Target}}", ok(networks)).
		on(aliasQuery, ok(aliases)).
		on("network inspect --format {{.Name}} net1", ok("qits-private\n")).
		on("network inspect --format {{.Name}} net2", ok("qits-net\n")).
		on("service inspect --format {{json .Spec.TaskTemplate.ContainerSpec.DNSConfig}}", ok(dns+"\n"))
}
