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
	if req.DNS == nil || req.DNS.Resolver != (nodescontrol.Resolver{Service: "dev-qits-dns", Network: "qits-private"}) {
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
