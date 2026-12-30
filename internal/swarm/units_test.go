package swarm

import (
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// baseSpec is a public service on the flat network, as the Java suite's spec() was.
func baseSpec() ServiceSpec {
	return ServiceSpec{
		ServiceName:      "dev-qits-gateway",
		EnvironmentID:    "env-id",
		EnvironmentName:  "dev",
		ApplicationID:    "app-id",
		ApplicationName:  "qits-gateway",
		DeploymentID:     "dep-id",
		CommitSha:        "abc1234",
		ImageRef:         "registry.qits.wohlben.eu/qits/qits-gateway:1",
		Exposure:         spec.ExposurePublic,
		PlacementNetwork: "qits-net",
	}
}

func tlsSpec() ServiceSpec {
	s := baseSpec()
	s.Access = AccessShape{Ingress: spec.IngressDirect, TLS: spec.TLSWildcard, ServedHosts: []string{"gw.qits.wohlben.eu"}}
	s.Resources = []ResourceBinding{{Name: domain.CertificateResource, Values: map[string]string{"SERIAL": "0A:1B"}, CertPEM: "CERT", CertKey: "KEY"}}
	return s
}

func TestKeptWhenUnstatedIsTheUpdatesOwnExemption(t *testing.T) {
	for _, k := range []string{
		"QITS_ENVIRONMENT", "QITS_APPLICATION", "QITS_VARIANT", "QITS_DOMAIN", "QITS_TRUST_ANCHORS",
		"OTEL_RESOURCE_ATTRIBUTES", "QUARKUS_OTEL_RESOURCE_ATTRIBUTES",
		"OTEL_SERVICE_NAME", "QUARKUS_OTEL_SERVICE_NAME", "QITS_RESOURCE_DB_URL", "QITS_RESOURCE_IDP_CLIENT_ID",
	} {
		if !KeptByDeployer(k) {
			t.Errorf("%s must be kept", k)
		}
	}
	for _, k := range []string{"QITS_RESOURCE_DB_MOVE", "CUSTOM", "QITS_TLS_CERT_FILE"} {
		if KeptByDeployer(k) {
			t.Errorf("%s must not be kept", k)
		}
	}
}

func TestTheNavigationLabelIsSlotLabelPositionAndSubpath(t *testing.T) {
	got := formatNavigationLabel([]spec.NavigationEntry{
		{Slot: "main", Label: "CI", Position: 10},
		{Slot: "admin", Label: "Builds", Position: 2, Subpath: "/builds"},
	})
	if got != "main.CI:10,admin.Builds:2=/builds" {
		t.Fatalf("got %q", got)
	}
	if formatNavigationLabel(nil) != "" {
		t.Fatal("empty")
	}
}

func TestAResolverIsDeclaredOrNamedInTheList(t *testing.T) {
	list := []string{"qits-dns"}
	if !isResolverApp("qits-dns", false, list) || !isResolverApp("custom", true, list) || isResolverApp("qits-ci", false, list) {
		t.Fatal("resolver classification")
	}
}

func TestTheHealthProbe(t *testing.T) {
	d := NewDriver(Config{})
	cases := []struct {
		name    string
		mutate  func(*ServiceSpec)
		hasCert bool
		want    string
	}{
		{"a declared path", func(s *ServiceSpec) { s.HealthPath = "/ci/q/health/ready" }, false,
			"curl -fsS http://localhost:8080/ci/q/health/ready || exit 1"},
		{"a health cmd replaces the probe", func(s *ServiceSpec) { s.HealthCmd = "pg_isready" }, false, "pg_isready"},
		{"a TLS service is probed over its served name", func(s *ServiceSpec) { *s = tlsSpec() }, true,
			"curl -fsS http://localhost:8080/q/health/ready && curl -fsSk --max-time 5 --resolve gw.qits.wohlben.eu:443:127.0.0.1 https://gw.qits.wohlben.eu/q/health/ready || exit 1"},
		{"the public host is probed for a handshake on the port its TLS listens on", func(s *ServiceSpec) {
			*s = tlsSpec()
			s.Access.PublicName = true
			s.Publishes = []spec.PublishSpec{{Published: "80", Target: 8080}, {Published: "443", Target: 8443, Protocol: "udp"}, {Published: "443", Target: 8443, Protocol: "tcp"}}
		}, true, "curl -fsS http://localhost:8080/q/health/ready && curl -sSk -o /dev/null --max-time 5 --resolve gw.qits.wohlben.eu:8443:127.0.0.1 https://gw.qits.wohlben.eu:8443/ || exit 1"},
		{"a TLS service without a certificate is probed on the plain port alone", func(s *ServiceSpec) { *s = tlsSpec() }, false,
			"curl -fsS http://localhost:8080/q/health/ready || exit 1"},
		{"a TLS service that serves no name", func(s *ServiceSpec) { *s = tlsSpec(); s.Access.ServedHosts = nil }, true,
			"curl -fsS http://localhost:8080/q/health/ready || exit 1"},
		{"settings that switch TLS off", func(s *ServiceSpec) {
			*s = tlsSpec()
			s.ExtraEnv = map[string]string{"QITS_INGRESS_TLS_ENABLED": "FALSE"}
		}, true, "curl -fsS http://localhost:8080/q/health/ready || exit 1"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := baseSpec()
			c.mutate(&s)
			if got := d.buildHealthCmd(s, c.hasCert); got != c.want {
				t.Fatalf("got  %q\nwant %q", got, c.want)
			}
		})
	}
}

func TestTheRepositoryIsAResourceAttributeOnlyWhenItIsKnown(t *testing.T) {
	d := NewDriver(Config{})
	otelOf := func(s ServiceSpec) []string {
		var got []string
		for _, kv := range d.StagedEnvVars(s, false) {
			if k, v, _ := strings.Cut(kv, "="); k == "OTEL_RESOURCE_ATTRIBUTES" || k == "QUARKUS_OTEL_RESOURCE_ATTRIBUTES" {
				got = append(got, v)
			}
		}
		if len(got) != 2 || got[0] != got[1] {
			t.Fatalf("both resource attribute variables, alike: %q", got)
		}
		return got
	}
	s := baseSpec()
	s.RepositoryID = " 0b7c4f9e-2d1a-4c3b-9e8f-1a2b3c4d5e6f "
	if got := otelOf(s)[0]; !strings.HasSuffix(got, ",qits.repository.id=0b7c4f9e-2d1a-4c3b-9e8f-1a2b3c4d5e6f") {
		t.Errorf("a uuid is stated unchanged: %q", got)
	}
	s.RepositoryID = "a,b=c d"
	if got := otelOf(s)[0]; !strings.HasSuffix(got, ",qits.repository.id=a%2Cb%3Dc%20d") || strings.Count(got, ",") != 3 {
		t.Errorf("a comma or an equals sign cannot add an attribute: %q", got)
	}
	for _, empty := range []string{"", "   "} {
		s.RepositoryID = empty
		if got := otelOf(s)[0]; strings.Contains(got, "qits.repository.id") {
			t.Errorf("an unknown repository is left out, never stated empty: %q", got)
		}
	}
}

func TestCanonicalSerialIsLowercaseHexWithoutLeadingZeros(t *testing.T) {
	cases := map[string]string{
		"00:AB:cd:01": "abcd01",
		"0A1B":        "a1b",
		"000":         "0",
		"":            "",
		"xyz":         "",
		"  0f-FF ":    "fff",
	}
	for in, want := range cases {
		if got := CanonicalSerial(in); got != want {
			t.Errorf("%q: got %q want %q", in, got, want)
		}
	}
}

func TestAnUnparseablePrivateNetworkSubnetFiltersTheVipAloneWithoutThrowing(t *testing.T) {
	got := FilterUpstreams([]string{"10.231.0.5", "10.231.0.8", "185.12.64.1"}, "10.231.0.5", "not-a-cidr")
	if !slices.Equal(got, []string{"10.231.0.8", "185.12.64.1"}) {
		t.Fatalf("got %v", got)
	}
	got = FilterUpstreams([]string{"10.231.0.8"}, "10.231.0.5", "")
	if !slices.Equal(got, []string{"10.231.0.8"}) {
		t.Fatalf("no subnet: %v", got)
	}
}

func TestPlanResolverMove(t *testing.T) {
	cases := []struct {
		name          string
		live, wanted  []string
		kind          ResolverMoveKind
		removals, add []string
	}{
		{"nothing wanted, nothing live", nil, nil, ResolverMoveNone, nil, nil},
		{"nothing wanted strips the live list", []string{"1.1.1.1"}, nil, ResolverMoveRolling, []string{"1.1.1.1"}, nil},
		{"the same list is no drift", []string{"10.231.0.5", "1.1.1.1"}, []string{"10.231.0.5", "1.1.1.1"}, ResolverMoveNone, nil, nil},
		{"the same servers with the vip first are no drift", []string{"10.231.0.5", "8.8.8.8", "1.1.1.1"}, []string{"10.231.0.5", "1.1.1.1", "8.8.8.8"}, ResolverMoveNone, nil, nil},
		{"the same set with the vip not first recreates", []string{"1.1.1.1", "10.231.0.5"}, []string{"10.231.0.5", "1.1.1.1"}, ResolverMoveRecreate, nil, nil},
		{"a move the sort keeps in order is a rolling delta", []string{"10.231.0.8", "185.12.64.1"}, []string{"10.231.0.12", "185.12.64.1"}, ResolverMoveRolling, []string{"10.231.0.8"}, []string{"10.231.0.12"}},
		{"a move the sort would reorder still recreates", []string{"10.231.0.5", "1.1.1.1"}, []string{"10.231.0.9", "1.1.1.1"}, ResolverMoveRecreate, []string{"10.231.0.5"}, []string{"10.231.0.9"}},
		{"nothing live is rolled onto when the vip sorts first", nil, []string{"10.231.0.5", "8.8.8.8"}, ResolverMoveRolling, nil, []string{"10.231.0.5", "8.8.8.8"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := PlanResolverMove(c.live, c.wanted)
			if p.Kind != c.kind || !slices.Equal(p.Removals, c.removals) || !slices.Equal(p.Additions, c.add) {
				t.Fatalf("got %+v", p)
			}
		})
	}
}

func TestOnlyAnAddressOfThePrivateNetworkIsAnOldResolver(t *testing.T) {
	d := NewDriver(Config{})
	for live, want := range map[string]bool{
		"10.231.0.8 185.12.64.1": true, "185.12.64.1 10.231.0.8": true,
		"10.231.0.12 185.12.64.1": false, "185.12.64.1 2a01:4ff:ff00::add:1": false, "": false,
	} {
		if got := d.HoldsOldResolver(strings.Fields(live), "10.231.0.12"); got != want {
			t.Errorf("%q: %v", live, got)
		}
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

func TestTheSecretNameFollowsTheSerialOrTheMaterial(t *testing.T) {
	for name, c := range map[string]struct {
		change func(*ServiceSpec)
		want   string
	}{
		"the serial of the binding": {func(*ServiceSpec) {}, "qits-tls-a1b-crt"},
		"that of the version when the binding has none": {func(s *ServiceSpec) {
			s.Resources[0].Values, s.CertificateSerial = map[string]string{}, "00FF"
		}, "qits-tls-ff-crt"},
		"a long serial is cut to forty": {func(s *ServiceSpec) {
			s.Resources[0].Values = map[string]string{"SERIAL": strings.Repeat("ab", 30)}
		}, "qits-tls-" + strings.Repeat("ab", 20) + "-crt"},
		"a digest of the material without any serial": {func(s *ServiceSpec) { s.Resources[0].Values = nil }, ""},
	} {
		s := tlsSpec()
		c.change(&s)
		pair, _, _ := certificateSecretsOf(s)
		if c.want != "" && pair.CertSecret != c.want || c.want == "" && len(pair.CertSecret) != len("qits-tls-")+16+len("-crt") || !strings.HasSuffix(pair.KeySecret, "-key") {
			t.Errorf("%s: %+v", name, pair)
		}
	}
	for name, change := range map[string]func(*ServiceSpec){
		"no TLS": func(s *ServiceSpec) { s.Access.TLS = "" }, "no certificate": func(s *ServiceSpec) { s.Resources = nil },
	} {
		s := tlsSpec()
		change(&s)
		if pair, _, _ := certificateSecretsOf(s); pair != (certSecretPair{}) {
			t.Errorf("%s: %+v", name, pair)
		}
	}
}

func TestAResolverIsMonitoredForAtLeastItsStartPeriod(t *testing.T) {
	d := NewDriver(Config{HealthStartPeriod: 120 * time.Second})
	s := baseSpec()
	if got := d.policyOf(s).monitor; got != 30*time.Second {
		t.Errorf("another service: %s", got)
	}
	s.ApplicationName = "qits-dns"
	if got := d.policyOf(s).monitor; got != 120*time.Second {
		t.Errorf("a resolver: %s", got)
	}
	d.Cfg.UpdateMonitor = 300 * time.Second
	if got := d.policyOf(s).monitor; got != 300*time.Second {
		t.Errorf("a longer monitor is kept: %s", got)
	}
}

func TestWhatOnlySomeServicesAreHanded(t *testing.T) {
	d := NewDriver(Config{PlatformDomain: "wohlben.eu", PostgresAdminPass: "pg-admin"})
	has := func(s ServiceSpec, want string) bool { return slices.Contains(d.StagedEnvVars(s, true), want) }
	plain := baseSpec()
	postgres, variant, outside := baseSpec(), baseSpec(), baseSpec()
	postgres.ApplicationName = "qits-oci-postgresql-private"
	variant.Variant, variant.ApplicationName = "canary", "qits-gateway-canary"
	outside.EnvironmentName, outside.EnvironmentID = "", ""
	for want, s := range map[string]ServiceSpec{
		"POSTGRES_PASSWORD=pg-admin": postgres, "QITS_VARIANT=canary": variant, "OTEL_SERVICE_NAME=qits-gateway-canary": variant,
		"QITS_TLS_CERT_FILE=/run/secrets/qits-tls.crt": tlsSpec(), "QITS_SERVED_HOSTS=gw.qits.wohlben.eu": tlsSpec(),
		"QITS_RESOURCE_CERTIFICATE_SERIAL=0A:1B": tlsSpec(),
		"OTEL_RESOURCE_ATTRIBUTES=service.version=abc1234,deployment.environment.name=platform,service.instance.id=dev-qits-gateway": outside,
	} {
		if !has(s, want) || has(plain, want) {
			t.Errorf("%s: %q; another service: %v", want, d.StagedEnvVars(s, true), has(plain, want))
		}
	}
	if !has(plain, "QITS_DOMAIN=wohlben.eu") || slices.ContainsFunc(NewDriver(Config{}).StagedEnvVars(plain, true), func(kv string) bool { return strings.HasPrefix(kv, "QITS_DOMAIN") }) {
		t.Error("the domain is in every service, and in none when it is not stated")
	}
	if slices.ContainsFunc(bookkeepingLabels(outside), func(l string) bool { return strings.HasPrefix(l, domain.LabelEnvironment+"=") }) {
		t.Error("a label for no environment")
	}
	for _, kv := range d.StagedEnvVars(tlsSpec(), true) {
		if strings.HasSuffix(kv, "=CERT") || strings.HasSuffix(kv, "=KEY") {
			t.Errorf("key material: %q", kv)
		}
	}
}

func TestAnImageIsNamedToTheRegistry(t *testing.T) {
	for ref, want := range map[string]string{
		"r.example.org/qits/a:1": "qits/a 1", "r.example.org:5000/qits/a:1": "qits/a 1", "r/qits/a": "qits/a latest", "r/a@sha256:ff": "a sha256:ff",
	} {
		if name, reference := splitImage(ref); name+" "+reference != want {
			t.Errorf("%s: %q %q", ref, name, reference)
		}
	}
	for _, c := range [][3]string{{"r:5000/a:1", "sha256:ff", "r:5000/a@sha256:ff"}, {"r:5000/a", "sha256:ff", "r:5000/a@sha256:ff"}, {"r/a:1", "", "r/a:1"}, {"r/a@sha256:1", "sha256:2", "r/a@sha256:1"}} {
		if got := WithDigest(c[0], c[1]); got != c[2] {
			t.Errorf("%s: %s, want %s", c[0], got, c[2])
		}
	}
}

func TestTaskOfLiveAndStandingMatchByDeployment(t *testing.T) {
	strPtr := func(s string) *string { return &s }
	inspectWith := func(dep string) *nodescontrol.Inspect {
		var ins nodescontrol.Inspect
		if dep != "" {
			ins.Spec.TaskTemplate.ContainerSpec.Labels = map[string]string{domain.LabelDeployment: dep}
		}
		return &ins
	}

	t.Run("taskOfLive", func(t *testing.T) {
		svc := nodescontrol.Service{
			Live:    &nodescontrol.Live{Image: "img:1", Labels: map[string]string{domain.LabelDeployment: "dep-2"}},
			Inspect: inspectWith("dep-2"),
		}
		if taskOfLive(svc, nodescontrol.Task{Image: "img:1", Deployment: strPtr("dep-1")}) {
			t.Error("same image with different deployment should not match")
		}
		if !taskOfLive(svc, nodescontrol.Task{Image: "img:other", Deployment: strPtr("dep-2")}) {
			t.Error("matching deployment should match")
		}

		// Kept deployment: Live.Labels is dep-3, ContainerSpec.Labels stays on dep-1.
		kept := nodescontrol.Service{
			Live:    &nodescontrol.Live{Image: "img:1", Labels: map[string]string{domain.LabelDeployment: "dep-3"}},
			Inspect: inspectWith("dep-1"),
		}
		if !taskOfLive(kept, nodescontrol.Task{Image: "img:1", Deployment: strPtr("dep-1")}) {
			t.Error("kept deployment should match task carrying template deployment")
		}
		if taskOfLive(kept, nodescontrol.Task{Image: "img:1", Deployment: strPtr("dep-3")}) {
			t.Error("kept deployment should prefer ContainerSpec deployment over Live label")
		}

		// Inspect == nil falls back to Live.Labels.
		noInspect := nodescontrol.Service{
			Live: &nodescontrol.Live{Image: "img:1", Labels: map[string]string{domain.LabelDeployment: "dep-2"}},
		}
		if !taskOfLive(noInspect, nodescontrol.Task{Image: "img:1", Deployment: strPtr("dep-2")}) {
			t.Error("nil Inspect should fall back to Live.Labels")
		}
		if taskOfLive(noInspect, nodescontrol.Task{Image: "img:1", Deployment: strPtr("dep-1")}) {
			t.Error("nil Inspect should reject mismatched deployment via Live.Labels")
		}

		// Nil task deployment falls back to sameImage.
		if !taskOfLive(svc, nodescontrol.Task{Image: "img:1", Deployment: nil}) {
			t.Error("nil task deployment should fall back to sameImage (match)")
		}
		if taskOfLive(svc, nodescontrol.Task{Image: "img:0", Deployment: nil}) {
			t.Error("nil task deployment should fall back to sameImage (mismatch)")
		}

		// Empty service deployment falls back to sameImage.
		noDep := nodescontrol.Service{Live: &nodescontrol.Live{Image: "img:1"}}
		if !taskOfLive(noDep, nodescontrol.Task{Image: "img:1", Deployment: strPtr("dep-1")}) {
			t.Error("empty service deployment should fall back to sameImage")
		}
	})

	t.Run("standing", func(t *testing.T) {
		// Failed update whose predecessor task still runs with the same image:
		// must not count as running the live (failed) deployment.
		failed := nodescontrol.Service{
			ID:      "svc-1",
			State:   "running",
			Result:  &nodescontrol.Result{Operation: nodescontrol.OperationDeploy, Deployment: strPtr("2026-02"), Outcome: nodescontrol.OutcomeRolledBack},
			Live:    &nodescontrol.Live{Image: "img:1", Labels: map[string]string{domain.LabelDeployment: "2026-02"}},
			Inspect: inspectWith("2026-02"),
			Tasks:   []nodescontrol.Task{{Wanted: "running", State: "running", Image: "img:1", Deployment: strPtr("2026-01")}},
		}
		if got, err := standing(failed, "2026-01", "2026-02"); err == nil || got != StandingFailed {
			t.Fatalf("rolled-back with only predecessor task running same image: got (%v, %v), want unknown error", got, err)
		}

		// Service reverted to before (which itself was a kept deployment from 2026-00):
		// task carries 2026-00, Live.Labels carries 2026-01, ContainerSpec carries 2026-00 -> StandingBefore.
		keptBefore := nodescontrol.Service{
			ID:      "svc-1",
			State:   "running",
			Result:  &nodescontrol.Result{Operation: nodescontrol.OperationDeploy, Deployment: strPtr("2026-02"), Outcome: nodescontrol.OutcomeRolledBack},
			Live:    &nodescontrol.Live{Image: "img:1", Labels: map[string]string{domain.LabelDeployment: "2026-01"}},
			Inspect: inspectWith("2026-00"),
			Tasks:   []nodescontrol.Task{{Wanted: "running", State: "running", Image: "img:1", Deployment: strPtr("2026-00")}},
		}
		if got, err := standing(keptBefore, "2026-01", "2026-02"); err != nil || got != StandingBefore {
			t.Fatalf("kept deployment before: got (%v, %v), want (StandingBefore, nil)", got, err)
		}
	})
}
