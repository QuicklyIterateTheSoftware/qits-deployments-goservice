package swarm

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

const (
	envQuery     = "service inspect --format {{range .Spec.TaskTemplate.ContainerSpec.Env}}{{println .}}{{end}} "
	secretsQuery = "service inspect --format {{range .Spec.TaskTemplate.ContainerSpec.Secrets}}{{.SecretName}}|{{.File.Name}}{{println}}{{end}} "
	mountsQuery  = "service inspect --format {{range .Spec.TaskTemplate.ContainerSpec.Mounts}}{{.Source}}|{{.Target}}{{println}}{{end}} "
	netsQuery    = "service inspect --format {{range .Spec.TaskTemplate.Networks}}{{.Target}}\n{{end}} "
	idQuery      = "service inspect --format {{.ID}} "
	statusQuery  = "service inspect --format " + updateStatusFormat + " "
	drainQuery   = "ps --quiet --filter label=com.docker.swarm.service.name="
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
		ImageRef:         image,
		Exposure:         spec.ExposurePublic,
		PlacementNetwork: "qits-net",
	}
}

func privateSpec() ServiceSpec {
	s := baseSpec()
	s.ServiceName = "dev-qits-ci"
	s.ApplicationName = "qits-ci"
	s.Exposure = spec.ExposurePrivate
	s.PlacementNetwork = "qits-private"
	return s
}

func tlsSpec() ServiceSpec {
	s := baseSpec()
	s.Access = AccessShape{Ingress: spec.IngressDirect, TLS: spec.TLSWildcard, ServedHosts: []string{"gw.qits.wohlben.eu"}}
	s.Resources = []ResourceBinding{{Name: domain.CertificateResource, Values: map[string]string{"SERIAL": "0A:1B"}, CertPEM: "CERT", CertKey: "KEY"}}
	return s
}

// liveService scripts an existing service: its id, env, secrets, mounts and attached networks
// (network ids are their own names).
func liveService(r *scriptRunner, name, env, secrets, mounts string, nets ...string) *scriptRunner {
	r.on(idQuery+name, ok("svc-id\n")).
		on(envQuery+name, ok(env)).
		on(secretsQuery+name, ok(secrets)).
		on(mountsQuery+name, ok(mounts)).
		on(netsQuery+name, ok(strings.Join(nets, "\n")))
	for _, n := range nets {
		r.on("network inspect --format {{.Name}} "+n, ok(n))
	}
	return r
}

func absentService(r *scriptRunner, name string) *scriptRunner {
	return r.on(idQuery+name, fail("Error: no such service: "+name))
}

func createArgv(d *Driver, s ServiceSpec) []string {
	return d.buildCreateArgv(s, s.ServiceName, certSecretPair{}, nil, nil)
}

func updateArgv(d *Driver, s ServiceSpec, liveEnv map[string]string) []string {
	return d.buildUpdateArgv(s, s.ServiceName, liveEnv, nil, nil, map[string]bool{s.PlacementNetwork: true}, certSecretPair{}, ResolverMovePlan{})
}

// --- the create argv --------------------------------------------------------------------------------

func TestAFreshServiceDeclaresItsWholeMembershipTheHealthGateAndTheUpdatePolicy(t *testing.T) {
	d := newTestDriver(t, newScript())
	got := createArgv(d, baseSpec())
	otel := "service.version=abc1234,deployment.environment.name=dev,service.instance.id=dev-qits-gateway"
	want := []string{
		"service", "create", "--detach", "--name", "dev-qits-gateway", "--replicas", "1", "--no-resolve-image",
		"--network", "qits-net",
		"--restart-condition", "any", "--init",
		"--label", "qits.platform.deployments.environment=env-id", "--container-label", "qits.platform.deployments.environment=env-id",
		"--label", "qits.platform.deployments.application=app-id", "--container-label", "qits.platform.deployments.application=app-id",
		"--label", "qits.platform.deployments.deployment=dep-id", "--container-label", "qits.platform.deployments.deployment=dep-id",
		"--label", "qits.platform.deployments.available-on-env=false", "--container-label", "qits.platform.deployments.available-on-env=false",
		"--label", "qits.platform.deployments.app-name=qits-gateway", "--container-label", "qits.platform.deployments.app-name=qits-gateway",
		"--label", "qits.platform.deployments.exposure=public",
		"--label", "qits.platform.deployments.placement=qits-net",
		"--label", "qits.platform.deployments.hosts=",
		"--label", "qits.platform.deployments.routes=",
		"--label", "qits.platform.deployments.upstream-port=8080",
		"--health-cmd", "curl -fsS http://localhost:8080/q/health/ready || exit 1",
		"--health-interval", "3s", "--health-retries", "3", "--health-start-period", "60s",
		"--update-order", "start-first", "--update-parallelism", "1", "--rollback-order", "start-first",
		"--update-monitor", "30s", "--update-failure-action", "rollback", "--stop-grace-period", "30s",
		"--env", "QITS_ENVIRONMENT=dev", "--env", "QITS_APPLICATION=qits-gateway",
		"--env", "OTEL_RESOURCE_ATTRIBUTES=" + otel, "--env", "QUARKUS_OTEL_RESOURCE_ATTRIBUTES=" + otel,
		"--env", "OTEL_SERVICE_NAME=qits-gateway", "--env", "QUARKUS_OTEL_SERVICE_NAME=qits-gateway",
		image,
	}
	if !slices.Equal(got, want) {
		t.Fatalf("create argv\n got: %q\nwant: %q", got, want)
	}
}

func TestEveryContainerIsToldThePlatformsDomainAndTheTrustAnchorsRightAfterIt(t *testing.T) {
	d := newTestDriver(t, newScript(), func(c *Config) { c.PlatformDomain = "wohlben.eu" })
	s := baseSpec()
	s.TrustAnchorsPEM = "-----BEGIN CERTIFICATE-----\nX\n-----END CERTIFICATE-----"
	envs := valuesOf(createArgv(d, s), "--env")
	if envs[2] != "QITS_DOMAIN=wohlben.eu" || envs[3] != "QITS_TRUST_ANCHORS="+s.TrustAnchorsPEM {
		t.Fatalf("envs %q", envs)
	}
}

func TestAnInstallationThatHasStatedNoDomainWritesNoVariableAndNotAnEmptyOne(t *testing.T) {
	d := newTestDriver(t, newScript())
	for _, e := range valuesOf(createArgv(d, baseSpec()), "--env") {
		if strings.HasPrefix(e, "QITS_DOMAIN") || strings.HasPrefix(e, "QITS_TRUST_ANCHORS") {
			t.Fatalf("unexpected %q", e)
		}
	}
}

func TestThePrivatePostgresIsHandedTheDeployersOwnAdminPasswordAndNothingElseIs(t *testing.T) {
	d := newTestDriver(t, newScript(), func(c *Config) { c.PostgresAdminPass = "pg-admin" })
	s := baseSpec()
	s.ApplicationName = "qits-oci-postgresql-private"
	if !slices.Contains(valuesOf(createArgv(d, s), "--env"), "POSTGRES_PASSWORD=pg-admin") {
		t.Fatal("the private postgres gets the password")
	}
	if slices.ContainsFunc(valuesOf(createArgv(d, baseSpec()), "--env"), func(e string) bool { return strings.HasPrefix(e, "POSTGRES_PASSWORD") }) {
		t.Fatal("nothing else does")
	}
}

func TestAVariantsContainerIsToldWhichVariantItIsOnCreateAndOnUpdate(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := baseSpec()
	s.Variant = "canary"
	s.ApplicationName = "qits-gateway-canary"
	if !slices.Contains(valuesOf(createArgv(d, s), "--env"), "QITS_VARIANT=canary") {
		t.Fatal("create")
	}
	upd := updateArgv(d, s, map[string]string{"QITS_VARIANT": "canary"})
	if !slices.Contains(valuesOf(upd, "--env-add"), "QITS_VARIANT=canary") || slices.Contains(valuesOf(upd, "--env-rm"), "QITS_VARIANT") {
		t.Fatalf("update keeps the variant variable: %q", upd)
	}
	if !slices.Contains(valuesOf(createArgv(d, s), "--env"), "OTEL_SERVICE_NAME=qits-gateway-canary") {
		t.Fatal("a variant's telemetry is named after the variant's own application")
	}
	if slices.ContainsFunc(valuesOf(createArgv(d, baseSpec()), "--env"), func(e string) bool { return strings.HasPrefix(e, "QITS_VARIANT") }) {
		t.Fatal("a main deployment carries no variant variable at all")
	}
}

func TestAServiceOutsideAnEnvironmentIsReportedAsThePlatform(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := baseSpec()
	s.EnvironmentName = ""
	s.EnvironmentID = ""
	argv := createArgv(d, s)
	envs := valuesOf(argv, "--env")
	if envs[0] != "QITS_APPLICATION=qits-gateway" || !strings.Contains(envs[1], "deployment.environment.name=platform") {
		t.Fatalf("envs %q", envs)
	}
	if slices.ContainsFunc(valuesOf(argv, "--label"), func(l string) bool { return strings.HasPrefix(l, domain.LabelEnvironment) }) {
		t.Fatal("no environment label without an environment")
	}
}

func TestADeclaredAliasRidesTheNetworksAttachment(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := baseSpec()
	s.Aliases = []string{"dev-qits-gateway", "gateway"}
	argv := createArgv(d, s)
	if !slices.Equal(valuesOf(argv, "--network"), []string{"name=qits-net,alias=dev-qits-gateway,alias=gateway"}) {
		t.Fatalf("networks %q", valuesOf(argv, "--network"))
	}
}

func TestAnIsolatedServiceIsCreatedOnNoNetwork(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := baseSpec()
	s.Exposure = spec.ExposureIsolated
	s.Aliases = []string{"x"}
	argv := createArgv(d, s)
	if valuesOf(argv, "--network") != nil {
		t.Fatalf("networks %q", argv)
	}
	labels := valuesOf(argv, "--label")
	if !slices.Contains(labels, domain.LabelExposure+"=isolated") || slices.ContainsFunc(labels, func(l string) bool { return strings.HasPrefix(l, domain.LabelPlacement) }) {
		t.Fatalf("labels %q", labels)
	}
	// The update removes a placement label that no longer applies.
	if !slices.Contains(valuesOf(updateArgv(d, s, nil), "--label-rm"), domain.LabelPlacement) {
		t.Fatal("placement label removed on update")
	}
}

func TestASpecThatNamesNoExposureIsPublic(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := baseSpec()
	s.Exposure = ""
	if !slices.Contains(valuesOf(createArgv(d, s), "--label"), domain.LabelExposure+"=public") {
		t.Fatal("public by default")
	}
}

func TestADeclaredVolumeIsMountedByTheCreateAndReadOnlySurvives(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := baseSpec()
	s.EnvironmentName = "dev-two"
	s.ApplicationName = "qits-oci-postgresql"
	s.Volumes = []spec.VolumeSpec{
		{Scope: spec.VolumePrivate, Name: "data", Target: "/var/lib/postgresql/data"},
		{Scope: spec.VolumeShared, Name: "qits-docs", Target: "/docs", ReadOnly: true},
		{Scope: spec.VolumeShared, Name: "dupe", Target: "/docs"},
	}
	s.Binds = []spec.BindSpec{
		{Source: "/srv/conf", Target: "/docs"},
		{Source: "/srv/conf", Target: "/conf", ReadOnly: true},
	}
	got := valuesOf(createArgv(d, s), "--mount")
	want := []string{
		"type=volume,source=qits-oci-postgresql-data,target=/var/lib/postgresql/data",
		"type=volume,source=qits-docs,target=/docs,readonly",
		"type=bind,source=/srv/conf,target=/conf,readonly",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("a declared volume and a bind for one target render exactly one flag:\n got %q\nwant %q", got, want)
	}
}

func socketHere(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "docker.sock")
	if err := os.WriteFile(p, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	socketStatPath = p
	return strconv.Itoa(os.Getgid())
}

func TestASocketBindEarnsTheSocketsGroupAndNothingElseDoes(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := baseSpec()
	s.Binds = []spec.BindSpec{{Source: "/var/run/docker.sock", Target: "/var/run/docker.sock"}, {Source: "/srv", Target: "/srv"}}
	if got := valuesOf(createArgv(d, s), "--group"); got != nil {
		t.Fatalf("a socket that cannot be read adds no group: %q", got)
	}
	gid := socketHere(t)
	if got := valuesOf(createArgv(d, s), "--group"); !slices.Equal(got, []string{gid}) {
		t.Fatalf("groups %q", got)
	}
	s.Binds = []spec.BindSpec{{Source: "/srv", Target: "/srv"}}
	if got := valuesOf(createArgv(d, s), "--group"); got != nil {
		t.Fatalf("a bind of anything but the socket earns no group: %q", got)
	}
}

func TestGrantedCapabilitiesMemoryAndSysctlsReachTheCreateAndAreRestatedOnTheUpdate(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := baseSpec()
	s.CapAdd = []string{"NET_ADMIN", "NET_BIND_SERVICE"}
	s.Memory = "256m"
	s.Sysctls = []string{"net.ipv4.ip_forward=1"}
	c := createArgv(d, s)
	if !slices.Equal(valuesOf(c, "--cap-add"), s.CapAdd) || !slices.Equal(valuesOf(c, "--limit-memory"), []string{"256m"}) ||
		!slices.Equal(valuesOf(c, "--sysctl"), s.Sysctls) {
		t.Fatalf("create %q", c)
	}
	u := updateArgv(d, s, nil)
	if !slices.Equal(valuesOf(u, "--cap-add"), s.CapAdd) || !slices.Equal(valuesOf(u, "--limit-memory"), []string{"256m"}) ||
		!slices.Equal(valuesOf(u, "--sysctl-add"), s.Sysctls) {
		t.Fatalf("update %q", u)
	}
	plain := createArgv(d, baseSpec())
	for _, f := range []string{"--cap-add", "--limit-memory", "--sysctl"} {
		mustNotContain(t, plain, f)
	}
}

func TestADeclaredStopGraceAndUpdateOrderReachBothTheCreateAndTheUpdate(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := baseSpec()
	s.StopGracePeriod = 570 * time.Second
	s.UpdateOrder = spec.UpdateOrderStopFirst
	s.Replicas = 3
	for _, argv := range [][]string{createArgv(d, s), updateArgv(d, s, nil)} {
		if !slices.Equal(valuesOf(argv, "--stop-grace-period"), []string{"570s"}) ||
			!slices.Equal(valuesOf(argv, "--update-order"), []string{"stop-first"}) ||
			!slices.Equal(valuesOf(argv, "--rollback-order"), []string{"stop-first"}) ||
			!slices.Equal(valuesOf(argv, "--replicas"), []string{"3"}) {
			t.Fatalf("argv %q", argv)
		}
	}
}

func TestTheCredentialRidesBothArgvsOnlyWhenTheKeySaysSo(t *testing.T) {
	d := newTestDriver(t, newScript())
	mustNotContain(t, createArgv(d, baseSpec()), "--with-registry-auth")
	mustNotContain(t, updateArgv(d, baseSpec(), nil), "--with-registry-auth")
	d.Cfg.RegistryAuth = true
	mustContain(t, createArgv(d, baseSpec()), "--no-resolve-image", "--with-registry-auth")
	mustContain(t, updateArgv(d, baseSpec(), nil), "--with-registry-auth")
}

func TestPublishesAndExtrasAreRenderedInSwarmsOwnSpelling(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := baseSpec()
	s.Publishes = []spec.PublishSpec{{Published: "443", Target: 8443}, {Published: "47812", Target: 47812, Protocol: "udp"}}
	s.ExtraEnv = map[string]string{"ZED": "z", "ALPHA": "a"}
	argv := createArgv(d, s)
	if !slices.Equal(valuesOf(argv, "--publish"), []string{
		"published=443,target=8443,protocol=tcp,mode=host",
		"published=47812,target=47812,protocol=udp,mode=host",
	}) {
		t.Fatalf("publishes %q", valuesOf(argv, "--publish"))
	}
	envs := valuesOf(argv, "--env")
	if !slices.Equal(envs[len(envs)-2:], []string{"ALPHA=a", "ZED=z"}) {
		t.Fatalf("extras are appended last, sorted: %q", envs)
	}
	s.PublishMode = spec.PublishModeIngress
	if !strings.HasSuffix(valuesOf(createArgv(d, s), "--publish")[0], "mode=ingress") {
		t.Fatal("an ingress service hands its port to the routing mesh")
	}
}

func TestEveryServiceIsLabelledWithItsPlacementAndRoutesOnTheServiceOnly(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := baseSpec()
	s.Routing = RouteLabels{
		Hosts: []string{"gw", "gateway"}, Routes: []string{"/gw", "/api"}, UpstreamPort: 9000, ApiDocs: "/q/openapi",
		Navigation: []spec.NavigationEntry{{Slot: "main", Label: "Gateway", Position: 1}},
	}
	s.Access.TakesHostFrom = "qits-landing"
	argv := createArgv(d, s)
	labels := valuesOf(argv, "--label")
	for _, want := range []string{
		domain.LabelHosts + "=gw,gateway", domain.LabelRoutes + "=/gw,/api", domain.LabelUpstreamPort + "=9000",
		domain.LabelApiDocs + "=/q/openapi", domain.LabelNavigation + "=main.Gateway:1", domain.LabelTakesHostFrom + "=qits-landing",
	} {
		if !slices.Contains(labels, want) {
			t.Errorf("missing label %q", want)
		}
		if slices.Contains(valuesOf(argv, "--container-label"), want) {
			t.Errorf("%q must be the service's alone", want)
		}
	}
}

func TestAnUpdateAddsTheLabelsAndRemovesAnOptionalOneTheSpecNoLongerStates(t *testing.T) {
	d := newTestDriver(t, newScript())
	rm := valuesOf(updateArgv(d, baseSpec(), nil), "--label-rm")
	want := []string{
		domain.LabelTaskDeployment, // the tasks an update starts are its own (qits-4730)
		domain.LabelApiDocs, domain.LabelNavigation, domain.LabelIngress,
		domain.LabelTLS, domain.LabelCertificateReload, domain.LabelServedHosts, domain.LabelCertificateSerial,
		domain.LabelPublicName, domain.LabelPublicClaims, domain.LabelTrustAnchors, domain.LabelTakesHostFrom,
	}
	if !slices.Equal(rm, want) {
		t.Fatalf("label-rm\n got %q\nwant %q", rm, want)
	}
	add := valuesOf(updateArgv(d, baseSpec(), nil), "--label-add")
	if !slices.Contains(add, domain.LabelExposure+"=public") || !slices.Contains(add, domain.LabelDeployment+"=dep-id") {
		t.Fatalf("label-add %q", add)
	}
	if !slices.Contains(valuesOf(updateArgv(d, baseSpec(), nil), "--container-label-add"), domain.LabelDeployment+"=dep-id") {
		t.Fatal("bookkeeping labels reach the task container on update too")
	}
}

func TestThePublicNameServiceIsHandedItsClaimTableAndBothDigestsAsLabels(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := baseSpec()
	s.Access.PublicName = true
	s.PublicClaimTableJSON = `{"claims":[]}`
	s.PublicClaimDigest = "sha256:claims"
	s.TrustAnchorsDigest = "sha256:anchors"
	argv := createArgv(d, s)
	labels := valuesOf(argv, "--label")
	for _, want := range []string{domain.LabelPublicName + "=true", domain.LabelPublicClaims + "=sha256:claims", domain.LabelTrustAnchors + "=sha256:anchors"} {
		if !slices.Contains(labels, want) {
			t.Errorf("missing %q", want)
		}
	}
	if !slices.Contains(valuesOf(argv, "--env"), `QITS_PUBLIC_CLAIM_TABLE={"claims":[]}`) {
		t.Fatal("table env")
	}

	// The table is the deployer's own, so an update without one keeps it.
	s.PublicClaimTableJSON, s.PublicClaimDigest, s.TrustAnchorsDigest = "", "", ""
	u := updateArgv(d, s, map[string]string{"QITS_PUBLIC_CLAIM_TABLE": "{}"})
	if slices.Contains(valuesOf(u, "--env-rm"), "QITS_PUBLIC_CLAIM_TABLE") || slices.Contains(valuesOf(u, "--label-rm"), domain.LabelPublicClaims) {
		t.Fatalf("kept: %q", u)
	}

	// No other service is handed a table even if one is supplied.
	o := baseSpec()
	o.PublicClaimTableJSON = "{}"
	if slices.ContainsFunc(valuesOf(createArgv(d, o), "--env"), func(e string) bool { return strings.HasPrefix(e, "QITS_PUBLIC_CLAIM_TABLE") }) {
		t.Fatal("only the public-name service")
	}
}

// --- TLS ---------------------------------------------------------------------------------------------

func TestATlsServiceIsLabelledAndHandedItsCertificateAsSecretsNeverAsKeyMaterial(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := tlsSpec()
	s.Access.CertificateReload = spec.CertReloadMemory
	s.CertificateSerial = "0A:1B"
	argv := d.buildCreateArgv(s, s.ServiceName, certSecretPair{CertSecret: "qits-tls-a1b-crt", KeySecret: "qits-tls-a1b-key"}, nil, nil)
	if !slices.Equal(valuesOf(argv, "--secret"), []string{
		"source=qits-tls-a1b-crt,target=qits-tls.crt,uid=0,gid=0,mode=0440",
		"source=qits-tls-a1b-key,target=qits-tls.key,uid=0,gid=0,mode=0440",
	}) {
		t.Fatalf("secrets %q", valuesOf(argv, "--secret"))
	}
	labels := valuesOf(argv, "--label")
	for _, want := range []string{domain.LabelIngress + "=direct", domain.LabelTLS + "=wildcard", domain.LabelCertificateReload + "=memory",
		domain.LabelServedHosts + "=gw.qits.wohlben.eu", domain.LabelCertificateSerial + "=0A:1B"} {
		if !slices.Contains(labels, want) {
			t.Errorf("missing %q", want)
		}
	}
	envs := valuesOf(argv, "--env")
	for _, want := range []string{"QITS_TLS_CERT_FILE=/run/secrets/qits-tls.crt", "QITS_TLS_KEY_FILE=/run/secrets/qits-tls.key",
		"QITS_SERVED_HOSTS=gw.qits.wohlben.eu", "QITS_RESOURCE_CERTIFICATE_SERIAL=0A:1B"} {
		if !slices.Contains(envs, want) {
			t.Errorf("missing env %q", want)
		}
	}
	for _, e := range envs {
		if strings.Contains(e, "CERT") && strings.HasSuffix(e, "=CERT") || strings.HasSuffix(e, "=KEY") {
			t.Errorf("key material in env: %q", e)
		}
	}
}

func TestAServiceThatNoLongerStatesTheReloadOrNamesLosesTheLabels(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := tlsSpec()
	s.Access.ServedHosts = nil
	rm := valuesOf(updateArgv(d, s, nil), "--label-rm")
	if !slices.Contains(rm, domain.LabelCertificateReload) || !slices.Contains(rm, domain.LabelServedHosts) {
		t.Fatalf("label-rm %q", rm)
	}
	if slices.Contains(rm, domain.LabelCertificateSerial) {
		t.Fatal("an update without a fetched certificate keeps the serial label")
	}
	s.Access.TLS = spec.TLSOwn
	if !slices.Contains(valuesOf(updateArgv(d, s, nil), "--label-add"), domain.LabelTLS+"=own") {
		t.Fatal("tls own")
	}
}

func TestApplyCreatesTheSecretsFromStdinWithTheirSerial(t *testing.T) {
	r := absentService(newScript().on("secret inspect", fail("no such secret")), "dev-qits-gateway")
	d := newTestDriver(t, r)
	if out, err := d.Apply(context.Background(), tlsSpec()); err != nil || out != ApplyApplied {
		t.Fatalf("%v %v", out, err)
	}
	creates := r.matching("secret create")
	if len(creates) != 2 {
		t.Fatalf("calls %v", r.joined())
	}
	if !slices.Equal(creates[0], []string{"secret", "create", "--label", domain.LabelCertificateSerial + "=0A:1B", "qits-tls-a1b-crt", "-"}) {
		t.Fatalf("cert create %q", creates[0])
	}
	var stdins []string
	for _, c := range r.calls {
		if c.stdin != "" {
			stdins = append(stdins, c.stdin)
		}
	}
	if !slices.Equal(stdins, []string{"CERT", "KEY"}) {
		t.Fatalf("the material travels on stdin only: %q", stdins)
	}
	for _, c := range r.calls {
		for _, a := range c.args {
			if a == "CERT" || a == "KEY" {
				t.Fatalf("a binding never prints its secret values: %v", c.args)
			}
		}
	}
	create := r.only(t, "service create")
	mustContain(t, create, "--secret", "source=qits-tls-a1b-crt,target=qits-tls.crt,uid=0,gid=0,mode=0440")
}

func TestAHeldCertificateIsHandedAgainFromItsSecrets(t *testing.T) {
	r := absentService(newScript().on("secret inspect", ok("sid\n")), "dev-qits-gateway")
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), tlsSpec()); err != nil {
		t.Fatal(err)
	}
	if r.count("secret create") != 0 {
		t.Fatal("existing secrets are reused")
	}
}

func TestTheSecretNameFollowsTheSerialOrTheMaterial(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*ServiceSpec)
		want   string
	}{
		{"the spec's serial when the binding has none", func(s *ServiceSpec) {
			s.Resources[0].Values = map[string]string{}
			s.CertificateSerial = "00FF"
		}, "qits-tls-ff-crt"},
		{"a digest of the material without any serial", func(s *ServiceSpec) { s.Resources[0].Values = nil }, ""},
		{"a long serial is cut to forty", func(s *ServiceSpec) {
			s.Resources[0].Values = map[string]string{"SERIAL": strings.Repeat("ab", 30)}
		}, "qits-tls-" + strings.Repeat("ab", 20) + "-crt"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newScript().on("secret inspect", ok("sid"))
			d := newTestDriver(t, r)
			s := tlsSpec()
			c.mutate(&s)
			pair, err := d.ensureCertificateSecrets(context.Background(), s)
			if err != nil {
				t.Fatal(err)
			}
			if c.want != "" && pair.CertSecret != c.want {
				t.Fatalf("got %q", pair.CertSecret)
			}
			if c.want == "" && (len(pair.CertSecret) != len("qits-tls-")+16+len("-crt") || !strings.HasSuffix(pair.KeySecret, "-key")) {
				t.Fatalf("got %+v", pair)
			}
		})
	}
}

func TestNoSecretsWithoutTlsOrWithoutACertificate(t *testing.T) {
	r := newScript()
	d := newTestDriver(t, r)
	s := tlsSpec()
	s.Access.TLS = spec.TLSNone
	if pair, err := d.ensureCertificateSecrets(context.Background(), s); err != nil || pair.CertSecret != "" {
		t.Fatalf("%+v %v", pair, err)
	}
	s = tlsSpec()
	s.Resources[0].CertKey = ""
	if pair, err := d.ensureCertificateSecrets(context.Background(), s); err != nil || pair.CertSecret != "" {
		t.Fatalf("a held certificate whose material is gone is deployed without one: %+v %v", pair, err)
	}
	if len(r.calls) != 0 {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestASecretThatCannotBeMadeRefusesTheDeployment(t *testing.T) {
	r := newScript().on("secret inspect", fail("")).on("secret create", fail("rpc error: denied"))
	d := newTestDriver(t, r)
	_, err := d.Apply(context.Background(), tlsSpec())
	if err == nil || !strings.Contains(err.Error(), "denied") || r.count("service create")+r.count("service update")+r.count("service rm") != 0 {
		t.Fatalf("got %v, calls %v", err, r.joined())
	}
	r = newScript().on("secret inspect", fail("")).on("secret create", ok(""), runErr("exec"))
	d = newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), tlsSpec()); err == nil || err.Error() != "exec" {
		t.Fatalf("the key secret's failure refuses too: %v", err)
	}
	r = absentService(newScript().on("secret inspect", fail("")).on("secret create", fail("secret already exists")), "dev-qits-gateway")
	d = newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), tlsSpec()); err != nil {
		t.Fatalf("a racing create is fine: %v", err)
	}
	r = newScript().on("secret inspect", fail(""))
	d = newTestDriver(t, r)
	s := tlsSpec()
	s.Resources[0].Values = nil
	if err := d.ensureSecret(context.Background(), "n", "", "c"); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(r.only(t, "secret create"), []string{"secret", "create", "n", "-"}) {
		t.Fatal("no serial, no label")
	}
}

func TestAnUpdateSwapsTheSecretsOfAnOlderSerial(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := tlsSpec()
	live := map[string]string{"qits-tls-old-crt": "qits-tls.crt", "qits-tls-a1b-key": "qits-tls.key", "unrelated": "x"}
	argv := d.buildUpdateArgv(s, s.ServiceName, nil, live, nil, map[string]bool{"qits-net": true},
		certSecretPair{CertSecret: "qits-tls-a1b-crt", KeySecret: "qits-tls-a1b-key"}, ResolverMovePlan{})
	if !slices.Equal(valuesOf(argv, "--secret-rm"), []string{"qits-tls-old-crt"}) {
		t.Fatalf("secret-rm %q", valuesOf(argv, "--secret-rm"))
	}
	if !slices.Equal(valuesOf(argv, "--secret-add"), []string{"source=qits-tls-a1b-crt,target=qits-tls.crt,uid=0,gid=0,mode=0440"}) {
		t.Fatalf("secret-add %q", valuesOf(argv, "--secret-add"))
	}
	if !slices.Contains(valuesOf(argv, "--env-add"), "QITS_TLS_CERT_FILE=/run/secrets/qits-tls.crt") {
		t.Fatal("tls env")
	}

	// A held certificate on the live service keeps its env and probes even without fresh secrets.
	held := d.buildUpdateArgv(s, s.ServiceName, nil, map[string]string{"qits-tls-a1b-crt": "qits-tls.crt"}, nil, nil, certSecretPair{}, ResolverMovePlan{})
	mustNotContain(t, held, "--secret-rm")
	if !slices.Contains(valuesOf(held, "--env-add"), "QITS_TLS_KEY_FILE=/run/secrets/qits-tls.key") {
		t.Fatalf("held %q", held)
	}
}

func TestDroppingTlsRemovesTheCertificateSecrets(t *testing.T) {
	d := newTestDriver(t, newScript())
	argv := d.buildUpdateArgv(baseSpec(), "dev-qits-gateway", nil,
		map[string]string{"qits-tls-a1b-crt": "qits-tls.crt", "other": "o"}, nil, nil, certSecretPair{}, ResolverMovePlan{})
	if !slices.Equal(valuesOf(argv, "--secret-rm"), []string{"qits-tls-a1b-crt"}) {
		t.Fatalf("argv %q", argv)
	}
}

// --- health probe ------------------------------------------------------------------------------------

func TestTheHealthProbe(t *testing.T) {
	d := newTestDriver(t, newScript())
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

func TestThePrivateEdgeIsMonitoredForAtLeastItsStartPeriod(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := baseSpec()
	s.ApplicationName = "qits-dns"
	d.Cfg.HealthStartPeriod = 120 * time.Second
	if got := valuesOf(d.healthAndUpdateArgs(s, false), "--update-monitor"); !slices.Equal(got, []string{"120s"}) {
		t.Fatalf("got %q", got)
	}
	d.Cfg.UpdateMonitor = 300 * time.Second
	if got := valuesOf(d.healthAndUpdateArgs(s, false), "--update-monitor"); !slices.Equal(got, []string{"300s"}) {
		t.Fatalf("a monitor longer than the start period is kept: %q", got)
	}
	o := baseSpec()
	d.Cfg.UpdateMonitor = DefaultConfig().UpdateMonitor
	if got := valuesOf(d.healthAndUpdateArgs(o, false), "--update-monitor"); !slices.Equal(got, []string{"30s"}) {
		t.Fatalf("an ordinary service keeps the monitor: %q", got)
	}
}

// --- the update's environment ----------------------------------------------------------------------

// leftoverLive is a live environment holding extras, the deployer's own keys, a resource the
// deployment no longer declares, a certificate and a declared database.
func leftoverLive() map[string]string {
	return map[string]string{
		"KEEP": "0", "GONE": "x", "ALSO_GONE": "y",
		"QITS_RESOURCE_DB_URL": "jdbc", "QITS_RESOURCE_DB_MOVE": "m",
		"QITS_RESOURCE_IDP_CLIENT_SECRET": "s", "QITS_RESOURCE_IDP_URL": "u",
		"OTEL_SERVICE_NAME": "x", "QITS_DOMAIN": "d", "QITS_ENVIRONMENT": "dev",
		"QITS_RESOURCE_CERTIFICATE_PEM": "p", "QITS_RESOURCE_CERTIFICATE_KEY": "k", "QITS_RESOURCE_CERTIFICATE_SERIAL": "0a",
	}
}

func TestAnUpdateRemovesAnEnvKeyTheExtrasNoLongerStateButNeverTheDeployersOwn(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := baseSpec()
	s.ExtraEnv = map[string]string{"KEEP": "1"}
	s.ResourcesComplete = true
	argv := updateArgv(d, s, leftoverLive())
	if got := valuesOf(argv, "--env-rm"); !slices.Equal(got, []string{
		"QITS_RESOURCE_CERTIFICATE_PEM", "QITS_RESOURCE_CERTIFICATE_KEY", "ALSO_GONE", "GONE",
		"QITS_RESOURCE_DB_MOVE", "QITS_RESOURCE_DB_URL", "QITS_RESOURCE_IDP_CLIENT_SECRET", "QITS_RESOURCE_IDP_URL",
	}) {
		t.Fatalf("env-rm %q", got)
	}
	adds := valuesOf(argv, "--env-add")
	if adds[len(adds)-1] != "KEEP=1" {
		t.Fatalf("extras last: %q", adds)
	}
}

func TestARestoreWhoseResourcesMayBePartialKeepsEveryResourceKey(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := baseSpec()
	s.ExtraEnv = map[string]string{"KEEP": "1"}
	if got := valuesOf(updateArgv(d, s, leftoverLive()), "--env-rm"); !slices.Equal(got, []string{
		"QITS_RESOURCE_CERTIFICATE_PEM", "QITS_RESOURCE_CERTIFICATE_KEY", "ALSO_GONE", "GONE", "QITS_RESOURCE_DB_MOVE",
	}) {
		t.Fatalf("env-rm %q", got)
	}
}

func TestADeclaredResourceKeepsItsKeys(t *testing.T) {
	d := newTestDriver(t, newScript())
	s := baseSpec()
	s.ResourcesComplete = true
	s.Resources = []ResourceBinding{{Name: "db", Values: map[string]string{"URL": "jdbc2", "PASSWORD": "p"}}}
	live := leftoverLive()
	live["QITS_RESOURCE_DB_PASSWORD"] = "old"
	argv := updateArgv(d, s, live)
	rm := valuesOf(argv, "--env-rm")
	for _, k := range []string{"QITS_RESOURCE_DB_URL", "QITS_RESOURCE_DB_PASSWORD"} {
		if slices.Contains(rm, k) {
			t.Errorf("a declared resource's %s is removed: %q", k, rm)
		}
	}
	if !slices.Contains(rm, "QITS_RESOURCE_IDP_URL") {
		t.Errorf("the undeclared resource beside it stays: %q", rm)
	}
	if got := d.leftoverResourceKeys(s, live); !slices.Equal(got, []string{"QITS_RESOURCE_DB_MOVE", "QITS_RESOURCE_IDP_CLIENT_SECRET", "QITS_RESOURCE_IDP_URL"}) {
		t.Errorf("leftovers %q", got)
	}
	for _, k := range d.leftoverResourceKeys(s, live) {
		if !slices.Contains(rm, k) {
			t.Errorf("a leftover the fingerprint check names is not removed: %s", k)
		}
	}
}

func TestAnEnvironmentThisDeploymentCouldNotReadRemovesNothing(t *testing.T) {
	d := newTestDriver(t, newScript())
	mustNotContain(t, updateArgv(d, baseSpec(), nil), "--env-rm")
}

func TestTheStagedEnvironmentIsExactlyWhatTheUpdateArgvStatesInTheSameOrder(t *testing.T) {
	d := newTestDriver(t, newScript(), func(c *Config) { c.PlatformDomain = "wohlben.eu" })
	s := tlsSpec()
	s.Resources = append(s.Resources, ResourceBinding{Name: "idp-client", Values: map[string]string{"CLIENT_ID": "c", "CLIENT_SECRET": "s", "URL": "u"}})
	staged := d.StagedEnvVars(s, true)
	argv := d.buildUpdateArgv(s, s.ServiceName, nil, nil, nil, nil, certSecretPair{CertSecret: "a", KeySecret: "b"}, ResolverMovePlan{})
	if !slices.Equal(staged, valuesOf(argv, "--env-add")) {
		t.Fatalf("staged %q\nupdate %q", staged, valuesOf(argv, "--env-add"))
	}
	for _, want := range []string{"QITS_RESOURCE_IDP_CLIENT_CLIENT_ID=c", "QITS_RESOURCE_IDP_CLIENT_CLIENT_SECRET=s", "QITS_RESOURCE_IDP_CLIENT_URL=u"} {
		if !slices.Contains(staged, want) {
			t.Errorf("an idp client resource arrives as its own three variables: missing %q", want)
		}
	}
}

func TestAnUpdateAddsAMissingBindWithTheSocketsGroup(t *testing.T) {
	d := newTestDriver(t, newScript())
	gid := socketHere(t)
	s := baseSpec()
	s.Binds = []spec.BindSpec{
		{Source: "/var/run/docker.sock", Target: "/var/run/docker.sock"},
		{Source: "/srv", Target: "/srv", ReadOnly: true},
		{Source: "/live", Target: "/live"},
	}
	argv := d.buildUpdateArgv(s, s.ServiceName, nil, nil, map[string]string{"/live": "/elsewhere"}, nil, certSecretPair{}, ResolverMovePlan{})
	if !slices.Equal(valuesOf(argv, "--mount-add"), []string{
		"type=bind,source=/var/run/docker.sock,target=/var/run/docker.sock",
		"type=bind,source=/srv,target=/srv,readonly",
	}) {
		t.Fatalf("mount-add %q", valuesOf(argv, "--mount-add"))
	}
	if !slices.Equal(valuesOf(argv, "--group-add"), []string{gid}) {
		t.Fatalf("group-add %q", valuesOf(argv, "--group-add"))
	}
}

func TestALeftoverNetworkIsLeftByARollingUpdate(t *testing.T) {
	d := newTestDriver(t, newScript())
	argv := d.buildUpdateArgv(baseSpec(), "dev-qits-gateway", nil, nil, nil,
		map[string]bool{"qits-net": true, "qits-platform": true}, certSecretPair{}, ResolverMovePlan{})
	if !slices.Equal(valuesOf(argv, "--network-rm"), []string{"qits-platform"}) {
		t.Fatalf("argv %q", argv)
	}
	mustNotContain(t, argv, "--network-add")
	if argv[len(argv)-1] != "dev-qits-gateway" {
		t.Fatal("the target is last")
	}
}

// --- Apply --------------------------------------------------------------------------------------------

func TestAServiceThatDoesNotExistIsCreated(t *testing.T) {
	r := absentService(newScript(), "dev-qits-gateway")
	d := newTestDriver(t, r)
	out, err := d.Apply(context.Background(), baseSpec())
	if err != nil || out != ApplyApplied {
		t.Fatalf("%v %v", out, err)
	}
	if r.count("service create") != 1 || r.count("service update") != 0 {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestARefusedCreateIsARefusedDeploymentWithSwarmsWords(t *testing.T) {
	d := newTestDriver(t, absentService(newScript().on("service create", fail("invalid mount config")), "dev-qits-gateway"))
	if _, err := d.Apply(context.Background(), baseSpec()); err == nil || !strings.Contains(err.Error(), "invalid mount config") {
		t.Fatalf("got %v", err)
	}
	d = newTestDriver(t, absentService(newScript().on("service create", runErr("exec")), "dev-qits-gateway"))
	if _, err := d.Apply(context.Background(), baseSpec()); err == nil {
		t.Fatal("runner error")
	}
}

func TestAPrivateServiceIsCreatedWithTheEdgesVipFirstAndTheUpstreamsAfterIt(t *testing.T) {
	r := absentService(scriptPrivateEdge(newScript(), "10.231.0.5"), "dev-qits-ci")
	d := newTestDriver(t, r)
	writeResolvConf(t, d, "nameserver 185.12.64.1\n")
	if _, err := d.Apply(context.Background(), privateSpec()); err != nil {
		t.Fatal(err)
	}
	create := r.only(t, "service create")
	if !slices.Equal(valuesOf(create, "--dns"), []string{"10.231.0.5", "185.12.64.1"}) {
		t.Fatalf("dns %q", valuesOf(create, "--dns"))
	}
	mustContain(t, create, "--network", "qits-private")
}

func TestAPublicServiceAndTheResolverItselfGetNoResolverAndAskNothing(t *testing.T) {
	r := absentService(newScript(), "dev-qits-gateway")
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), baseSpec()); err != nil {
		t.Fatal(err)
	}
	if r.count("network inspect") != 0 || r.count("service create") != 1 {
		t.Fatalf("calls %v", r.joined())
	}
	r = absentService(newScript(), "dev-qits-ci")
	d = newTestDriver(t, r)
	s := privateSpec()
	s.Access.DNSResolver = true
	if _, err := d.Apply(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	if r.count("network inspect") != 0 {
		t.Fatalf("a declared resolver is never handed resolvers: %v", r.joined())
	}
}

func TestAMissingEdgeStillCreatesAPrivateServiceWithNoResolver(t *testing.T) {
	r := absentService(newScript().on(privNetQuery, fail("no such network")), "dev-qits-ci")
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), privateSpec()); err != nil {
		t.Fatal(err)
	}
	mustNotContain(t, r.only(t, "service create"), "--dns")
}

func TestAPrivateCreateWhoseUpstreamCannotBeDerivedIsRefused(t *testing.T) {
	r := absentService(scriptPrivateEdge(newScript(), "10.231.0.5").on("ps ", ok("")), "dev-qits-ci")
	d := newTestDriver(t, r)
	_, err := d.Apply(context.Background(), privateSpec())
	if err == nil || !strings.Contains(err.Error(), "no upstream DNS servers; refusing to create") || r.count("service create") != 0 {
		t.Fatalf("got %v", err)
	}
}

func TestAServiceThatExistsIsUpdatedInPlace(t *testing.T) {
	r := liveService(newScript(), "dev-qits-gateway", "STALE=1\nQITS_APPLICATION=qits-gateway\n", "", "", "qits-net")
	d := newTestDriver(t, r)
	out, err := d.Apply(context.Background(), baseSpec())
	if err != nil || out != ApplyApplied {
		t.Fatalf("%v %v", out, err)
	}
	upd := r.only(t, "service update")
	if !slices.Equal(valuesOf(upd, "--env-rm"), []string{"STALE"}) || upd[len(upd)-1] != "dev-qits-gateway" {
		t.Fatalf("update %q", upd)
	}
	if r.count("service create") != 0 || r.count("service rm") != 0 {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestARefusedUpdateIsARefusedDeployment(t *testing.T) {
	r := liveService(newScript().on("service update", fail("update out of sequence")), "dev-qits-gateway", "", "", "", "qits-net")
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), baseSpec()); err == nil || !strings.Contains(err.Error(), "update out of sequence") {
		t.Fatalf("got %v", err)
	}
	r = liveService(newScript().on("service update", runErr("exec")), "dev-qits-gateway", "", "", "", "qits-net")
	d = newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), baseSpec()); err == nil {
		t.Fatal("runner error")
	}
}

func TestAServiceMovedToAnotherNetworkIsRemovedAndCreatedAgain(t *testing.T) {
	r := liveService(newScript().on(drainQuery, ok("c1\n"), ok("")), "dev-qits-gateway", "", "", "", "qits-private")
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), baseSpec()); err != nil {
		t.Fatal(err)
	}
	j := r.joined()
	rm := slices.Index(j, "service rm dev-qits-gateway")
	create := slices.IndexFunc(j, func(s string) bool { return strings.HasPrefix(s, "service create") })
	if rm < 0 || create < rm || r.count(drainQuery) != 2 {
		t.Fatalf("remove, drain, then create: %v", j)
	}
}

func TestAServiceMovedFromPrivateToIsolatedIsRecreatedOnNoNetwork(t *testing.T) {
	r := liveService(newScript(), "dev-qits-gateway", "", "", "", "qits-private")
	d := newTestDriver(t, r)
	s := baseSpec()
	s.Exposure = spec.ExposureIsolated
	s.PlacementNetwork = ""
	if _, err := d.Apply(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	mustNotContain(t, r.only(t, "service create"), "--network")

	// Already on no network: a plain update.
	r = liveService(newScript(), "dev-qits-gateway", "", "", "")
	d = newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	if r.count("service update") != 1 || r.count("service create") != 0 {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestADeclaredVolumeMissingFromTheLiveServiceIsRemovedAndCreatedAgain(t *testing.T) {
	s := baseSpec()
	s.Volumes = []spec.VolumeSpec{{Scope: spec.VolumeShared, Name: "qits-data", Target: "/data"}}
	r := liveService(newScript(), "dev-qits-gateway", "", "", "", "qits-net")
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	if r.count("service rm") != 1 || r.count("service create") != 1 {
		t.Fatalf("calls %v", r.joined())
	}
	r = liveService(newScript(), "dev-qits-gateway", "", "", "qits-data|/data\n", "qits-net")
	d = newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	if r.count("service update") != 1 || r.count("service rm") != 0 {
		t.Fatalf("a declared volume the live service already has is an ordinary update: %v", r.joined())
	}
}

func TestALiveResolverListThatDiffersIsARecreateAndAMoveTheSortKeepsIsRolled(t *testing.T) {
	// Recreate: the same set with the vip not first.
	r := liveService(scriptPrivateEdge(newScript(), "10.231.0.5"), "dev-qits-ci", "", "", "", "qits-private").
		on(dnsConfQuery+"dev-qits-ci", ok(`{"Nameservers":["185.12.64.1","10.231.0.5"]}`))
	d := newTestDriver(t, r)
	writeResolvConf(t, d, "nameserver 185.12.64.1\n")
	if _, err := d.Apply(context.Background(), privateSpec()); err != nil {
		t.Fatal(err)
	}
	if r.count("service rm") != 1 || r.count("service create") != 1 {
		t.Fatalf("recreate: %v", r.joined())
	}

	// Rolling: the vip moved and still sorts first.
	r = liveService(scriptPrivateEdge(newScript(), "10.231.0.12"), "dev-qits-ci", "", "", "", "qits-private").
		on(dnsConfQuery+"dev-qits-ci", ok(`{"Nameservers":["10.231.0.8","185.12.64.1"]}`))
	d = newTestDriver(t, r)
	writeResolvConf(t, d, "nameserver 185.12.64.1\n")
	if _, err := d.Apply(context.Background(), privateSpec()); err != nil {
		t.Fatal(err)
	}
	upd := r.only(t, "service update")
	if !slices.Equal(valuesOf(upd, "--dns-rm"), []string{"10.231.0.8"}) || !slices.Equal(valuesOf(upd, "--dns-add"), []string{"10.231.0.12"}) {
		t.Fatalf("rolling: %q", upd)
	}
}

func TestAMissingUpstreamNeverRecreatesALiveServiceOverItsResolvers(t *testing.T) {
	r := liveService(scriptPrivateEdge(newScript(), "10.231.0.5").on("ps ", ok("")), "dev-qits-ci", "", "", "", "qits-private").
		on(dnsConfQuery+"dev-qits-ci", ok(`{"Nameservers":["1.1.1.1"]}`))
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), privateSpec()); err != nil {
		t.Fatal(err)
	}
	upd := r.only(t, "service update")
	mustNotContain(t, upd, "--dns-rm")
	mustNotContain(t, upd, "--dns-add")

	// ... and a recreate it needs for another reason is refused rather than run without resolvers.
	r = liveService(scriptPrivateEdge(newScript(), "10.231.0.5").on("ps ", ok("")), "dev-qits-ci", "", "", "", "qits-net")
	d = newTestDriver(t, r)
	_, err := d.Apply(context.Background(), privateSpec())
	if err == nil || !strings.Contains(err.Error(), "refusing to recreate") || r.count("service rm") != 0 {
		t.Fatalf("got %v: %v", err, r.joined())
	}
}

func TestARecreateThatCannotRemoveOrDrainOrCreateIsRefused(t *testing.T) {
	r := liveService(newScript().on("service rm", fail("rpc error")), "dev-qits-gateway", "", "", "", "qits-private")
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), baseSpec()); err == nil || !strings.Contains(err.Error(), "rpc error") {
		t.Fatalf("rm: %v", err)
	}

	s := baseSpec()
	s.Volumes = []spec.VolumeSpec{{Scope: spec.VolumePrivate, Name: "data", Target: "/data"}}
	s.StopGracePeriod = time.Millisecond
	r = liveService(newScript().on(drainQuery, ok("c1")), "dev-qits-gateway", "", "", "", "qits-private")
	d = newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), s); err == nil || !strings.Contains(err.Error(), "refusing to start second writer") || r.count("service create") != 0 {
		t.Fatalf("drain: %v", err)
	}

	r = liveService(newScript().on("service create", fail("name conflicts")), "dev-qits-gateway", "", "", "", "qits-private")
	d = newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), baseSpec()); err == nil || !strings.Contains(err.Error(), "(recreate)") {
		t.Fatalf("create: %v", err)
	}
	r = liveService(newScript().on("service create", runErr("exec")), "dev-qits-gateway", "", "", "", "qits-private")
	d = newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), baseSpec()); err == nil || err.Error() != "exec" {
		t.Fatalf("create: %v", err)
	}
}

// --- the deployer's own service ---------------------------------------------------------------------

func selfScript(own string) *scriptRunner {
	return newScript().on(selfInspect+"me", ok(own))
}

func TestASelfUpdateIsHandedToTheManagerRatherThanAwaited(t *testing.T) {
	r := liveService(selfScript("qits_dev-qits-gateway"), "qits_dev-qits-gateway", "", "", "", "qits-net")
	d := newTestDriver(t, r)
	asSelf(t, "me")
	out, err := d.Apply(context.Background(), baseSpec())
	if err != nil || out != ApplyHandedOff {
		t.Fatalf("%v %v", out, err)
	}
	upd := r.only(t, "service update")
	if upd[len(upd)-1] != "qits_dev-qits-gateway" {
		t.Fatalf("a self still running as the seed-stack service updates that service in place: %q", upd)
	}
	if r.count("service inspect --format {{.ID}}") != 0 || r.count("service create") != 0 {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestASelfUpdateIsNeverRecreatedOverItsNetworksButMovesInOneUpdate(t *testing.T) {
	r := liveService(selfScript("dev-qits-ci"), "dev-qits-ci", "", "", "", "qits-net").
		on(dnsConfQuery+"dev-qits-ci", ok(`{"Nameservers":["185.12.64.1","10.231.0.5"]}`))
	scriptPrivateEdge(r, "10.231.0.5")
	d := newTestDriver(t, r)
	asSelf(t, "me")
	writeResolvConf(t, d, "nameserver 185.12.64.1\nnameserver 8.8.8.8\n")
	s := privateSpec()
	s.Aliases = []string{"dev-qits-ci"}
	if out, err := d.Apply(context.Background(), s); err != nil || out != ApplyHandedOff {
		t.Fatalf("%v %v", out, err)
	}
	upd := r.only(t, "service update")
	if !slices.Equal(valuesOf(upd, "--network-rm"), []string{"qits-net"}) ||
		!slices.Equal(valuesOf(upd, "--network-add"), []string{"name=qits-private,alias=dev-qits-ci"}) {
		t.Fatalf("network move %q", upd)
	}
	// Only the missing resolver is added and nothing shared is removed.
	if !slices.Equal(valuesOf(upd, "--dns-add"), []string{"8.8.8.8"}) || valuesOf(upd, "--dns-rm") != nil {
		t.Fatalf("dns %q", upd)
	}
	if r.count("service rm") != 0 || r.count("service create") != 0 {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestTheDeployerRefusesToRenameItself(t *testing.T) {
	r := selfScript("dev-qits-gateway")
	d := newTestDriver(t, r)
	asSelf(t, "me")
	s := baseSpec()
	s.RenamedFrom = "dev-qits-old"
	if _, err := d.Apply(context.Background(), s); err == nil || !strings.Contains(err.Error(), "cannot rename own service") {
		t.Fatalf("got %v", err)
	}
}

func TestARefusedSelfUpdateIsAnError(t *testing.T) {
	r := liveService(selfScript("dev-qits-gateway").on("service update", fail("rpc error")), "dev-qits-gateway", "", "", "", "qits-net")
	d := newTestDriver(t, r)
	asSelf(t, "me")
	if _, err := d.Apply(context.Background(), baseSpec()); err == nil || !strings.Contains(err.Error(), "self-update of dev-qits-gateway failed") {
		t.Fatalf("got %v", err)
	}
	r = liveService(selfScript("dev-qits-gateway").on("service update", runErr("exec")), "dev-qits-gateway", "", "", "", "qits-net")
	d = newTestDriver(t, r)
	asSelf(t, "me")
	if _, err := d.Apply(context.Background(), baseSpec()); err == nil || err.Error() != "exec" {
		t.Fatalf("got %v", err)
	}
}

func TestAnUnchangedSelfStatesNoNetworks(t *testing.T) {
	d := newTestDriver(t, newScript())
	argv := d.buildSelfUpdateArgv(baseSpec(), "dev-qits-gateway", nil, nil, nil, map[string]bool{"qits-net": true}, certSecretPair{}, ResolverMovePlan{})
	mustNotContain(t, argv, "--network-add")
	mustNotContain(t, argv, "--network-rm")
}

// --- AwaitConverged / waitDrained ----------------------------------------------------------------

func TestACompletedUpdateIsAConvergedDeployment(t *testing.T) {
	r := newScript().on(statusQuery, ok("updating||\n"), ok("completed||update completed\n")).
		on("service ps", ok("Starting 1 second ago"), ok("Running 4 seconds ago"))
	d := newTestDriver(t, r)
	got := d.AwaitConverged(context.Background(), ServiceSpec{ServiceName: "dev-qits-gateway"}, time.Second)
	if got.Status != ConvergeHealthy {
		t.Fatalf("got %+v: %v", got, r.joined())
	}
	if r.count("service ps") != 2 {
		t.Fatalf("a completed update waits for a running task: %v", r.joined())
	}
}

func TestARollbackIsAFailedDeploymentWithSwarmsOwnMessageOnIt(t *testing.T) {
	d := newTestDriver(t, newScript().on(statusQuery, ok("rollback_completed||update rolled back due to failure or early termination of task x\n")))
	got := d.AwaitConverged(context.Background(), ServiceSpec{ServiceName: "dev-qits-gateway"}, time.Second)
	if got.Status != ConvergeRolledBack || got.Detail != "update rolled back due to failure or early termination of task x" {
		t.Fatalf("got %+v", got)
	}
}

func TestAPausedUpdateIsAFailureRatherThanSomethingToKeepWaitingOn(t *testing.T) {
	for _, state := range []string{"paused", "rollback_paused"} {
		d := newTestDriver(t, newScript().on(statusQuery, ok(state+"||update paused due to failure")))
		got := d.AwaitConverged(context.Background(), ServiceSpec{ServiceName: "x"}, time.Second)
		if got.Status != ConvergeFailed || got.Detail != "update paused due to failure" {
			t.Errorf("%s: got %+v", state, got)
		}
	}
}

func TestAFreshlyCreatedServiceHasNoUpdateStatusAndIsJudgedByItsTask(t *testing.T) {
	d := newTestDriver(t, newScript().on(statusQuery, ok("||\n")).on("service ps", ok("Running 1 second ago")))
	if got := d.AwaitConverged(context.Background(), ServiceSpec{ServiceName: "x"}, time.Second); got.Status != ConvergeHealthy {
		t.Fatalf("got %+v", got)
	}
}

func TestAServiceSwarmDoesNotHaveEndsTheWaitAtOnce(t *testing.T) {
	r := newScript().on(statusQuery, fail("no such service")).on("service ps", fail("Error: no such service: x"))
	d := newTestDriver(t, r)
	got := d.AwaitConverged(context.Background(), ServiceSpec{ServiceName: "x"}, time.Hour)
	if got.Status != ConvergeFailed || got.Detail != "service disappeared: Error: no such service: x" {
		t.Fatalf("got %+v", got)
	}
}

func TestAnUpdateThatNeverConvergesFailsAtTheDeadline(t *testing.T) {
	d := newTestDriver(t, newScript().on(statusQuery, ok("updating||")))
	got := d.AwaitConverged(context.Background(), ServiceSpec{ServiceName: "x"}, 5*time.Millisecond)
	if got.Status != ConvergeFailed || got.Detail != "service x did not converge within 5ms" {
		t.Fatalf("got %+v", got)
	}
	// An unreadable status with a still-present service keeps waiting, too.
	d = newTestDriver(t, newScript().on(statusQuery, fail("timeout")).on("service ps", ok("Starting")))
	if got := d.AwaitConverged(context.Background(), ServiceSpec{ServiceName: "x"}, 5*time.Millisecond); got.Status != ConvergeFailed || !strings.Contains(got.Detail, "did not converge") {
		t.Fatalf("got %+v", got)
	}
}

func TestTheWaitEndsWithItsContextAndDefaultsToTheHealthTimeout(t *testing.T) {
	d := newTestDriver(t, newScript().on(statusQuery, ok("updating||")))
	convergePollInterval = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got := d.AwaitConverged(ctx, ServiceSpec{ServiceName: "x"}, 0)
	if got.Status != ConvergeFailed || got.Detail != context.Canceled.Error() {
		t.Fatalf("got %+v", got)
	}
}

func TestTasksGoneOnTheFirstLookIsACreate(t *testing.T) {
	r := newScript().on(drainQuery, ok("\n"))
	d := newTestDriver(t, r)
	if err := d.waitDrained(context.Background(), "x", baseSpec()); err != nil {
		t.Fatal(err)
	}
	if r.count(drainQuery) != 1 {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestATaskStillThereAtTheDeadlineWithoutAPrivateVolumeIsStillACreate(t *testing.T) {
	r := newScript().on(drainQuery, ok("c1"))
	d := newTestDriver(t, r)
	s := baseSpec()
	s.StopGracePeriod = 2 * time.Millisecond
	s.Volumes = []spec.VolumeSpec{{Scope: spec.VolumeShared, Name: "docs", Target: "/docs"}}
	if err := d.waitDrained(context.Background(), "x", s); err != nil {
		t.Fatal(err)
	}
}

func TestTheStopDeadlineIsTheGracePlusTheMargin(t *testing.T) {
	r := newScript().on(drainQuery, ok("c1"))
	d := newTestDriver(t, r)
	recreateDrainMargin = 20 * time.Millisecond
	s := baseSpec()
	s.StopGracePeriod = time.Millisecond
	s.Volumes = []spec.VolumeSpec{{Scope: spec.VolumePrivate, Name: "data", Target: "/data"}}
	start := time.Now()
	err := d.waitDrained(context.Background(), "x", s)
	if err == nil || !strings.Contains(err.Error(), "did not drain within 21ms") {
		t.Fatalf("got %v", err)
	}
	if time.Since(start) < 21*time.Millisecond {
		t.Fatal("the wait lasts the grace plus the margin")
	}
}

func TestTheDrainWaitEndsWithItsContext(t *testing.T) {
	d := newTestDriver(t, newScript().on(drainQuery, ok("c1")))
	drainPollInterval = time.Hour
	recreateDrainMargin = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := d.waitDrained(ctx, "x", ServiceSpec{}); err != context.Canceled {
		t.Fatalf("got %v", err)
	}
}

// Read as a service without its volume or network, the live one would be removed to be created anew.
func TestAServiceWhoseMountsOrNetworksCannotBeReadIsNotRecreated(t *testing.T) {
	s := baseSpec()
	s.Volumes = []spec.VolumeSpec{{Scope: spec.VolumePrivate, Name: "data", Target: "/data"}}
	name := s.ServiceName
	const netQuery = "network inspect --format {{.Name}} netid"
	for what, r := range map[string]*scriptRunner{
		"a network, daemon error":  newScript().on(netQuery, fail("Error response from daemon: rpc error: code = DeadlineExceeded desc = context deadline exceeded\n")),
		"a network, no daemon":     newScript().on(netQuery, fail("dial unix /var/run/docker.sock: connect: no such file or directory\n")),
		"a network, other 404":     newScript().on(netQuery, fail("Error response from daemon: page not found\n")),
		"a network, not run":       newScript().on(netQuery, runErr("exec")),
		"a network without a name": newScript().on(netQuery, ok("\n")),
		"mounts":                   newScript().on(mountsQuery+name, fail("rpc error: deadline")),
		"a mounts line":            newScript().on(mountsQuery+name, ok("vol\n")),
		"networks":                 newScript().on(netsQuery+name, fail("rpc error: deadline")),
	} {
		d := newTestDriver(t, liveService(r, name, "", "", "vol|/data\n", "netid"))
		_, err := d.Apply(context.Background(), s)
		if err == nil || !strings.Contains(err.Error(), "could not be read") {
			t.Errorf("%s: got %v", what, err)
		}
		if r.count("service rm")+r.count("service create")+r.count("service update") != 0 {
			t.Errorf("%s: the service was touched: %v", what, r.joined())
		}
	}
}

// The words are docker's: 29.10.2 passes the daemon's on, older ones say "No such network".
func TestAServiceOnANetworkThatNoLongerExistsIsRecreated(t *testing.T) {
	for _, stderr := range []string{"Error response from daemon: network oldid not found\n", "Error: No such network: oldid\n"} {
		r := liveService(newScript().on("network inspect --format {{.Name}} oldid", fail(stderr)), "dev-qits-gateway", "", "", "", "oldid")
		d := newTestDriver(t, r)
		if _, err := d.Apply(context.Background(), baseSpec()); err != nil {
			t.Fatalf("%q: %v", stderr, err)
		}
		if r.count("service rm") != 1 || r.count("service create") != 1 || r.count("service update") != 0 {
			t.Fatalf("%q: calls %v", stderr, r.joined())
		}
	}
}

func TestASelfUpdateWhoseNetworksCannotBeReadChangesNothing(t *testing.T) {
	r := liveService(selfScript("dev-qits-gateway").on("network inspect", fail("rpc error: deadline")), "dev-qits-gateway", "", "", "", "qits-net")
	d := newTestDriver(t, r)
	asSelf(t, "me")
	if _, err := d.Apply(context.Background(), baseSpec()); err == nil || !strings.Contains(err.Error(), "could not be read") {
		t.Fatalf("got %v", err)
	}
	if r.count("service update") != 0 {
		t.Fatalf("calls %v", r.joined())
	}
}

func TestUnreadableSecretsAndMountsAreNoLiveState(t *testing.T) {
	d := newTestDriver(t, newScript().on("service inspect", fail("no such service")))
	if _, ok := d.inspectMounts(context.Background(), "x"); ok || d.inspectSecrets(context.Background(), "x") != nil {
		t.Fatal("nothing on failure")
	}
	d = newTestDriver(t, newScript().
		on(secretsQuery+"x", ok("qits-tls-a-crt|qits-tls.crt\n\nbroken\n")).
		on(mountsQuery+"x", ok("vol|/data\n|/bind\n\n")))
	if got := d.inspectSecrets(context.Background(), "x"); len(got) != 1 || got["qits-tls-a-crt"] != "qits-tls.crt" {
		t.Fatalf("secrets %v", got)
	}
	if got, ok := d.inspectMounts(context.Background(), "x"); !ok || len(got) != 2 || got["/data"] != "vol" || got["/bind"] != "" {
		t.Fatalf("mounts %v", got)
	}
}

// recreatedPrivateVolume applies a private-volume spec over a live service that
// is not on the placement network (so it is recreated) and returns the mounts
// of the service create call.
func recreatedPrivateVolume(t *testing.T, liveMounts string) []string {
	t.Helper()
	s := baseSpec()
	s.ServiceName = "dev-qits-oci-postgresql-private"
	s.ApplicationName = "qits-oci-postgresql-private"
	s.PlacementNetwork = "qits-net"
	s.Volumes = []spec.VolumeSpec{{Scope: spec.VolumePrivate, Name: "data", Target: "/var/lib/postgresql"}}
	s.RetiredMounts = []string{"/other", "/var/lib/postgresql"}
	r := liveService(newScript(), "dev-qits-oci-postgresql-private", "", "", liveMounts, "qits-other")
	d := newTestDriver(t, r)
	if _, err := d.Apply(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	if r.count("service rm") != 1 || r.count("service create") != 1 {
		t.Fatalf("calls %v", r.joined())
	}
	return valuesOf(r.only(t, "service create"), "--mount")
}

func TestARecreateKeepsTheVolumeTheLiveServiceMounts(t *testing.T) {
	got := recreatedPrivateVolume(t, "qits-oci-postgresql-private-data|/var/lib/postgresql\n")
	want := []string{"type=volume,source=qits-oci-postgresql-private-data,target=/var/lib/postgresql"}
	if !slices.Equal(got, want) {
		t.Fatalf("mounts %v, want %v", got, want)
	}
}

func TestARecreateAdoptsALiveVolumeWithTheOldQitsPrefixedName(t *testing.T) {
	got := recreatedPrivateVolume(t, "qits_dev_qits_oci_postgresql_private_data|/var/lib/postgresql\n")
	want := []string{"type=volume,source=qits_dev_qits_oci_postgresql_private_data,target=/var/lib/postgresql"}
	if !slices.Equal(got, want) {
		t.Fatalf("mounts %v, want %v", got, want)
	}
}

func TestARecreateOfAPrivateVolumeWithNoLiveMountFallsBackToTheApplicationName(t *testing.T) {
	got := recreatedPrivateVolume(t, "other|/other\n")
	want := []string{"type=volume,source=qits-oci-postgresql-private-data,target=/var/lib/postgresql"}
	if !slices.Equal(got, want) {
		t.Fatalf("mounts %v, want %v", got, want)
	}
}

func TestARecreateNeverTakesALiveBindForTheVolume(t *testing.T) {
	got := recreatedPrivateVolume(t, "/srv/pg|/var/lib/postgresql\n")
	want := []string{"type=volume,source=qits-oci-postgresql-private-data,target=/var/lib/postgresql"}
	if !slices.Equal(got, want) {
		t.Fatalf("mounts %v, want %v", got, want)
	}
}

func TestTheRepositoryIsAResourceAttributeOnlyWhenItIsKnown(t *testing.T) {
	d := newTestDriver(t, newScript())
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
