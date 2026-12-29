package spec

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// Ported from DeploymentSpecParserTest (what the reader accepts and what it reads it as),
// the grammar half of ServiceExtrasTest, and OwnSpecTest's facts about this service's own file.

const variantSource = ".config/qits/deployments.private.yml of qits-edge@abc1234"

func declaredDefaults() Spec {
	d := Defaults()
	d.Declared = true
	return d
}

func deepEq(t *testing.T, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %#v\nwant %#v", got, want)
	}
}

func TestDefaults(t *testing.T) {
	d := Defaults()
	if d.Declared || d.UpdateOrder != UpdateOrderStartFirst || d.PublishMode != PublishModeHost ||
		d.Exposure != ExposurePublic || d.StopGracePeriod != 30*time.Second || d.Replicas != 1 ||
		d.UpstreamPort != 8080 || d.ImageDefaults == nil || len(d.ImageDefaults) != 0 {
		t.Errorf("defaults = %+v", d)
	}
	if d.Host != "" || d.BrowserHostDeclared || d.Application != "" || d.RenamedFrom != "" || d.ApiDocs != "" ||
		d.HealthCmd != "" || d.HealthPath != "" || d.Image != "" || d.Memory != "" || d.Ingress != IngressUnset ||
		d.TLS != TLSNone || d.CertificateReload != CertReloadUnset || d.PublicName || d.DNSResolver {
		t.Errorf("defaults carry a value: %+v", d)
	}
	if len(d.Routes)+len(d.Navigation)+len(d.Resources)+len(d.Volumes)+len(d.Binds)+len(d.Publishes)+
		len(d.Aliases)+len(d.CapAdd)+len(d.Sysctls)+len(d.Variants)+len(d.DeployBranches)+len(d.InheritSettings) != 0 {
		t.Errorf("defaults carry a list: %+v", d)
	}
}

func TestAnEmptyFileIsEveryDefault(t *testing.T) {
	if s := mustParse(t, " \n"); s.Declared {
		t.Error("a file without a word is taken for a definition")
	}
	for _, yaml := range []string{
		"# nothing to say yet\n",
		"---\n\n   \n",
		// The retired deployment_target is accepted, whatever its value, and reaches nothing.
		"deployment_target: platform\n",
		"deployment_target: environment\n",
		"deployment_target: singleton\n",
		"deployment_target: anything-at-all\n",
		"deployment_target: Platform\n",
		"deployment_target:\n",
	} {
		deepEq(t, mustParse(t, yaml), declaredDefaults())
	}
}

func TestCommentsQuotesAndLineEndings(t *testing.T) {
	s := mustParse(t, "---\ndeployment_target: platform   # cross-environment\n\ndeploy_branches: \"environment/prod\"\nhealth_path: /idp/q/health/ready\n")
	deepEq(t, s.DeployBranches, []string{"environment/prod"})
	if s.AvailableOnEnv || s.HealthPath != "/idp/q/health/ready" || s.HealthCmd != "" {
		t.Errorf("spec = %+v", s)
	}
	// CRLF and a lone CR are line breaks too; a # without whitespace before it is content.
	s = mustParse(t, "application: qits-ci\r\nhealth_cmd: echo a#b\rimage: 'qits-ci'\n")
	if s.Application != "qits-ci" || s.HealthCmd != "echo a#b" || s.Image != "qits-ci" {
		t.Errorf("spec = %+v", s)
	}
	if got := mustParse(t, "#comment: at column 0\napplication: qits-x\n").Application; got != "qits-x" {
		t.Errorf("application = %q", got)
	}
}

func TestApplicationAndRenamedFrom(t *testing.T) {
	if mustParse(t, "deployment_target: platform\nroutes: /ci\n").Application != "" {
		t.Error("an absent application is the repository's own name")
	}
	if mustParse(t, "application: qits-ci\n").Application != "qits-ci" ||
		mustParse(t, "application: qits-ci\ndeployment_target: platform\nroutes: /ci\n").Application != "qits-ci" ||
		mustParse(t, "application: 'qits-ci'\n").Application != "qits-ci" {
		t.Error("application not read")
	}
	if mustParse(t, "renamed_from: qits-platform-idp\n").RenamedFrom != "qits-platform-idp" ||
		mustParse(t, "renamed_from: 'qits-platform-idp'\n").RenamedFrom != "qits-platform-idp" {
		t.Error("renamed_from not read")
	}
	s := mustParse(t, "application: qits-idp\nrenamed_from: qits-platform-idp\nroutes: /idp\n")
	if s.Application != "qits-idp" || s.RenamedFrom != "qits-platform-idp" {
		t.Errorf("spec = %+v", s)
	}
	if mustParse(t, "application: qits-idp\nresources: postgresql:db:qits_idp\n").RenamedFrom != "" {
		t.Error("never renamed says nothing")
	}
	// Absent application there is nothing to compare renamed_from against.
	if mustParse(t, "renamed_from: qits-idp\n").RenamedFrom != "qits-idp" {
		t.Error("renamed_from alone parses")
	}
}

func TestResourcesAreRead(t *testing.T) {
	deepEq(t, mustParse(t, "resources: postgresql:db\n").Resources, []ResourceSpec{{Type: ResourcePostgres, Name: "db"}})
	deepEq(t, mustParse(t, "resources: postgresql:db:qits_artifacts\n").Resources, []ResourceSpec{{Type: ResourcePostgres, Name: "db", Database: "qits_artifacts"}})
	deepEq(t, mustParse(t, "resources: postgresql:projects, postgresql:epics:qits_epics\n").Resources, []ResourceSpec{
		{Type: ResourcePostgres, Name: "projects"}, {Type: ResourcePostgres, Name: "epics", Database: "qits_epics"},
	})
	deepEq(t, mustParse(t, "resources: idp:client\n").Resources, []ResourceSpec{{Type: ResourceIdpClient, Name: "idp"}})
	deepEq(t, mustParse(t, "resources: postgresql-monitor:stats\n").Resources, []ResourceSpec{{Type: ResourcePostgresMonitor, Name: "stats"}})
	deepEq(t, mustParse(t, "resources: postgresql:db, postgresql-monitor:stats, idp:client\n").Resources, []ResourceSpec{
		{Type: ResourcePostgres, Name: "db"}, {Type: ResourcePostgresMonitor, Name: "stats"}, {Type: ResourceIdpClient, Name: "idp"},
	})
	if len(mustParse(t, "available_on_env: true\n").Resources) != 0 {
		t.Error("no resources")
	}
}

func TestRoutesNavigationAndPort(t *testing.T) {
	s := mustParse(t, "routes: /refinement,/refinement/api\nupstream_port: 8181\nhost: refinement\nnavigation-entries: services.details.Refinement:12, platform.Refinement:1\n")
	deepEq(t, s.Routes, []string{"/refinement", "/refinement/api"})
	if s.UpstreamPort != 8181 || s.Host != "refinement" || !s.BrowserHostDeclared {
		t.Errorf("spec = %+v", s)
	}
	deepEq(t, s.Navigation, []NavigationEntry{
		{Slot: "services.details", Label: "Refinement", Position: 12},
		{Slot: "platform", Label: "Refinement", Position: 1},
	})
	// The last colon takes the position off, the last dot of the rest the label: a label may carry a colon.
	deepEq(t, mustParse(t, "routes: /ci\nnavigation-entries: services.details.CI:v2:1\n").Navigation,
		[]NavigationEntry{{Slot: "services.details", Label: "CI:v2", Position: 1}})
	// The root route is a route.
	deepEq(t, mustParse(t, "routes: /\n").Routes, []string{"/"})
}

func TestAHostIsAskedForHere(t *testing.T) {
	s := mustParse(t, "routes: /ci\nnavigation-entries: system.CI:1\n")
	if s.Host != "" || !s.BrowserHostDeclared {
		t.Errorf("spec = %+v", s)
	}
	if !mustParse(t, "routes: /ci\nhost: ci\n").BrowserHostDeclared {
		t.Error("host declares a browser host")
	}
	// The retired singular asks for none.
	if mustParse(t, "routes: /ci\nnavigation: CI:1\n").BrowserHostDeclared {
		t.Error("retired navigation declares no browser host")
	}
	if mustParse(t, "routes: /artifacts\nhost: registry\n").Host != "registry" {
		t.Error("host not read")
	}
}

func TestTheRetiredNavigationKeyMapsOntoOneSystemEntry(t *testing.T) {
	deepEq(t, mustParse(t, "routes: /refinement\nnavigation: Refinement:12\n").Navigation,
		[]NavigationEntry{{Slot: "system", Label: "Refinement", Position: 12}})
	deepEq(t, mustParse(t, "routes: /refinement\nnavigation: CI: v2 : 3\n").Navigation,
		[]NavigationEntry{{Slot: "system", Label: "CI: v2", Position: 3}})
}

func TestNavigationEntriesOfOneApplication(t *testing.T) {
	// The seventh archetype group is a slot of its own.
	deepEq(t, mustParse(t, "application: qits-shop-app\nroutes: /shop\nnavigation-entries: apps.details.Docs:1, apps.details.API:2=api-docs\n").Navigation,
		[]NavigationEntry{{Slot: "apps.details", Label: "Docs", Position: 1}, {Slot: "apps.details", Label: "API", Position: 2, Subpath: "api-docs"}})
	// Several rows under one heading, and two rows may share a position.
	deepEq(t, mustParse(t, "routes: /workspaces\nnavigation-entries: project.detail.Workspaces:1, project.detail.Editor:2=editor\n").Navigation,
		[]NavigationEntry{{Slot: "project.detail", Label: "Workspaces", Position: 1}, {Slot: "project.detail", Label: "Editor", Position: 2, Subpath: "editor"}})
	deepEq(t, mustParse(t, "routes: /workspaces\nnavigation-entries: project.detail.Workspaces:1, project.detail.Editor:1=editor\n").Navigation,
		[]NavigationEntry{{Slot: "project.detail", Label: "Workspaces", Position: 1}, {Slot: "project.detail", Label: "Editor", Position: 1, Subpath: "editor"}})
	if n := len(mustParse(t, "routes: /ci\nnavigation-entries: system.CI:1, system.Runs:2\n").Navigation); n != 2 {
		t.Errorf("rows = %d", n)
	}
	// A subpath names the view an entry opens.
	deepEq(t, mustParse(t, "routes: /projects\nnavigation-entries: services.details.Api Docs:6=api-docs\n").Navigation,
		[]NavigationEntry{{Slot: "services.details", Label: "Api Docs", Position: 6, Subpath: "api-docs"}})
	deepEq(t, mustParse(t, "routes: /ci\nnavigation-entries: services.details.CI:v2:1=runs/latest\n").Navigation,
		[]NavigationEntry{{Slot: "services.details", Label: "CI:v2", Position: 1, Subpath: "runs/latest"}})
	// Every slot of the vocabulary.
	for _, slot := range []string{"services.details", "daemons.details", "libs.details", "apps.details", "frontends.details",
		"cli.details", "images.details", "project.detail", "platform", "system"} {
		mustParse(t, "routes: /ci\nnavigation-entries: "+slot+".CI:1\n")
	}
	// A 64-character label and a 128-character subpath are the limits.
	mustParse(t, "routes: /ci\nnavigation-entries: system."+strings.Repeat("C", 64)+":1="+strings.Repeat("a", 128)+"\n")
}

func TestParseNavigationEntries(t *testing.T) {
	deepEq(t, ParseNavigationEntries("services.details.CI:2,platform.Deployments:4"),
		[]NavigationEntry{{Slot: "services.details", Label: "CI", Position: 2}, {Slot: "platform", Label: "Deployments", Position: 4}})
	deepEq(t, ParseNavigationEntries("services.details.CI:v2:1=runs/latest, system.CI:1"),
		[]NavigationEntry{{Slot: "services.details", Label: "CI:v2", Position: 1, Subpath: "runs/latest"}, {Slot: "system", Label: "CI", Position: 1}})
	// A stored column is read leniently: blanks and entries the parser would refuse are skipped.
	deepEq(t, ParseNavigationEntries(" , bogus.CI:1, system.CI:0, project.detail.Editor:2=editor,"),
		[]NavigationEntry{{Slot: "project.detail", Label: "Editor", Position: 2, Subpath: "editor"}})
	if got := ParseNavigationEntries(""); got != nil {
		t.Errorf("empty = %#v", got)
	}
}

func TestApiDocsSitsUnderAPublishedRoute(t *testing.T) {
	if got := mustParse(t, "routes: /ci\napi-docs: /ci/q/swagger-ui\n").ApiDocs; got != "/ci/q/swagger-ui" {
		t.Errorf("api-docs = %q", got)
	}
	if got := mustParse(t, "routes: /ci\napi-docs: /ci\n").ApiDocs; got != "/ci" {
		t.Errorf("the route itself is in: %q", got)
	}
	if got := mustParse(t, "routes: /\napi-docs: /anything/q\n").ApiDocs; got != "/anything/q" {
		t.Errorf("under the root route: %q", got)
	}
}

func TestVolumesAreRead(t *testing.T) {
	deepEq(t, mustParse(t, "volumes: private:data:/data\n").Volumes, []VolumeSpec{{Scope: VolumePrivate, Name: "data", Target: "/data"}})
	deepEq(t, mustParse(t, "volumes: shared:qits_shared_m2:/home/qits/.m2\n").Volumes, []VolumeSpec{{Scope: VolumeShared, Name: "qits_shared_m2", Target: "/home/qits/.m2"}})
	deepEq(t, mustParse(t, "volumes: private:config:/work/config, shared:qits_shared_pnpm:/pnpm:ro\n").Volumes, []VolumeSpec{
		{Scope: VolumePrivate, Name: "config", Target: "/work/config"}, {Scope: VolumeShared, Name: "qits_shared_pnpm", Target: "/pnpm", ReadOnly: true},
	})
	if !mustParse(t, "volumes: private:data:/data:ro\n").Volumes[0].ReadOnly {
		t.Error("ro not read")
	}
	if n := len(mustParse(t, "volumes: private:m2:/private-m2, shared:qits_shared_m2:/m2\n").Volumes); n != 2 {
		t.Errorf("volumes = %d", n)
	}
	for _, name := range []string{"qits_shared_dot_claude", "qits_shared_m2", "qits_shared_pnpm"} {
		mustParse(t, "volumes: shared:"+name+":/x\n")
	}
	// The gateway mounts the edge's wireguard volume read-only.
	v := mustParse(t, "application: qits-gateway\nvolumes: private:state:/state, shared:qits-edge-private-wireguard:/import/edge-wireguard:ro\n").Volumes[1]
	deepEq(t, v, VolumeSpec{Scope: VolumeShared, Name: "qits-edge-private-wireguard", Target: "/import/edge-wireguard", ReadOnly: true})
	mustParse(t, "application: qits-edge\nvolumes: shared:qits-edge-private-wireguard:/k:ro\n")
	mustParse(t, "application: qits-mirror\nvolumes: shared:qits-edge-letsencrypt:/c:ro\n")
	if len(mustParse(t, "available_on_env: true\n").Volumes) != 0 {
		t.Error("no volumes")
	}
}

func TestBindsAreHostPathsMountedAtTargets(t *testing.T) {
	deepEq(t, mustParse(t, "binds: /var/run/docker.sock:/var/run/docker.sock, /srv/certs:/certs:ro\n").Binds, []BindSpec{
		{Source: "/var/run/docker.sock", Target: "/var/run/docker.sock"}, {Source: "/srv/certs", Target: "/certs", ReadOnly: true},
	})
	if n := len(mustParse(t, "binds: /srv/a:/a, /srv/a:/b\n").Binds); n != 2 {
		t.Errorf("binds = %d", n)
	}
}

func TestPublishesAreRead(t *testing.T) {
	s := mustParse(t, "update_order: stop-first\npublishes: 8080:8080, 443:8443/tcp, 0.0.0.0:5353:53/UDP\n")
	deepEq(t, s.Publishes, []PublishSpec{
		{Raw: "8080:8080", Published: "8080", Target: 8080, Protocol: "tcp"},
		{Raw: "443:8443/tcp", Published: "443", Target: 8443, Protocol: "tcp"},
		{Raw: "0.0.0.0:5353:53/UDP", IP: "0.0.0.0", Published: "5353", Target: 53, Protocol: "udp"},
	})
	if s.Publishes[2].PortKey() != "5353/udp" {
		t.Errorf("port key = %q", s.Publishes[2].PortKey())
	}
	if got := mustParse(t, "update_order: stop-first\npublishes: 127.0.0.1:8080:8080\n").Publishes[0].IP; got != "127.0.0.1" {
		t.Errorf("ip = %q", got)
	}
	if n := len(mustParse(t, "update_order: stop-first\npublishes: 53:53/tcp, 53:53/udp\n").Publishes); n != 2 {
		t.Errorf("publishes = %d", n)
	}
	if n := len(mustParse(t, "update_order: stop-first\npublishes: ${QITS_PORT}:53/tcp, ${QITS_PORT}:53/udp\n").Publishes); n != 2 {
		t.Errorf("publishes = %d", n)
	}
}

func TestTheHostPortMayBeTheInstallationsQitsPort(t *testing.T) {
	s := mustParse(t, "update_order: stop-first\npublishes: ${QITS_PORT}:8080, 443:8443\n")
	if s.Publishes[0].Raw != "${QITS_PORT}:8080" || s.Publishes[0].Published != "${QITS_PORT}" {
		t.Errorf("kept as written: %+v", s.Publishes[0])
	}
	got, err := s.PublishesFor(9080)
	if err != nil {
		t.Fatal(err)
	}
	deepEq(t, got, []PublishSpec{
		{Raw: "9080:8080", Published: "9080", Target: 8080, Protocol: "tcp"},
		{Raw: "443:8443", Published: "443", Target: 8443, Protocol: "tcp"},
	})
	got, err = mustParse(t, "update_order: stop-first\npublishes: 0.0.0.0:${QITS_PORT}:8080/tcp\n").PublishesFor(80)
	if err != nil {
		t.Fatal(err)
	}
	deepEq(t, got[0], PublishSpec{Raw: "0.0.0.0:80:8080/tcp", IP: "0.0.0.0", Published: "80", Target: 8080, Protocol: "tcp"})
	if got, _ := Defaults().PublishesFor(1); got == nil || len(got) != 0 {
		t.Errorf("no publishes = %#v", got)
	}
}

func TestAQitsPortThatLandsOnAnotherDeclaredPortIsRefusedOnceSubstituted(t *testing.T) {
	s := mustParse(t, "update_order: stop-first\npublishes: ${QITS_PORT}:8080, 9090:9090\n")
	if got, err := s.PublishesFor(8080); err != nil || len(got) != 2 {
		t.Fatalf("8080: %v %v", got, err)
	}
	_, err := s.PublishesFor(9090)
	if err == nil || !strings.Contains(err.Error(), "9090/tcp") {
		t.Fatalf("err = %v", err)
	}
}

func TestAliasesAreKeptAsWrittenAndTheEnvironmentIsPutInAtDeployTime(t *testing.T) {
	s := mustParse(t, "aliases: registry.${QITS_ENVIRONMENT}.localhost, githost.${QITS_ENVIRONMENT}.internal, plain.example\n")
	deepEq(t, s.Aliases, []string{"registry.${QITS_ENVIRONMENT}.localhost", "githost.${QITS_ENVIRONMENT}.internal", "plain.example"})
	deepEq(t, s.AliasesFor("dev"), []string{"registry.dev.localhost", "githost.dev.internal", "plain.example"})
	deepEq(t, s.AliasesFor("prod"), []string{"registry.prod.localhost", "githost.prod.internal", "plain.example"})
	if got := Defaults().AliasesFor("dev"); got == nil || len(got) != 0 {
		t.Errorf("no aliases = %#v", got)
	}
}

func TestScalarKeysAreRead(t *testing.T) {
	deepEq(t, mustParse(t, "deploy_branches: environment/prod, environment/dev\n").DeployBranches, []string{"environment/prod", "environment/dev"})
	deepEq(t, mustParse(t, "deployment_target: environment\ndeploy_branches: environment/prod\n").DeployBranches, []string{"environment/prod"})
	if !mustParse(t, "available_on_env: true\n").AvailableOnEnv || mustParse(t, "available_on_env: false\n").AvailableOnEnv {
		t.Error("available_on_env")
	}
	if !mustParse(t, "deployment_target: platform\navailable_on_env: true\n").AvailableOnEnv {
		t.Error("a retired target beside available_on_env is no contradiction")
	}
	if got := mustParse(t, "health_cmd: pg_isready -U postgres || exit 1\n").HealthCmd; got != "pg_isready -U postgres || exit 1" {
		t.Errorf("health_cmd = %q", got)
	}
	if got := mustParse(t, "health_cmd: \"test -f /var/lib/ready\"\n").HealthCmd; got != "test -f /var/lib/ready" {
		t.Errorf("health_cmd = %q", got)
	}
	if got := mustParse(t, "health_cmd: "+strings.Repeat("x", 512)+"\n").HealthCmd; len(got) != 512 {
		t.Errorf("health_cmd len = %d", len(got))
	}
	if s := mustParse(t, "health_path: /idp/q/health/ready\n"); s.HealthCmd != "" || s.HealthPath != "/idp/q/health/ready" {
		t.Errorf("spec = %+v", s)
	}
	if mustParse(t, "available_on_env: true\n").HealthPath != "" {
		t.Error("no health_path")
	}
	if got := mustParse(t, "image: qits-edge\n").Image; got != "qits-edge" {
		t.Errorf("image = %q", got)
	}
}

func TestUpdateOrderAndPublishModeAreIndependent(t *testing.T) {
	if mustParse(t, "update_order: start-first\n").UpdateOrder != UpdateOrderStartFirst ||
		mustParse(t, "update_order: stop-first\n").UpdateOrder != UpdateOrderStopFirst {
		t.Error("update_order")
	}
	if s := mustParse(t, "publish_mode: host\n"); s.PublishMode != PublishModeHost || !s.PublishModeExplicit || s.UpdateOrder != UpdateOrderStartFirst {
		t.Errorf("spec = %+v", s)
	}
	if s := mustParse(t, ""); s.PublishModeExplicit {
		t.Error("the default publish mode is not explicit")
	}
	s := mustParse(t, "publish_mode: ingress\nupdate_order: stop-first\n")
	if s.PublishMode != PublishModeIngress || s.UpdateOrder != UpdateOrderStopFirst {
		t.Errorf("spec = %+v", s)
	}
	if mustParse(t, "publish_mode: ingress\n").UpdateOrder != UpdateOrderStartFirst {
		t.Error("ingress alone keeps start-first")
	}
}

func TestReplicasMemoryAndStopGraceAreRead(t *testing.T) {
	for v, want := range map[string]int{"1": 1, "2": 2, "5": 5} {
		if got := mustParse(t, "replicas: "+v+"\n").Replicas; got != want {
			t.Errorf("replicas %s = %d", v, got)
		}
	}
	if got := mustParse(t, "replicas: 2\npublish_mode: ingress\nupdate_order: start-first\n").Replicas; got != 2 {
		t.Errorf("replicas = %d", got)
	}
	// One replica stated outright clashes with nothing.
	if got := mustParse(t, "replicas: 1\npublishes: 8080:8080\npublish_mode: host\nupdate_order: stop-first\n").Replicas; got != 1 {
		t.Errorf("replicas = %d", got)
	}
	for _, v := range []string{"512m", "1g", "96m", "1536M", "6291456", "6144k", "6m", "6291456b", "1G"} {
		if got := mustParse(t, "memory: "+v+"\n").Memory; got != v {
			t.Errorf("memory %s = %q", v, got)
		}
	}
	for v, want := range map[string]time.Duration{
		"10m": 10 * time.Minute, "90s": 90 * time.Second, "9m30s": 570 * time.Second, "1h": time.Hour,
		"1500ms": 1500 * time.Millisecond, "\"5m\"": 5 * time.Minute,
	} {
		if got := mustParse(t, "stop_grace_period: "+v+"\n").StopGracePeriod; got != want {
			t.Errorf("stop_grace_period %s = %v", v, got)
		}
	}
	s := mustParse(t, "update_order: stop-first\nstop_grace_period: 2m\n")
	if s.UpdateOrder != UpdateOrderStopFirst || s.StopGracePeriod != 2*time.Minute {
		t.Errorf("spec = %+v", s)
	}
}

func TestCapAddVariantsAndSysctlsAreRead(t *testing.T) {
	deepEq(t, mustParse(t, "cap_add: NET_ADMIN\n").CapAdd, []string{"NET_ADMIN"})
	deepEq(t, mustParse(t, "variants: private\n").Variants, []string{"private"})
	deepEq(t, mustParse(t, "variants: private, eu-2\n").Variants, []string{"private", "eu-2"})
	if n := len(mustParse(t, "variants: "+strings.Repeat("a", 31)+"\n").Variants); n != 1 {
		t.Errorf("variants = %d", n)
	}
	for _, pair := range []string{"net.ipv4.ip_forward=0", "net.ipv4.conf.all.forwarding=0", "net.ipv6.conf.all.forwarding=0"} {
		deepEq(t, mustParse(t, "sysctls: "+pair+"\n").Sysctls, []string{pair})
	}
	deepEq(t, mustParse(t, "sysctls: net.ipv4.ip_forward = 0\n").Sysctls, []string{"net.ipv4.ip_forward=0"})
	if s := mustParse(t, ""); s.Image != "" || len(s.CapAdd) != 0 || len(s.Variants) != 0 || len(s.Sysctls) != 0 {
		t.Errorf("defaults = %+v", s)
	}
}

const edgeImageDefaults = "image_defaults: QUARKUS_TLS_KEY_STORE_PEM_ACME_CERT=/work/.letsencrypt/current/lets-encrypt.crt," +
	" QUARKUS_TLS_KEY_STORE_PEM_ACME_KEY=/work/.letsencrypt/current/lets-encrypt.key," +
	" QUARKUS_TLS_RELOAD_PERIOD=1m, QITS_EDGE_ACME_ENABLED=true," +
	" QITS_EDGE_ACME_MODE=production\n"

func TestImageDefaultsParseInTheOrderWritten(t *testing.T) {
	s := mustParse(t, edgeImageDefaults)
	deepEq(t, s.ImageDefaults, map[string]string{
		"QUARKUS_TLS_KEY_STORE_PEM_ACME_CERT": "/work/.letsencrypt/current/lets-encrypt.crt",
		"QUARKUS_TLS_KEY_STORE_PEM_ACME_KEY":  "/work/.letsencrypt/current/lets-encrypt.key",
		"QUARKUS_TLS_RELOAD_PERIOD":           "1m",
		"QITS_EDGE_ACME_ENABLED":              "true",
		"QITS_EDGE_ACME_MODE":                 "production",
	})
	deepEq(t, s.ImageDefaultOrder, []string{"QUARKUS_TLS_KEY_STORE_PEM_ACME_CERT", "QUARKUS_TLS_KEY_STORE_PEM_ACME_KEY",
		"QUARKUS_TLS_RELOAD_PERIOD", "QITS_EDGE_ACME_ENABLED", "QITS_EDGE_ACME_MODE"})
	deepEq(t, mustParse(t, "image_defaults: JAVA_OPTS = -Da=b -Dc=d \n").ImageDefaults, map[string]string{"JAVA_OPTS": "-Da=b -Dc=d"})
	deepEq(t, mustParse(t, "image_defaults: \"A=x\"\n").ImageDefaults, map[string]string{"A": "x"})
	deepEq(t, mustParse(t, "image_defaults: QITS_RESOURCES=x, QITS_DOMAIN_ALIAS=y, QITS_RESOURCE_DB_MOVE=z\n").ImageDefaults,
		map[string]string{"QITS_RESOURCES": "x", "QITS_DOMAIN_ALIAS": "y", "QITS_RESOURCE_DB_MOVE": "z"})
	deepEq(t, mustParse(t, "").ImageDefaults, map[string]string{})
}

func TestAccessKeysAreRead(t *testing.T) {
	if s := mustParse(t, "routes: /ci\n"); s.Ingress != IngressUnset || s.TLS != TLSNone || s.PublicName || s.DNSResolver || s.CertificateReload != CertReloadUnset {
		t.Errorf("no access keys: %+v", s)
	}
	s := mustParse(t, "routes: /mirror\ningress: direct\ntls: wildcard\npublic_name: true\n")
	if s.Ingress != IngressDirect || s.TLS != TLSWildcard || !s.PublicName {
		t.Errorf("spec = %+v", s)
	}
	if s := mustParse(t, "tls: wildcard\npublic_name: false\n"); s.Ingress != IngressUnset || s.PublicName {
		t.Errorf("spec = %+v", s)
	}
	if mustParse(t, "tls: wildcard\ncertificate_reload: restart\n").CertificateReload != CertReloadRestart ||
		mustParse(t, "tls: wildcard\ncertificate_reload: memory\n").CertificateReload != CertReloadMemory ||
		mustParse(t, "tls: own\ncertificate_reload: restart\n").CertificateReload != CertReloadRestart ||
		mustParse(t, "tls: own\ncertificate_reload: memory\n").CertificateReload != CertReloadMemory {
		t.Error("certificate_reload")
	}
	if mustParse(t, "tls: own\n").TLS != TLSOwn {
		t.Error("tls own")
	}
	if s := mustParse(t, "routes: /public\ningress: direct\ntls: own\n"); s.Ingress != IngressDirect || s.TLS != TLSOwn {
		t.Errorf("spec = %+v", s)
	}
	if mustParse(t, "renamed_from: qits-certificates\ntls: wildcard\n").TLS != TLSWildcard ||
		mustParse(t, "application: qits-public\ntls: own\n").TLS != TLSOwn {
		t.Error("tls own for others")
	}
	if !mustParse(t, "dns_resolver: true\n").DNSResolver || mustParse(t, "dns_resolver: false\n").DNSResolver {
		t.Error("dns_resolver")
	}
}

func TestExposure(t *testing.T) {
	for v, want := range map[string]Exposure{"": ExposurePublic, "exposure: public\n": ExposurePublic,
		"exposure: private\n": ExposurePrivate, "exposure: isolated\n": ExposureIsolated, "health_path: /q/health/ready\n": ExposurePublic} {
		if got := mustParse(t, v).Exposure; got != want {
			t.Errorf("%q: exposure = %q", v, got)
		}
	}
	s := mustParse(t, "application: qits-public\nhost: public\npublic_name: true\nexposure: isolated\npublishes: 443:8443\npublish_mode: ingress\ntls: wildcard\ncertificate_reload: restart\n")
	if s.Exposure != ExposureIsolated || s.Host != "public" || len(s.Routes) != 0 || !s.PublicName {
		t.Errorf("isolated public host = %+v", s)
	}
	if mustParse(t, "host: lonely\npublic_name: true\n").Host != "lonely" {
		t.Error("a host without routes with a public name")
	}
}

const qitsPublic = "application: qits-public\nhost: public\npublic_name: true\nhealth_path: /q/health/ready\nexposure: isolated\n" +
	"cap_add: NET_ADMIN\npublishes: 443:8443\npublish_mode: host\nupdate_order: stop-first\nstop_grace_period: 15s\n" +
	"memory: 320m\ntls: wildcard\ncertificate_reload: restart\n"

func TestQitsPublicsOwnFileParses(t *testing.T) {
	s, err := Parse(qitsPublic, ".config/qits/deployments.yml of qits-public@abc1234")
	if err != nil {
		t.Fatal(err)
	}
	if s.Exposure != ExposureIsolated || s.PublishMode != PublishModeHost || s.UpdateOrder != UpdateOrderStopFirst || s.Memory != "320m" {
		t.Errorf("spec = %+v", s)
	}
	deepEq(t, s.CapAdd, []string{"NET_ADMIN"})
	if s.Publishes[0].Raw != "443:8443" {
		t.Errorf("publishes = %+v", s.Publishes)
	}
	s = mustParse(t, "application: qits-public\nexposure: private\nhost: public\nroutes: /public\npublic_name: true\npublishes: 9444:8443\npublish_mode: ingress\n")
	if !s.PublicName || s.PublishMode != PublishModeIngress {
		t.Errorf("spec = %+v", s)
	}
}

func TestTakesHostFrom(t *testing.T) {
	direct := "exposure: private\nroutes: /artifacts\ningress: direct\ntls: wildcard\n"
	if got := mustParse(t, direct+"host: registry\ntakes_host_from: qits-artifacts\n").TakesHostFrom; got != "qits-artifacts" {
		t.Errorf("takes_host_from = %q", got)
	}
	if got := mustParse(t, direct+"host: registry\n").TakesHostFrom; got != "" {
		t.Errorf("takes_host_from = %q", got)
	}
	if got := mustParse(t, "application: qits-idp-goservice\n"+direct+"host: idp\ntakes_host_from: qits-idp\n").TakesHostFrom; got != "qits-idp" {
		t.Errorf("takes_host_from = %q", got)
	}
}

const edgePrivateVariant = "application: qits-edge-private\nimage: qits-edge\nexposure: private\ncap_add: NET_ADMIN\npublish_mode: host\n" +
	"update_order: stop-first\npublishes: 51820:51820/udp\n" +
	"volumes: private:wireguard:/work/.wireguard, shared:qits-edge-letsencrypt:/work/.letsencrypt:ro\n" +
	"health_cmd: curl -fsS http://localhost:80/q/health/ready || exit 1\n" +
	"resources: postgresql:edge:qits_edge_private, postgresql:eventstream:qits_edge_private_eventstream, idp:client\n"

func TestTheEdgesPrivateVariantParsesWithEveryKeyItNeeds(t *testing.T) {
	s, err := Parse(edgePrivateVariant, variantSource)
	if err != nil {
		t.Fatal(err)
	}
	if s.Application != "qits-edge-private" || s.Image != "qits-edge" || s.Exposure != ExposurePrivate || s.PublishMode != PublishModeHost ||
		s.HealthCmd != "curl -fsS http://localhost:80/q/health/ready || exit 1" || s.HealthPath != "" || len(s.Variants) != 0 {
		t.Errorf("spec = %+v", s)
	}
	deepEq(t, s.Volumes, []VolumeSpec{
		{Scope: VolumePrivate, Name: "wireguard", Target: "/work/.wireguard"},
		{Scope: VolumeShared, Name: "qits-edge-letsencrypt", Target: "/work/.letsencrypt", ReadOnly: true},
	})
	deepEq(t, s.Resources, []ResourceSpec{
		{Type: ResourcePostgres, Name: "edge", Database: "qits_edge_private"},
		{Type: ResourcePostgres, Name: "eventstream", Database: "qits_edge_private_eventstream"},
		{Type: ResourceIdpClient, Name: "idp"},
	})
	if err := CheckVariant(s, "private", "qits-edge", "deployments.private.yml"); err != nil {
		t.Fatal(err)
	}

	withSysctls := strings.Replace(edgePrivateVariant, "update_order: stop-first\npublishes: 51820:51820/udp\n",
		"update_order: stop-first\nsysctls: net.ipv4.ip_forward=0, net.ipv4.conf.all.forwarding=0, net.ipv6.conf.all.forwarding=0\npublishes: 47812:47812/udp\nstop_grace_period: 10m\n", 1)
	s, err = Parse(withSysctls, variantSource)
	if err != nil {
		t.Fatal(err)
	}
	deepEq(t, s.Sysctls, []string{"net.ipv4.ip_forward=0", "net.ipv4.conf.all.forwarding=0", "net.ipv6.conf.all.forwarding=0"})
	if s.UpdateOrder != UpdateOrderStopFirst || s.StopGracePeriod != 10*time.Minute {
		t.Errorf("spec = %+v", s)
	}
	if err := CheckVariant(s, "private", "qits-edge", "deployments.private.yml"); err != nil {
		t.Fatal(err)
	}

	s, err = Parse("application: qits-edge-private\nimage: qits-edge\nimage_defaults: QITS_EDGE_ACME_ENABLED=false\n", variantSource)
	if err != nil {
		t.Fatal(err)
	}
	deepEq(t, s.ImageDefaults, map[string]string{"QITS_EDGE_ACME_ENABLED": "false"})
	if err := CheckVariant(s, "private", "qits-edge", "deployments.private.yml"); err != nil {
		t.Fatal(err)
	}
}

const edgePrivateWriter = "application: qits-edge-private\nimage: qits-edge\nexposure: private\n" +
	"volumes: private:wireguard:/work/.wireguard, shared:qits-edge-letsencrypt:/work/.letsencrypt\n" +
	"inherit_settings: QITS_EDGE_DNS_NODE_ADDRESS, QITS_EDGE_ACME_EMAIL\n"

func TestTheOwnersVariantMountsTheLetsencryptVolumeReadWriteAndInheritsTwoSettings(t *testing.T) {
	s, err := ParseVariant(edgePrivateWriter, variantSource)
	if err != nil {
		t.Fatal(err)
	}
	deepEq(t, s.Volumes[1], VolumeSpec{Scope: VolumeShared, Name: "qits-edge-letsencrypt", Target: "/work/.letsencrypt"})
	deepEq(t, s.InheritSettings, []string{"QITS_EDGE_DNS_NODE_ADDRESS", "QITS_EDGE_ACME_EMAIL"})
	if err := CheckVariant(s, "private", "qits-edge", variantSource); err != nil {
		t.Fatal(err)
	}
	if len(mustParse(t, "").InheritSettings) != 0 {
		t.Error("a file without inherit_settings inherits nothing")
	}
}

func TestRetiredSettingsAreReadInAMainAndInAVariantFile(t *testing.T) {
	const yaml = "retired-settings: OLD_KEY, SHOP_TOKEN\n"
	want := []string{"OLD_KEY", "SHOP_TOKEN"}
	deepEq(t, mustParse(t, yaml+"image_defaults: OTHER=x\n").RetiredSettings, want)
	s, err := ParseVariant(yaml+"inherit_settings: OTHER\n", variantSource)
	if err != nil {
		t.Fatal(err)
	}
	deepEq(t, s.RetiredSettings, want)
	if len(mustParse(t, "").RetiredSettings) != 0 {
		t.Error("a file without retired-settings retires nothing")
	}
}

func checkVariantMessage(t *testing.T, s Spec, mainApp string, want ...string) {
	t.Helper()
	err := CheckVariant(s, "private", mainApp, variantSource)
	if err == nil {
		t.Fatalf("CheckVariant(%+v) accepted", s)
	}
	if !strings.HasPrefix(err.Error(), variantSource) {
		t.Errorf("names the file: %q", err.Error())
	}
	for _, w := range want {
		if !strings.Contains(err.Error(), w) {
			t.Errorf("message %q lacks %q", err.Error(), w)
		}
	}
}

func TestAVariantFileMustNameADistinctApplicationAndNoVariantsOrPredecessor(t *testing.T) {
	checkVariantMessage(t, mustParse(t, ""), "qits-edge", "variant `private` must declare application")
	checkVariantMessage(t, mustParse(t, "application: qits-edge\n"), "qits-edge", "cannot equal main application `qits-edge`")
	checkVariantMessage(t, mustParse(t, "application: qits-edge-private\nvariants: again\n"), "qits-edge", "variant file cannot declare variants")
	checkVariantMessage(t, mustParse(t, "application: qits-edge-private\nrenamed_from: qits-old\n"), "qits-edge", "variant file cannot declare renamed_from")
}

func TestAnotherApplicationsVariantMayNotMountTheLetsencryptVolumeReadWrite(t *testing.T) {
	s, err := ParseVariant("application: qits-other-private\nvolumes: shared:qits-edge-letsencrypt:/work/.letsencrypt\n", variantSource)
	if err != nil {
		t.Fatal(err)
	}
	checkVariantMessage(t, s, "qits-other", "shared volume `qits-edge-letsencrypt` is owned by qits-edge and must be :ro")
	s, err = ParseVariant("application: qits-other-private\nvolumes: shared:qits-edge-letsencrypt:/work/.letsencrypt:ro, shared:qits_shared_m2:/m2\n", variantSource)
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckVariant(s, "private", "qits-other", variantSource); err != nil {
		t.Fatal(err)
	}
}

func TestOnlyTheGatewayAndTheEdgesVariantsMayReadTheTunnelKey(t *testing.T) {
	key := func(app string) Spec {
		s, err := ParseVariant("application: "+app+"\nvolumes: shared:qits-edge-private-wireguard:/k:ro\n", variantSource)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	if err := CheckVariant(key("qits-edge-private"), "private", "qits-edge", variantSource); err != nil {
		t.Errorf("a variant of the owner reads it: %v", err)
	}
	if err := CheckVariant(key("qits-gateway"), "private", "qits-gateway-main", variantSource); err != nil {
		t.Errorf("the gateway reads it: %v", err)
	}
	checkVariantMessage(t, key("qits-ci-private"), "qits-ci", "shared volume `qits-edge-private-wireguard` cannot be mounted by qits-ci-private")
}

func TestEffectiveApplicationAndBrowserHost(t *testing.T) {
	if got := (Spec{Application: "qits-ci"}).EffectiveApplication("qits-ci-service"); got != "qits-ci" {
		t.Errorf("got %q", got)
	}
	if got := (Spec{}).EffectiveApplication("qits-ci-service"); got != "qits-ci-service" {
		t.Errorf("got %q", got)
	}
	for _, c := range []struct {
		spec Spec
		app  string
		want string
	}{
		{Spec{Host: "registry", Routes: []string{"/artifacts"}}, "qits-artifacts", "registry"},
		{Spec{Routes: []string{"/ci"}}, "qits-ci", "ci"},
		{Spec{BrowserHostDeclared: true}, "plain-app", "plain-app"},
		{Spec{}, "qits-ci", ""},
	} {
		if got := c.spec.EffectiveBrowserHost(c.app); got != c.want {
			t.Errorf("EffectiveBrowserHost(%+v, %q) = %q, want %q", c.spec, c.app, got, c.want)
		}
	}
}

// --- OwnSpecTest: this service deploys itself, so its own file is parsed with the real parser ---

func TestOwnSpecDeclaresTheServedPrefixAndIsReachedDirectly(t *testing.T) {
	s := ownSpec(t)
	deepEq(t, s.Routes, []string{"/deployments"})
	if !strings.HasPrefix(s.ApiDocs, "/deployments/") {
		t.Errorf("api-docs %q is not under the served prefix", s.ApiDocs)
	}
	if s.Ingress != IngressDirect || s.TLS != TLSWildcard {
		t.Errorf("the deployer is reached directly: %+v", s)
	}
	// The health path, where stated, is the one the served prefix implies.
	if s.HealthPath != "" && s.HealthPath != "/deployments/q/health/ready" {
		t.Errorf("health_path = %q", s.HealthPath)
	}
	if s.EffectiveBrowserHost("qits-deployments-goservice") != "deployments" {
		t.Errorf("browser host = %q", s.EffectiveBrowserHost("qits-deployments-goservice"))
	}
}

func ownSpec(t *testing.T) Spec {
	t.Helper()
	path := filepath.Join("..", "..", ".config", "qits", "deployments.yml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	s, err := Parse(string(raw), path)
	if err != nil {
		t.Fatalf("own deployments.yml: %v", err)
	}
	return s
}
