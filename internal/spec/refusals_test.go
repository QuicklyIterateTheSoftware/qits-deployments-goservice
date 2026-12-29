package spec

import (
	"strings"
	"testing"
)

// Ported from DeploymentSpecParserTest: every refusal of the strict reader, each naming the file
// (and, for a per-line refusal, the line) a person has to go and fix. The Java messages are
// worded differently; what is held here is that the file is refused, that the message names the
// source, and the fragment of Go's message that says what is wrong.

const source = ".config/qits/deployments.yml of qits-idp@abc1234"

func mustParse(t *testing.T, yaml string) Spec {
	t.Helper()
	s, err := Parse(yaml, source)
	if err != nil {
		t.Fatalf("Parse(%q): %v", yaml, err)
	}
	return s
}

func messageOf(t *testing.T, yaml string) string {
	t.Helper()
	_, err := Parse(yaml, source)
	if err == nil {
		t.Fatalf("Parse(%q) accepted, want a refusal", yaml)
	}
	if !strings.HasPrefix(err.Error(), source) {
		t.Fatalf("every error names the file: %q", err.Error())
	}
	return err.Error()
}

type refusal struct {
	yaml string
	want []string // fragments the message must contain
}

func checkRefusals(t *testing.T, cases []refusal) {
	t.Helper()
	for _, c := range cases {
		t.Run(strings.ReplaceAll(c.yaml, "\n", `\n`), func(t *testing.T) {
			msg := messageOf(t, c.yaml)
			for _, w := range c.want {
				if !strings.Contains(msg, w) {
					t.Errorf("message %q lacks %q", msg, w)
				}
			}
		})
	}
}

func r(yaml string, want ...string) refusal { return refusal{yaml: yaml, want: want} }

func TestTheFileShapeIsFlatKeyValue(t *testing.T) {
	checkRefusals(t, []refusal{
		r("available_on_env: false\n  deployment_target: platform\n", ":2:", "indented lines are not supported"),
		r("resources: postgresql:db\n  - postgresql:other\n", ":2:", "indented"),
		r("  application: foo\n", ":1:", "indented"),
		r("\tapplication: foo\n", "indented"),
		r("just a sentence\n", ":1:", "expected key: value"),
		r(": value\n", "expected key: value"),
		r("routes: /ci\nroutes: /cd\n", ":2:", "duplicate key `routes`"),
		r("deployment_target: environment\ndeployment_target: platform\n", "duplicate key `deployment_target`"),
		r("deployment_target: platform\ndeployment_target: platform\n", "duplicate key"),
		r("exposure: public\nexposure: private\n", "duplicate key `exposure`"),
		r("binds: /a:/a\nbinds: /b:/b\n", "duplicate key"),
		r("publishes: 1:1\npublishes: 2:2\n", "duplicate key"),
		r("aliases: a\naliases: b\n", "duplicate key"),
		r("image_defaults: A=x\nimage_defaults: B=y\n", "duplicate key"),
		r("ingress: direct\ningress: direct\n", "duplicate key `ingress`"),
		r("application: qits-ci\napplication: qits-ci\n", "duplicate"),
		r("renamed_from: qits-platform-idp\nrenamed_from: qits-platform-idp\n", "duplicate"),
	})
}

func TestAnUnknownKeyIsAnError(t *testing.T) {
	checkRefusals(t, []refusal{
		r("deployment_targets: platform\n", "unknown key `deployment_targets`"),
		r("deployment_target: platform\nbranch: release\n", ":2:", "unknown key `branch`"),
		r("bind: /a:/a\n", "unknown key `bind`"),
		r("exposures: public\n", "unknown key"),
		r("variant: private\n", "unknown key"),
		r("sysctl: net.ipv4.ip_forward=0\n", "unknown key"),
		r("image_default: A=x\n", "unknown key"),
		r("port: 8080\n", "unknown key"),
	})
}

func TestApplicationAndRenamedFromAreStoredNames(t *testing.T) {
	var cases []refusal
	for _, bad := range []string{"Qits-CI", "qits/ci", "qits ci", "qits.ci", "-qits-ci", "qits-ci-", "", strings.Repeat("c", 64)} {
		cases = append(cases, r("application: "+bad+"\n", "application name"))
		cases = append(cases, r("renamed_from: "+bad+"\n", "renamed_from"))
	}
	cases = append(cases,
		r("renamed_from: qits-a, qits-b\n", "renamed_from"),
		r("application: qits-idp\nrenamed_from: qits-idp\n", "renamed_from cannot equal application `qits-idp`"),
	)
	checkRefusals(t, cases)
}

func TestScalarKeysRefuseWhatTheyCannotRead(t *testing.T) {
	checkRefusals(t, []refusal{
		r("available_on_env: yes\n", "available_on_env must be true or false, got `yes`"),
		r("health_path: q/health/ready\n", "health path"),
		r("health_path: /q/health/ready?x=1\n", "health path"),
		r("health_path:\n", "health path"),
		r("health_cmd:\n", "invalid health_cmd"),
		r("health_cmd: \"   \"\n", "invalid health_cmd"),
		r("health_cmd: "+strings.Repeat("x", 513)+"\n", "invalid health_cmd"),
		r("health_cmd: a\x07b\n", "invalid health_cmd"),
		r("health_path: /q/health/ready\nhealth_cmd: pg_isready\n", "health_path and health_cmd are mutually exclusive"),
		r("health_cmd: pg_isready\nhealth_path: /q/health/ready\n", "health_cmd"),
		r("deploy_branches: ../../etc\n", "branch"),
		r("deploy_branches: environment/prod,\n", "blank entry in deploy_branches"),
		r("deploy_branches:\n", "deploy_branches cannot be empty"),
		r("update_order: rolling\n", "start-first", "stop-first", "rolling"),
		r("update_order: STOP_FIRST\n", "update_order"),
		r("publish_mode: mesh\n", "host", "ingress", "mesh"),
		r("publish_mode: INGRESS\n", "publish_mode"),
		r("image: qits/qits-edge\n", "image name"),
		r("image: Qits-Edge\n", "image name"),
		r("image: qits-edge:1.0\n", "image name"),
	})
}

func TestReplicasMemoryAndStopGraceRefusals(t *testing.T) {
	var cases []refusal
	for _, v := range []string{"0", "6", "-1", "two", "1.5", ""} {
		cases = append(cases, r("replicas: "+v+"\n", "replicas must be between 1 and 5"))
	}
	for _, v := range []string{"", "0", "0m", "-1", "-512m", "1.5g", "512mb", "512 m", "1t", "m", "512x", "05m", "99999999999999999g"} {
		cases = append(cases, r("memory: "+v+"\n", "invalid memory limit"))
	}
	for _, v := range []string{"1k", "5m", "6291455"} {
		cases = append(cases, r("memory: "+v+"\n", "must be at least 6m"))
	}
	cases = append(cases, r("memory: 9999999999999999g\n", "overflows int64"))
	for _, v := range []string{"0s", "0m0s", "61m", "1h1ms", "99999999999s"} {
		cases = append(cases, r("stop_grace_period: "+v+"\n", ":1:", "stop_grace_period must be > 0 and <= 1h"))
	}
	// One whole number per unit, in descending order (Java aStopGraceThatIsNotAPositiveDurationIsAnError).
	for _, v := range []string{"ten minutes", "10", "10M", "-30s", "10 m", "1d", "1us", "5ns", "1.5m", "30s9m", "1m1m", "+5s", "\"   \""} {
		cases = append(cases, r("stop_grace_period: "+v+"\n", ":1:", "h, m, s, ms only"))
	}
	cases = append(cases,
		r("stop_grace_period:\n", "stop_grace_period cannot be empty"),
		r("publishes: 8080:8080\nupdate_order: start-first\n", "cannot be combined with update_order: start-first", "state update_order: stop-first"),
		r("publishes: 8080:8080\npublish_mode: host\n", "cannot be combined with update_order: start-first"),
		r("replicas: 2\npublishes: 8080:8080\n", "replicas > 1 cannot be combined with publishes"),
		r("publishes: 8080:8080\nreplicas: 3\n", "publishes"),
		r("replicas: 2\npublish_mode: host\n", "publish_mode: host"),
		r("replicas: 2\nupdate_order: stop-first\n", "update_order: stop-first"),
	)
	checkRefusals(t, cases)
}

func TestRoutesNavigationHostAndApiDocsRefusals(t *testing.T) {
	checkRefusals(t, []refusal{
		r("routes: refinement\n", "invalid route `refinement`"),
		r("routes: /Refinement\n", "invalid route"),
		r("routes: /refinement,/refinement\n", "duplicate route `/refinement`"),
		r("routes: /refinement\nupstream_port: 0\n", "upstream_port must be 1..65535"),
		r("routes: /refinement\nupstream_port: 65536\n", "upstream_port"),
		r("routes: /refinement\nupstream_port: http\n", "upstream_port"),
		r("navigation: Refinement:3\n", "navigation requires routes"),
		r("routes: /refinement\nnavigation: Refinement:0\n", "invalid navigation position"),
		r("routes: /refinement\nnavigation: Refinement\n", "invalid navigation"),
		r("routes: /refinement\nnavigation: :3\n", "invalid navigation"),
		r("routes: /refinement\nnavigation: "+strings.Repeat("R", 121)+":3\n", "invalid navigation label"),
		r("navigation-entries: system.Refinement:3\n", "navigation requires routes"),
		r("host: refinement\n", "host requires routes unless public_name is true"),
		r("host: lonely\nexposure: isolated\n", "host requires routes"),
		r("routes: /ci\nnavigation: CI:1\nnavigation-entries: system.CI:1\n", "navigation and navigation-entries are mutually exclusive"),
		// The slot vocabulary is closed.
		r("routes: /ci\nnavigation-entries: services.CI:1\n", "unknown navigation slot `services`"),
		r("routes: /ci\nnavigation-entries: CI:1\n", "<slot>.<Label>:<pos>"),
		r("routes: /ci\nnavigation-entries: apps.detail.CI:1\n", "unknown navigation slot `apps.detail`"),
		r("routes: /ci\nnavigation-entries: app.details.CI:1\n", "unknown navigation slot `app.details`"),
		// One (slot, label) pair once; the subpath is not part of the claim.
		r("routes: /ci\nnavigation-entries: system.CI:1, system.CI:2\n", "duplicate navigation entry (system, CI)"),
		r("routes: /ci\nnavigation-entries: project.detail.Editor:1=editor, project.detail.Editor:2=terminal\n", "duplicate navigation entry"),
		// A non-blank label and a positive position.
		r("routes: /ci\nnavigation-entries:\n", "navigation-entries cannot be empty"),
		r("routes: /ci\nnavigation-entries: system.CI:1,\n", "blank entry"),
		r("routes: /ci\nnavigation-entries: system.:1\n", "<slot>.<Label>:<pos>"),
		r("routes: /ci\nnavigation-entries: system. :1\n", "invalid navigation label"),
		r("routes: /ci\nnavigation-entries: system.CI:0\n", "invalid navigation position"),
		r("routes: /ci\nnavigation-entries: system.CI\n", "invalid navigation entry"),
		r("routes: /ci\nnavigation-entries: system."+strings.Repeat("C", 65)+":1\n", "invalid navigation label"),
		// The subpath's charset.
		r("routes: /ci\nnavigation-entries: system.CI:1=\n", "invalid navigation subpath"),
		r("routes: /ci\nnavigation-entries: system.CI:1=/api\n", "invalid navigation subpath"),
		r("routes: /ci\nnavigation-entries: system.CI:1=api-docs/\n", "invalid navigation subpath"),
		r("routes: /ci\nnavigation-entries: system.CI:1=Api Docs\n", "invalid navigation subpath"),
		r("routes: /ci\nnavigation-entries: system.CI:1="+strings.Repeat("a", 129)+"\n", "invalid navigation subpath"),
		r("routes: /ci\nnavigation-entries: system.CI:x=api\n", "invalid navigation position `x`"),
		// api-docs sits under a published route, in its own charset.
		r("routes: /ci\napi-docs: /docs/q/swagger-ui\n", "api-docs `/docs/q/swagger-ui` must sit under one of routes"),
		r("routes: /cd\napi-docs: /cdn\n", "api-docs"),
		r("api-docs: /ci/q/swagger-ui\n", "api-docs"),
		r("routes: /ci\napi-docs: ci/q/swagger-ui\n", "invalid api-docs path"),
		r("routes: /ci\napi-docs: /\n", "invalid api-docs path"),
		r("routes: /ci\napi-docs: /ci/Q/Swagger\n", "invalid api-docs path"),
		r("routes: /ci\napi-docs:\n", "invalid api-docs path"),
		r("routes: /ci\napi-docs: /ci/"+strings.Repeat("a", 255)+"\n", "invalid api-docs path"),
		// A host is one DNS label.
		r("routes: /ci\nhost: CI\n", "invalid host label `CI`"),
		r("routes: /ci\nhost: -ci\n", "invalid host label"),
		r("routes: /ci\nhost: ci-\n", "invalid host label"),
		r("routes: /ci\nhost: ci.dev\n", "invalid host label"),
		r("routes: /ci\nhost: "+strings.Repeat("c", 64)+"\n", "invalid host label"),
	})
}

func TestResourceRefusals(t *testing.T) {
	checkRefusals(t, []refusal{
		r("resources: mysql:db\n", "unknown resource kind `mysql`"),
		r("resources: db\n", "invalid resource `db`"),
		r("resources: postgresql:db:qits_a:extra\n", "invalid resource"),
		r("resources: postgresql-monitor:stats:qits_x\n", "postgresql-monitor takes only <name>"),
		r("resources: postgresql-monitor:Stats\n", "resource name"),
		r("resources: postgresql-monitor:idp\n", "reserved"),
		r("resources: postgresql:stats, postgresql-monitor:stats\n", "duplicate resource name `stats`"),
		r("resources: idp\n", "invalid resource `idp`"),
		r("resources: idp:secret\n", "expected `idp:client`"),
		r("resources: idp:client:extra\n", "expected `idp:client`"),
		r("resources: idp:client, idp:client\n", "duplicate resource name `idp`"),
		r("resources: postgresql:idp\n", "reserved"),
		r("resources: postgresql:idp:qits_something\n", "reserved"),
		r("resources: postgresql:DB\n", "resource name"),
		r("resources: postgresql:db name\n", "resource name"),
		r("resources: postgresql:-db\n", "resource name"),
		r("resources: postgresql:db-\n", "resource name"),
		r("resources: postgresql:db:postgres\n", "qits_"),
		r("resources: postgresql:db:template1\n", "qits_"),
		r("resources: postgresql:db:pg_catalog\n", "qits_"),
		r("resources: postgresql:db:qits_a; drop database x\n", "qits_"),
		r("resources:\n", "resources cannot be empty"),
		r("resources: postgresql:db,\n", "blank entry in resources"),
		r("resources: postgresql:db, ,postgresql:other\n", "blank entry in resources"),
		r("resources: postgresql:db, postgresql:db\n", "duplicate resource name `db`"),
		r("resources: postgresql:a:qits_x, postgresql:b:qits_x\n", "duplicate database name `qits_x`"),
	})
}

func TestVolumeAndBindRefusals(t *testing.T) {
	checkRefusals(t, []refusal{
		r("volumes: bind:/var/run/docker.sock:/var/run/docker.sock\n", "volume scope must be private or shared, got `bind`"),
		r("volumes: private:/var/run:/var/run\n", "invalid private volume name `/var/run`"),
		r("volumes: shared:qits_shared_maven:/m2\n", "shared volume `qits_shared_maven` is not in the allowlist"),
		r("volumes: private:data:data\n", "invalid mount target `data`"),
		r("volumes: private:data:/\n", "invalid mount target `/`"),
		r("volumes: private:data:/"+strings.Repeat("a", 255)+"\n", "invalid mount target"),
		r("volumes: private:data:/data:rw\n", "only `ro` allowed"),
		r("volumes: private:DATA:/data\n", "invalid private volume name"),
		r("volumes: private:my data:/data\n", "invalid private volume name"),
		r("volumes: private:-data:/data\n", "invalid private volume name"),
		r("volumes: private:data-:/data\n", "invalid private volume name"),
		r("volumes:\n", "volumes cannot be empty"),
		r("volumes: private:data:/data,\n", "blank entry in volumes"),
		r("volumes: private:data:/data, ,shared:qits_shared_m2:/m2\n", "blank entry in volumes"),
		r("volumes: private:data\n", "invalid volume `private:data`"),
		r("volumes: private:data:/data:ro:extra\n", "invalid volume"),
		r("volumes: private:data:/data, shared:qits_shared_m2:/data\n", "duplicate mount target `/data`"),
		r("volumes: private:data:/data, private:data:/other\n", "duplicate volume `private:data`"),
		r("volumes: shared:qits-edge-letsencrypt:/work/.letsencrypt\n", "owned shared volume `qits-edge-letsencrypt` must be mounted :ro"),
		r("application: qits-edge\nvolumes: shared:qits-edge-letsencrypt:/work/.letsencrypt\n", "must be mounted :ro"),
		r("volumes: shared:qits-edge-private-wireguard:/import/edge-wireguard\n", "must be mounted :ro"),
		r("binds: var/run/docker.sock:/var/run/docker.sock\n", "invalid bind source"),
		r("binds: /var/run/docker.sock:docker.sock\n", "invalid bind target"),
		r("binds: /var/run/docker.sock\n", "invalid bind"),
		r("binds: /a:/b:c:d\n", "invalid bind"),
		r("binds: /a:/b:rw\n", "only `ro` allowed"),
		r("binds: /my dir:/b\n", "invalid bind source"),
		r("binds: /a:/b,\n", "blank entry"),
		r("binds: /a:/data, /b:/data\n", "duplicate mount target `/data`"),
		r("volumes: private:data:/data\nbinds: /srv/data:/data\n", ":2:", "duplicate mount target"),
		r("binds: /srv/data:/data\nvolumes: private:data:/data\n", ":2:", "duplicate mount target"),
	})
}

func TestTheEdgeWireguardKeyIsReaderBound(t *testing.T) {
	checkRefusals(t, []refusal{
		r("application: qits-mirror\nvolumes: shared:qits-edge-private-wireguard:/k:ro\n", "cannot be mounted by qits-mirror"),
		r("volumes: shared:qits-edge-private-wireguard:/k:ro\n", "cannot be mounted"),
		r("volumes: shared:qits-edge-private-wireguard:/k:ro\napplication: qits-mirror\n", "cannot be mounted by qits-mirror"),
	})
}

func TestPublishAndAliasRefusals(t *testing.T) {
	checkRefusals(t, []refusal{
		r("publishes: 8080:${QITS_PORT}\n", "unexpected `$`"),
		r("publishes: ${QITS_PORT}0:8080\n", "only `${QITS_PORT}` placeholder"),
		r("publishes: ${QITS_PORT}:${QITS_PORT}\n", "unexpected `$`"),
		r("publishes: ${QITS_PORT}\n", "invalid publish"),
		r("publishes: ${QITS_HTTPS_PORT}:8443\n", "only `${QITS_PORT}` placeholder"),
		r("publishes: $PORT:8080\n", "only `${QITS_PORT}` placeholder"),
		r("publishes: ${QITS_PORT}:8080, ${QITS_PORT}:9090\n", "duplicate publish `${QITS_PORT}/tcp`"),
		r("publishes: 8080\n", "invalid publish `8080`"),
		r("publishes: 1.2.3.4:1:2:3\n", "invalid publish"),
		r("publishes: 8080:8080/sctp\n", "invalid publish protocol `sctp`"),
		r("publishes: 70000:8080\n", "invalid published port `70000`"),
		r("publishes: eighty:8080\n", "invalid published port"),
		r("publishes: 0:8080\n", "invalid published port"),
		r("publishes: 8080:0\n", "invalid target port"),
		r("publishes: 8080:eighty\n", "invalid target port"),
		r("publishes: localhost:8080:8080\n", "invalid publish IP `localhost`"),
		r("publishes: 8080:8080,\n", "blank entry"),
		r("publishes: 8080:8080, 8080:9090\n", "duplicate publish `8080/tcp`"),
		r("publishes: 8080:8080, 8080:9090/tcp\n", "8080/tcp"),
		r("aliases: my alias\n", "invalid alias `my alias`"),
		r("aliases: a.${QITS_DOMAIN}\n", "placeholder"),
		r("aliases: $HOME.localhost\n", "placeholder"),
		r("aliases: a,\n", "blank entry"),
		r("aliases: a.localhost, a.localhost\n", "duplicate alias `a.localhost`"),
	})
}

func TestCapabilityVariantSysctlRefusals(t *testing.T) {
	checkRefusals(t, []refusal{
		r("cap_add: CAP_NET_ADMIN\n", "strip CAP_ prefix"),
		r("cap_add: SYS_ADMIN\n", "capability `SYS_ADMIN` is not allowed"),
		r("cap_add: net_admin\n", "is not allowed"),
		r("cap_add: NET_ADMIN, NET_ADMIN\n", "duplicate capability"),
		r("cap_add: NET_ADMIN,\n", "blank entry"),
		r("variants: Private\n", "invalid variant name"),
		r("variants: 2nd\n", "invalid variant name"),
		r("variants: a.b\n", "invalid variant name"),
		r("variants: "+strings.Repeat("a", 32)+"\n", "invalid variant name"),
		r("variants: private, private\n", "duplicate variant"),
		r("variants: private,\n", "blank entry"),
		r("sysctls: net.ipv4.ip_forward=1\n", "sysctl `net.ipv4.ip_forward=1` is not allowed"),
		r("sysctls: kernel.shmmax=0\n", "is not allowed"),
		r("sysctls: net.ipv4.ip_forward\n", "invalid sysctl"),
		r("sysctls: =0\n", "invalid sysctl"),
		r("sysctls: net.ipv4.ip_forward=\n", "is not allowed"),
		r("sysctls: net.ipv4.ip_forward=0, net.ipv4.ip_forward=0\n", "duplicate sysctl"),
		r("sysctls: net.ipv4.ip_forward=0,\n", "blank entry"),
		r("sysctls:\n", "sysctls cannot be empty"),
	})
}

func TestRetiredSettingsRefusals(t *testing.T) {
	cases := []refusal{
		r("retired-mounts:\n", "retired-mounts cannot be empty"),
		r("retired-mounts: data\n", "is not the path of a mount"),
		r("retired-mounts: /a, /b, /a\n", "duplicate retired-mounts path `/a`"),
		r("retired-settings:\n", "retired-settings cannot be empty"),
		r("retired-settings: A,\n", "blank entry in retired-settings"),
		r("retired-settings: lower\n", "not an environment variable name"),
		r("retired-settings: A=x\n", "not an environment variable name"),
		r("retired-settings: A, B, A\n", "duplicate retired-settings key `A`"),
		r("retired-settings: QITS_TRUST_ANCHORS\n", "owned by the deployer and cannot be in retired-settings"),
		r("retired-settings: QITS_RESOURCE_DB_URL\n", "owned by the deployer"),
		r("retired-settings: A\nretired-settings: B\n", "duplicate key"),
		r("retired_settings: A\n", "unknown key `retired_settings`"),
		r("retired-settings: A, B\nimage_defaults: B=x\n", "`B` is in retired-settings and in image_defaults"),
		r("image_defaults: B=x\nretired-settings: B\n", "`B` is in retired-settings and in image_defaults"),
	}
	checkRefusals(t, cases)
	_, err := ParseVariant("inherit_settings: A, B\nretired-settings: B\n", variantSource)
	if err == nil || !strings.HasPrefix(err.Error(), variantSource) || !strings.Contains(err.Error(), "`B` is in retired-settings and in inherit_settings") {
		t.Errorf("ParseVariant = %v", err)
	}
}

func TestImageDefaultsAndInheritSettingsRefusals(t *testing.T) {
	cases := []refusal{
		r("image_defaults: A\n", "invalid image_defaults entry `A`"),
		r("image_defaults: A=\n", "image_defaults value for `A` cannot be empty"),
		r("image_defaults: A= \n", "cannot be empty"),
		r("image_defaults: =x\n", "invalid image_defaults entry"),
		r("image_defaults: lower=x\n", "not an environment variable name"),
		r("image_defaults: 1A=x\n", "not an environment variable name"),
		r("image_defaults: A-B=x\n", "not an environment variable name"),
		r("image_defaults: A=x, A=y\n", "duplicate image_defaults key `A`"),
		r("image_defaults: A=x, A=x\n", "duplicate image_defaults key `A`"),
		r("image_defaults: A=x,\n", "blank entry"),
		r("image_defaults:\n", "cannot be empty"),
		r("image_defaults: "+strings.Repeat("A", 256)+"=x\n", "not an environment variable name"),
		r("inherit_settings: QITS_EDGE_ACME_EMAIL\n", "inherit_settings is only valid in a variant file"),
	}
	for _, key := range []string{"QITS_ENVIRONMENT", "QITS_APPLICATION", "QITS_VARIANT", "QITS_DOMAIN", "OTEL_RESOURCE_ATTRIBUTES",
		"QUARKUS_OTEL_RESOURCE_ATTRIBUTES", "OTEL_SERVICE_NAME", "QUARKUS_OTEL_SERVICE_NAME", "QITS_RESOURCE_DB_URL"} {
		cases = append(cases, r("image_defaults: A=x, "+key+"=y\n", "`"+key+"` is owned by the deployer"))
	}
	checkRefusals(t, cases)

	for _, c := range []refusal{
		r("inherit_settings: qits_lower\n", "not an environment variable name"),
		r("inherit_settings: A, A\n", "duplicate inherit_settings key `A`"),
		r("inherit_settings: A,\n", "blank entry"),
		r("inherit_settings: QITS_TRUST_ANCHORS\n", "owned by the deployer"),
	} {
		_, err := ParseVariant(c.yaml, variantSource)
		if err == nil || !strings.HasPrefix(err.Error(), variantSource) {
			t.Errorf("ParseVariant(%q) = %v, want a refusal naming the file", c.yaml, err)
			continue
		}
		for _, w := range c.want {
			if !strings.Contains(err.Error(), w) {
				t.Errorf("message %q lacks %q", err.Error(), w)
			}
		}
	}
}

func TestAccessKeyRefusals(t *testing.T) {
	direct := "exposure: private\nroutes: /artifacts\ningress: direct\ntls: wildcard\n"
	checkRefusals(t, []refusal{
		r("exposure: both\n", ":1:", "exposure `both` is retired (qits-2174)"),
		r("exposure: internal\n", "exposure must be public, private, or isolated, got `internal`"),
		r("exposure: Private\n", "exposure must be"),
		r("exposure:\n", "exposure must be"),
		r("routes: /ci\ningress: edge\ntls: wildcard\n", ":2:", "ingress `edge` is retired", "`direct`"),
		r("ingress: direct\n", "ingress: direct requires tls (wildcard or own)"),
		r("ingress: tunnel\n", "ingress must be `direct`, got `tunnel`"),
		r("ingress:\n", "ingress must be `direct`"),
		r("tls: letsencrypt\n", "tls must be wildcard or own, got `letsencrypt`"),
		r("tls:\n", "tls must be wildcard or own"),
		r("public_name: yes\n", "public_name must be true or false"),
		r("dns_resolver: 1\n", "dns_resolver must be true or false"),
		r("certificate_reload: restart\n", "certificate_reload requires tls"),
		r("tls: wildcard\ncertificate_reload: reboot\n", "certificate_reload must be memory or restart, got `reboot`"),
		r("renamed_from: qits-certificates\ntls: own\ningress: direct\n", "tls: own cannot be declared by the certificates service itself"),
		r("application: qits-certificates\ntls: own\n", "tls: own cannot be declared"),
		r("application: qits-certificates-goservice\ntls: own\n", "tls: own cannot be declared"),
		r("renamed_from: qits-certificates-goservice\ntls: own\n", "tls: own cannot be declared"),
		// An isolated service takes nothing that needs a network.
		r("exposure: isolated\nroutes: /x\n", "exposure: isolated forbids routes, aliases, resources, ingress, and dns_resolver"),
		r("exposure: isolated\naliases: other\n", "exposure: isolated forbids"),
		r("exposure: isolated\nresources: idp:client\n", "exposure: isolated forbids"),
		r("exposure: isolated\ningress: direct\ntls: wildcard\n", "exposure: isolated forbids"),
		r("exposure: isolated\ndns_resolver: true\n", "exposure: isolated forbids"),
		// takes_over_publishes_from is retired (qits-4310), whatever it names.
		r("publishes: 47812:47812/udp\ntakes_over_publishes_from: qits-edge-private\n", ":2:", "takes_over_publishes_from is retired (qits-4310)", "Remove the line"),
		r("takes_over_publishes_from: Bad_Name\n", ":1:", "takes_over_publishes_from is retired"),
		// takes_host_from needs a host and direct ingress, and never the identity provider.
		r(direct+"takes_host_from: qits-artifacts\n", "takes_host_from requires host, ingress: direct, and public_name: false"),
		r("exposure: private\nroutes: /a\nhost: registry\ntakes_host_from: qits-artifacts\n", "takes_host_from requires host"),
		r(direct+"host: registry\npublic_name: true\ntakes_host_from: qits-artifacts\n", "takes_host_from requires"),
		r(direct+"host: idp\ntakes_host_from: qits-x\n", "idp host sharing is restricted to qits-idp -> qits-idp-goservice"),
		r(direct+"host: login\ntakes_host_from: qits-idp\n", "idp host sharing is restricted"),
		r("application: qits-other\n"+direct+"host: idp\ntakes_host_from: qits-idp\n", "idp host sharing is restricted"),
		r("application: qits-a\n"+direct+"host: a\ntakes_host_from: qits-a\n", "takes_host_from cannot equal application"),
		r(direct+"host: a\ntakes_host_from: Bad_Name\n", ":6:", "takes_host_from"),
	})
}

func TestCheckTLSRefusesOwnForTheConfiguredCertificatesApplication(t *testing.T) {
	own := mustParse(t, "tls: own\n")
	if err := CheckTLS(own, "qits-certs-next", " qits-certs-next ", "deployments.yml of qits-certs-next"); err == nil || !strings.Contains(err.Error(), "(qits-certs-next)") {
		t.Fatalf("the configured name: %v", err)
	}
	if err := CheckTLS(own, "qits-certificates-goservice", "", "x"); err == nil {
		t.Fatal("a known name, whatever is configured")
	}
	// Anyone else, and the wildcard for qits-certificates, passes.
	if err := CheckTLS(own, "qits-public", "qits-certificates-goservice", "x"); err != nil {
		t.Fatal(err)
	}
	if err := CheckTLS(mustParse(t, "tls: wildcard\n"), "qits-certificates-goservice", "qits-certificates-goservice", "x"); err != nil {
		t.Fatal(err)
	}
}

func TestAPublishThatDemandsAnIPIsRefusedRatherThanWidened(t *testing.T) {
	if err := CheckPublishes(mustParse(t, "update_order: stop-first\npublishes: 8080:8080, 0.0.0.0:8081:8080\n").Publishes); err != nil {
		t.Fatal(err)
	}
	err := CheckPublishes(mustParse(t, "publish_mode: ingress\npublishes: 443:8443, 127.0.0.1:9000:9000\n").Publishes)
	if err == nil || !strings.Contains(err.Error(), "cannot publish 9000 on 127.0.0.1") {
		t.Fatalf("got %v", err)
	}
}
