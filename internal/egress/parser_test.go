package egress

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// Ported from EgressDeclarationParserTest: every rule of .config/qits/egress.yml, one refusal at a time.

const egressSource = ".config/qits/egress.yml of qits-edge@2026.1201.101010"

const httpsTarget = "target: https://api.hetzner.cloud"

// oneRoute is a file of one route with these lines under its `- name: r` line.
func oneRoute(lines ...string) string {
	var b strings.Builder
	b.WriteString("version: 1\nroutes:\n  - name: r\n")
	for _, l := range lines {
		b.WriteString("    " + l + "\n")
	}
	return b.String()
}

func mustParse(t *testing.T, yaml string) []Route {
	t.Helper()
	routes, err := ParseApplication(yaml, egressSource)
	if err != nil {
		t.Fatalf("ParseApplication(%q): %v", yaml, err)
	}
	return routes
}

// refusal asserts the application file is refused, naming the source, and returns the message.
func refusal(t *testing.T, yaml string) string {
	t.Helper()
	_, err := ParseApplication(yaml, egressSource)
	if err == nil {
		t.Fatalf("ParseApplication(%q) accepted, want refusal", yaml)
	}
	if !strings.HasPrefix(err.Error(), egressSource) {
		t.Fatalf("refusal %q does not start with the source", err)
	}
	return err.Error()
}

func projectRefusal(t *testing.T, yaml, slug string) string {
	t.Helper()
	_, err := ParseProject(yaml, egressSource, slug)
	if err == nil {
		t.Fatalf("ParseProject(%q, %q) accepted, want refusal", yaml, slug)
	}
	if !strings.HasPrefix(err.Error(), egressSource) {
		t.Fatalf("refusal %q does not start with the source", err)
	}
	return err.Error()
}

func strp(s string) *string { return &s }

func TestTheDossiersExampleParsesWithItsMethodsSorted(t *testing.T) {
	routes := mustParse(t, `# Routes this application sends through qits-egress (qits-2523).
version: 1
routes:
  - name: hetzner                       # [a-z][a-z0-9-]{0,62}
    target: https://api.hetzner.cloud   # https://<host>[:port][/base path]
    secret: HETZNER_DNS                 # [A-Z][A-Z0-9_]{0,63}
    inject: bearer                      # bearer | header:<Header-Name>
    methods: [GET, POST, PUT, DELETE]   # HTTP methods
`)
	want := []Route{{
		Name: "hetzner", Target: "https://api.hetzner.cloud",
		Secret: strp("HETZNER_DNS"), Inject: strp("bearer"),
		Methods: []string{"DELETE", "GET", "POST", "PUT"},
	}}
	if !reflect.DeepEqual(routes, want) {
		t.Fatalf("got %+v, want %+v", routes, want)
	}
}

func TestAcceptedShapes(t *testing.T) {
	t.Run("platform route takes no secret and no injection", func(t *testing.T) {
		r := mustParse(t, oneRoute("target: platform:projects", "methods: [GET]"))[0]
		if r.Target != "platform:projects" || r.Secret != nil || r.Inject != nil {
			t.Fatalf("got %+v", r)
		}
	})
	t.Run("methods as block list and CONNECT is a method", func(t *testing.T) {
		r := mustParse(t, oneRoute(httpsTarget, "secret: S", "inject: header:X-Api-Key", "methods:", "  - CONNECT", "  - GET"))[0]
		if !reflect.DeepEqual(r.Methods, []string{"CONNECT", "GET"}) || *r.Inject != "header:X-Api-Key" {
			t.Fatalf("got %+v", r)
		}
	})
	t.Run("quoted values and quoted methods", func(t *testing.T) {
		r := mustParse(t, oneRoute(`target: "https://api.hetzner.cloud"`, "secret: 'S'", `inject: "bearer"`, `methods: ["GET", 'PUT']`))[0]
		if r.Target != "https://api.hetzner.cloud" || *r.Secret != "S" || !reflect.DeepEqual(r.Methods, []string{"GET", "PUT"}) {
			t.Fatalf("got %+v", r)
		}
	})
	t.Run("target with port and base path", func(t *testing.T) {
		r := mustParse(t, oneRoute("target: https://dns.example:8443/v1", "secret: S", "inject: bearer", "methods: [GET]"))[0]
		if r.Target != "https://dns.example:8443/v1" {
			t.Fatalf("got %+v", r)
		}
	})
	t.Run("several routes keep file order; empty list is no routes", func(t *testing.T) {
		routes := mustParse(t, "---\nversion: 1\nroutes:\n"+
			"  - name: b\n    target: platform:projects\n    methods: [GET]\n"+
			"  - name: a\n    target: platform:ci\n    methods: [POST]\n")
		if len(routes) != 2 || routes[0].Name != "b" || routes[1].Name != "a" {
			t.Fatalf("got %+v", routes)
		}
		for _, none := range []string{"version: 1\r\nroutes: []\r\n", "version: 1\n"} {
			if got := mustParse(t, none); len(got) != 0 {
				t.Fatalf("%q: got %+v", none, got)
			}
		}
	})
	t.Run("keys line up under the first key wherever it stands", func(t *testing.T) {
		got := mustParse(t, "version: 1\nroutes:\n -   name: a\n     target: platform:a\n     methods:\n       - GET\n -   name: b\n     target: platform:b\n     methods: [GET]\n")
		if len(got) != 2 || got[1].Name != "b" || !reflect.DeepEqual(got[0].Methods, []string{"GET"}) {
			t.Fatalf("got %+v", got)
		}
	})
	t.Run("cookie injection names an RFC 6265 token", func(t *testing.T) {
		for _, name := range []string{"session", "__Host-sid", "a!#$%&'*+.^_`|~-z", strings.Repeat("c", 64)} {
			r := mustParse(t, oneRoute(httpsTarget, "secret: SESSION", "inject: cookie:"+name, "methods: [GET]"))[0]
			if *r.Inject != "cookie:"+name || *r.Secret != "SESSION" {
				t.Fatalf("%s: got %+v", name, r)
			}
		}
	})
	t.Run("a secret that merely contains PROJECT_ is the application's own", func(t *testing.T) {
		r := mustParse(t, oneRoute(httpsTarget, "secret: MY_PROJECT_FOO", "inject: bearer", "methods: [GET]"))[0]
		if *r.Secret != "MY_PROJECT_FOO" {
			t.Fatalf("got %+v", r)
		}
	})
}

func TestRefusals(t *testing.T) {
	cases := []struct {
		name string
		yaml string
		want string // substring of the Go message, when it says something specific
	}{
		{"version required (no version)", "routes: []\n", "version: 1"},
		{"version required (empty file)", "", "version: 1"},
		{"version must be 1", "version: 2\nroutes: []\n", "version"},
		{"unknown top-level key", "version: 1\ngrants: []\n", "grants"},
		{"top-level line without colon", "version: 1\nroutes\n", "expected key: value"},
		{"unknown route key", oneRoute(httpsTarget, "secret: S", "inject: bearer", "methods: [GET]", "timeout: 5s"), "timeout"},
		{"route line without colon", oneRoute("target: platform:a", "methods: [GET]", "oops"), "expected key: value in route"},
		{"duplicate version", "version: 1\nversion: 1\n", "duplicate key `version`"},
		{"duplicate routes", "version: 1\nroutes: []\nroutes: []\n", "duplicate key `routes`"},
		{"duplicate route key", oneRoute("target: platform:a", "target: platform:b", "methods: [GET]"), "duplicate route key \"target\""},
		{"duplicate methods key", oneRoute("target: platform:a", "methods: [GET]", "methods: [PUT]"), "duplicate route key `methods`"},
		{"route without name", "version: 1\nroutes:\n  - target: platform:a\n    methods: [GET]\n", "invalid route name"},
		{"duplicate route name", "version: 1\nroutes:\n  - name: dns\n    target: platform:a\n    methods: [GET]\n  - name: dns\n    target: platform:b\n    methods: [GET]\n", "duplicate route name \"dns\""},
		{"no target", oneRoute("methods: [GET]"), "missing `target`"},
		{"plain http", oneRoute("target: http://api.hetzner.cloud", "secret: S", "inject: bearer", "methods: [GET]"), "https://"},
		{"platform with secret", oneRoute("target: platform:projects", "secret: S", "methods: [GET]"), "must not declare secret or inject"},
		{"platform with inject", oneRoute("target: platform:projects", "inject: bearer", "methods: [GET]"), "must not declare secret or inject"},
		{"https without inject", oneRoute(httpsTarget, "secret: S", "methods: [GET]"), "requires both `secret` and `inject`"},
		{"https without secret", oneRoute(httpsTarget, "inject: bearer", "methods: [GET]"), "requires both `secret` and `inject`"},
		{"application names a project secret", oneRoute(httpsTarget, "secret: PROJECT_FOO", "inject: bearer", "methods: [GET]"), "PROJECT_"},
		{"application file refuses for", oneRoute(httpsTarget, "secret: S", "inject: bearer", "methods: [GET]", "for: application:qits-githost-goservice"), "`for` is only allowed in project"},
		{"application file refuses empty for", oneRoute(httpsTarget, "secret: S", "inject: bearer", "methods: [GET]", "for:"), "`for` is only allowed in project"},
		{"methods missing", oneRoute("target: platform:a"), "at least one method"},
		{"methods empty flow list", oneRoute("target: platform:a", "methods: []"), "at least one method"},
		{"methods empty block", oneRoute("target: platform:a", "methods:"), "at least one method"},
		{"lower-case method", oneRoute("target: platform:a", "methods: [get]"), "\"get\""},
		{"TRACE is not a method", oneRoute("target: platform:a", "methods: [TRACE]"), "\"TRACE\""},
		{"method listed twice", oneRoute("target: platform:a", "methods: [GET, GET]"), "duplicate HTTP method"},
		{"methods is a list", oneRoute("target: platform:a", "methods: GET"), "invalid methods list"},
		{"routes is a list", "version: 1\nroutes: hetzner\n", "`routes` must be a block list"},
		{"item outside routes", "version: 1\n  - name: x\n", "outside `routes:`"},
		{"tab in indentation", "version: 1\nroutes:\n\t- name: x\n", "a tab in the indentation"},
		{"misaligned second item", "version: 1\nroutes:\n  - name: a\n    target: platform:a\n    methods: [GET]\n    - name: b\n", "must line up"},
		{"over-indented key", "version: 1\nroutes:\n  - name: a\n      target: platform:a\n    methods: [GET]\n", "unexpected indentation"},
		{"under-indented key", "version: 1\nroutes:\n  - name: a\n   target: platform:a\n    methods: [GET]\n", "unexpected indentation"},
		{"less indented second item", "version: 1\nroutes:\n  - name: a\n    target: platform:a\n    methods: [GET]\n - name: b\n   target: platform:b\n   methods: [GET]\n", "must line up"},
		{"bare dash", "version: 1\nroutes:\n  -\n    name: a\n    target: platform:a\n    methods: [GET]\n", "starts with its first key"},
		{"anchor", "version: &v 1\n", ""},
		{"anchor line", "version: 1\nroutes:\n  &x\n", "unsupported YAML construct"},
		{"flow mapping", "version: 1\nroutes:\n  {a: b}\n", "unsupported YAML construct"},
		{"block scalar", "version: 1\nroutes:\n  |\n", "unsupported YAML construct"},
		{"item after empty routes", "version: 1\nroutes: []\n  - name: a\n", "outside `routes:`"},
		{"key before any item", "version: 1\nroutes:\n  name: a\n", "expected `- ` list item"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			msg := refusal(t, c.yaml)
			if c.want != "" && !strings.Contains(msg, c.want) {
				t.Fatalf("message %q does not contain %q", msg, c.want)
			}
		})
	}
}

func TestRefusedValuesFollowTheirPatterns(t *testing.T) {
	for _, bad := range []string{"Hetzner", "1dns", "dns_api", "-dns", strings.Repeat("a", 64)} {
		msg := refusal(t, "version: 1\nroutes:\n  - name: "+bad+"\n    target: platform:a\n    methods: [GET]\n")
		if !strings.Contains(msg, "invalid route name") {
			t.Errorf("name %q: %s", bad, msg)
		}
	}
	for _, bad := range []string{"ftp://x.example", "api.hetzner.cloud", "https://", "https://user@x.example", "https://x.example/?q=1", "https://x.example/#frag", "https://%zz", "https://x.example:99999", "https://x.example:0", "https://:443"} {
		msg := refusal(t, oneRoute("target: "+bad, "secret: S", "inject: bearer", "methods: [GET]"))
		if !strings.Contains(msg, "must be https://") {
			t.Errorf("target %q: %s", bad, msg)
		}
	}
	for _, bad := range []string{"platform:", "platform:Projects", "platform:a.b", "platform:-x"} {
		msg := refusal(t, oneRoute("target: "+bad, "methods: [GET]"))
		if !strings.Contains(msg, "invalid platform target label") {
			t.Errorf("target %q: %s", bad, msg)
		}
	}
	for _, bad := range []string{"hetzner_dns", "1DNS", "_DNS", "DNS-KEY", strings.Repeat("A", 65)} {
		msg := refusal(t, oneRoute(httpsTarget, "secret: "+bad, "inject: bearer", "methods: [GET]"))
		if !strings.Contains(msg, "invalid secret name") {
			t.Errorf("secret %q: %s", bad, msg)
		}
	}
	for _, bad := range []string{
		"basic", "basic:", "basic:user:pass", "basic:a b", "basic:a/b", "basic:a@b", "basic:" + strings.Repeat("u", 65),
		"header:", "header:X Api", "header:1x", "Bearer",
		"cookie:", "cookie:a=b", "cookie:a;b", "cookie:a,b", "cookie:" + strings.Repeat("c", 65),
	} {
		msg := refusal(t, oneRoute(httpsTarget, "secret: S", "inject: "+bad, "methods: [GET]"))
		if !strings.Contains(msg, "invalid inject specification") {
			t.Errorf("inject %q: %s", bad, msg)
		}
	}
}

func TestARefusalNamesTheLine(t *testing.T) {
	msg := refusal(t, "version: 1\nroutes:\n  - name: a\n    colour: blue\n")
	if !strings.HasPrefix(msg, egressSource+":4:") {
		t.Fatalf("message %q does not name line 4", msg)
	}
}

func TestAProjectsSecretIsAnsweredInItsNamespace(t *testing.T) {
	routes, err := ParseProject(`version: 1
routes:
  - name: github
    target: https://api.github.com
    secret: GITHUB_READ
    inject: bearer
    methods: [GET, HEAD, CONNECT]
  - name: portal
    target: https://portal.example.com
    secret: SESSION
    inject: cookie:sid
    methods: [GET]
`, egressSource, "qits")
	if err != nil {
		t.Fatal(err)
	}
	if *routes[0].Secret != "PROJECT_QITS_GITHUB_READ" || !reflect.DeepEqual(routes[0].Methods, []string{"CONNECT", "GET", "HEAD"}) {
		t.Fatalf("got %+v", routes[0])
	}
	if *routes[1].Secret != "PROJECT_QITS_SESSION" || *routes[1].Inject != "cookie:sid" {
		t.Fatalf("got %+v", routes[1])
	}
	r, err := ParseProject(oneRoute(httpsTarget, "secret: X", "inject: bearer", "methods: [GET]"), egressSource, "my-team-7")
	if err != nil || *r[0].Secret != "PROJECT_MY_TEAM_7_X" {
		t.Fatalf("got %+v, %v", r, err)
	}
}

func TestAProjectsFileGrantsNoPlatformTargetAndNeedsASlug(t *testing.T) {
	if msg := projectRefusal(t, oneRoute("target: platform:projects", "methods: [GET]"), "qits"); !strings.Contains(msg, "not allowed in project") {
		t.Fatal(msg)
	}
	for _, slug := range []string{"", "Qits", "a_b", "-a"} {
		projectRefusal(t, oneRoute(httpsTarget, "secret: X", "inject: bearer", "methods: [GET]"), slug)
	}
}

func TestABasicInjectionNamesAValidUsernameInApplicationAndProjectFiles(t *testing.T) {
	for _, user := range []string{"x-access-token", "oauth2", "Bot_User.1-a", "a", strings.Repeat("u", 64)} {
		yaml := oneRoute(httpsTarget, "secret: MIRROR", "inject: basic:"+user, "methods: [GET]")
		app := mustParse(t, yaml)[0]
		if *app.Inject != "basic:"+user || *app.Secret != "MIRROR" || app.ForApplication != nil {
			t.Fatalf("app %q: %+v", user, app)
		}
		proj, err := ParseProject(yaml, egressSource, "qits")
		if err != nil {
			t.Fatal(err)
		}
		if *proj[0].Inject != "basic:"+user || *proj[0].Secret != "PROJECT_QITS_MIRROR" || proj[0].ForApplication != nil {
			t.Fatalf("project %q: %+v", user, proj[0])
		}
	}
	for _, bad := range []string{"basic", "basic:", "basic:user:pass", "basic:a b", "basic:" + strings.Repeat("u", 65)} {
		msg := projectRefusal(t, oneRoute(httpsTarget, "secret: MIRROR", "inject: "+bad, "methods: [GET]"), "qits")
		if !strings.Contains(msg, "invalid inject specification") {
			t.Fatal(msg)
		}
	}
}

func TestAProjectWrapperMayScopeARouteToAnApplication(t *testing.T) {
	routes, err := ParseProject(`version: 1
routes:
  - name: github-mirror
    target: https://github.com/org/repo.git
    secret: GITHUB_MIRROR
    inject: basic:x-access-token
    methods: [GET, POST]
    for: application:qits-githost-goservice
  - name: github
    target: https://api.github.com
    secret: GITHUB_READ
    inject: bearer
    methods: [GET]
`, egressSource, "qits")
	if err != nil {
		t.Fatal(err)
	}
	want := Route{
		Name: "github-mirror", Target: "https://github.com/org/repo.git",
		Secret: strp("PROJECT_QITS_GITHUB_MIRROR"), Inject: strp("basic:x-access-token"),
		Methods: []string{"GET", "POST"}, ForApplication: strp("qits-githost-goservice"),
	}
	if len(routes) != 2 || !reflect.DeepEqual(routes[0], want) || routes[1].ForApplication != nil {
		t.Fatalf("got %+v", routes)
	}
}

func TestAProjectWrapperRefusesMalformedForValuesAndDuplicateNames(t *testing.T) {
	for _, bad := range []string{"", "application:", "project:abc", "qits-githost-goservice", "application:Upper",
		"application:1app", "application:a_b", "application:-a", "application:" + strings.Repeat("a", 64)} {
		line := "for: " + bad
		if bad == "" {
			line = "for:"
		}
		msg := projectRefusal(t, oneRoute(httpsTarget, "secret: S", "inject: bearer", "methods: [GET]", line), "qits")
		if !strings.Contains(msg, "`for`") {
			t.Errorf("for %q: %s", bad, msg)
		}
	}
	msg := projectRefusal(t, `version: 1
routes:
  - name: mirror
    target: https://github.com/a
    secret: S
    inject: bearer
    methods: [GET]
  - name: mirror
    target: https://github.com/b
    secret: S
    inject: bearer
    methods: [GET]
    for: application:qits-githost-goservice
`, "qits")
	if !strings.Contains(msg, "duplicate route name") {
		t.Fatal(msg)
	}
}

func TestRouteJSONOmitsForApplicationWhenNullAndReadsLegacyFiveFieldJSON(t *testing.T) {
	ordinary := Route{Name: "hetzner", Target: "https://api.hetzner.cloud", Secret: strp("HETZNER_DNS"), Inject: strp("bearer"), Methods: []string{"GET"}}
	raw, _ := json.Marshal(ordinary)
	if strings.Contains(string(raw), "forApplication") {
		t.Fatalf("written %s", raw)
	}
	var back Route
	if err := json.Unmarshal(raw, &back); err != nil || !reflect.DeepEqual(back, ordinary) {
		t.Fatalf("round trip %+v %v", back, err)
	}
	scoped := ordinary
	scoped.ForApplication = strp("qits-githost-goservice")
	raw, _ = json.Marshal(scoped)
	if !strings.Contains(string(raw), `"forApplication":"qits-githost-goservice"`) {
		t.Fatalf("written %s", raw)
	}
	back = Route{}
	if err := json.Unmarshal(raw, &back); err != nil || !reflect.DeepEqual(back, scoped) {
		t.Fatalf("round trip %+v %v", back, err)
	}
}
