package publicclaims

import (
	"reflect"
	"strings"
	"testing"
)

const parserSource = ".config/qits/public.yml of qits-onboarding@2026.1210.1"

// refusal parses yaml, requires a refusal naming the source, and returns the message.
func refusal(t *testing.T, yaml string) string {
	t.Helper()
	claims, err := Parse(yaml, parserSource)
	if err == nil {
		t.Fatalf("expected a refusal for %q, got %+v", yaml, claims)
	}
	if !strings.HasPrefix(err.Error(), parserSource) {
		t.Fatalf("refusal %q does not start with the source", err)
	}
	return err.Error()
}

// PublicDeclarationParserTest.theContractsShapeParses
func TestParseTheContractsShape(t *testing.T) {
	got, err := Parse("version: 1\nclaims:\n  - prefix: /onboarding/api/redeem   # a comment\n"+
		"  - prefix: \"/githost/public/ping\"\n", parserSource)
	if err != nil {
		t.Fatal(err)
	}
	want := []DeclaredClaim{{Prefix: "/onboarding/api/redeem"}, {Prefix: "/githost/public/ping"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}

	empty, err := Parse("version: 1\nclaims: []\n", parserSource)
	if err != nil || len(empty) != 0 {
		t.Fatalf("claims: [] gave %+v, %v", empty, err)
	}
}

func TestParseToleratesCommentsDocumentMarkerQuotesAndCRLF(t *testing.T) {
	raw := "# leading comment\r\n---\r\nversion: '1'\r\n\r\nclaims:\r\n   # an indented comment\r\n" +
		"  - prefix: '/a'\r\n    cookies: ['x', \"y\"]   # two\r\n"
	got, err := Parse(raw, parserSource)
	if err != nil {
		t.Fatal(err)
	}
	want := []DeclaredClaim{{Prefix: "/a", Cookies: []string{"x", "y"}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

// PublicDeclarationParserTest.everyBreachRefusesTheWholeFile, plus every structural refusal
// the Go parser has (the wording is the Go port's own; Java's differs).
func TestParseEveryBreachRefusesTheWholeFile(t *testing.T) {
	cases := []struct {
		name, yaml, want string
	}{
		{"missing version", "claims: []\n", "missing required `version: 1`"},
		{"version 2", "version: 2\nclaims: []\n", `unsupported public.yml version "2"`},
		{"missing claims", "version: 1\n", "missing required `claims:`"},
		{"unknown top key", "version: 1\nclaims: []\nroutes: []\n", `:3: unknown key "routes"`},
		{"duplicate version", "version: 1\nversion: 1\nclaims: []\n", ":2: duplicate `version`"},
		{"duplicate claims", "version: 1\nclaims: []\nclaims: []\n", ":3: duplicate `claims`"},
		{"claims scalar", "version: 1\nclaims: /a\n", "`claims` must be a block list or []"},
		{"top line without colon", "version: 1\nclaims\n", ":2: expected key: value"},
		{"tab", "version: 1\nclaims:\n\t- prefix: /ok\n", ":3: tabs are not allowed"},
		{"indented outside claims", "  version: 1\n", ":1: unexpected indented line outside `claims:`"},
		{"indented after empty claims", "version: 1\nclaims: []\n  - prefix: /a\n", ":3: unexpected indented line outside `claims:`"},
		{"claim not starting with prefix", "version: 1\nclaims:\n  - path: /a\n", ":3: each claim must start with `- prefix: <prefix>`"},
		{"claim item without colon", "version: 1\nclaims:\n  - /a\n", ":3: each claim must start with `- prefix: <prefix>`"},
		{"key before any item", "version: 1\nclaims:\n  cookies: [a]\n", ":3: expected `- prefix:` item"},
		{"claim line without colon", "version: 1\nclaims:\n  - prefix: /a\n    cookies\n", ":4: expected key: value"},
		{"trailing slash", "version: 1\nclaims:\n  - prefix: /a/\n", `invalid public prefix "/a/"`},
		{"upper case", "version: 1\nclaims:\n  - prefix: /A\n", `invalid public prefix "/A"`},
		{"root", "version: 1\nclaims:\n  - prefix: /\n", `invalid public prefix "/"`},
		{"well-known", "version: 1\nclaims:\n  - prefix: /.well-known/acme\n", `invalid public prefix "/.well-known/acme"`},
		{"reserved q", "version: 1\nclaims:\n  - prefix: /q\n", `overlaps reserved prefix "/q"`},
		{"reserved q child", "version: 1\nclaims:\n  - prefix: /q/x\n", `overlaps reserved prefix "/q"`},
		{"claimed twice", "version: 1\nclaims:\n  - prefix: /a\n  - prefix: /a\n", `duplicate public prefix "/a"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if msg := refusal(t, tc.yaml); !strings.Contains(msg, tc.want) {
				t.Fatalf("refusal %q does not contain %q", msg, tc.want)
			}
		})
	}
}

// PublicDeclarationParserTest.prefixesOverlapOnSegmentBoundariesOnly
func TestPrefixesOverlapOnSegmentBoundariesOnly(t *testing.T) {
	for _, c := range []struct {
		a, b string
		want bool
	}{
		{"/a", "/a", true},
		{"/a", "/a/b", true},
		{"/a/b", "/a", true},
		{"/a", "/ab", false},
		{"/a/b", "/a/c", false},
	} {
		if got := Overlaps(c.a, c.b); got != c.want {
			t.Errorf("Overlaps(%q, %q) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
}

// PublicDeclarationParserTest.everyPrefixTheHostReservesIsRefusedWithItsName
func TestEveryPrefixTheHostReservesIsRefusedWithItsName(t *testing.T) {
	for _, reserved := range []string{"/q", "/auth", "/idp", "/authorize", "/token", "/oauth", "/oauth2", "/oidc"} {
		for _, prefix := range []string{reserved, reserved + "/x", reserved + "/x/y"} {
			msg := refusal(t, "version: 1\nclaims:\n  - prefix: "+prefix+"\n")
			if !strings.Contains(msg, `overlaps reserved prefix "`+reserved+`"`) {
				t.Errorf("%s: refusal %q does not name %s", prefix, msg, reserved)
			}
		}
	}
}

// PublicDeclarationParserTest.aPrefixThatOnlyStartsLikeAReservedOneIsFree
func TestAPrefixThatOnlyStartsLikeAReservedOneIsFree(t *testing.T) {
	for _, prefix := range []string{"/tokens", "/authx", "/idps", "/oidc2", "/qq", "/a/auth", "/oauth3"} {
		got, err := Parse("version: 1\nclaims:\n  - prefix: "+prefix+"\n", parserSource)
		if err != nil {
			t.Fatalf("%s refused: %v", prefix, err)
		}
		if !reflect.DeepEqual(got, []DeclaredClaim{{Prefix: prefix}}) {
			t.Fatalf("%s parsed as %+v", prefix, got)
		}
	}
	// The longest reserved name is reported, not a shorter one it merely starts with.
	if msg := refusal(t, "version: 1\nclaims:\n  - prefix: /oauth2/x\n"); !strings.Contains(msg, `"/oauth2"`) {
		t.Fatalf("refusal %q does not name /oauth2", msg)
	}
	if msg := refusal(t, "version: 1\nclaims:\n  - prefix: /oauth/x\n"); !strings.Contains(msg, `"/oauth"`) {
		t.Fatalf("refusal %q does not name /oauth", msg)
	}
}

// PublicDeclarationParserTest.aClaimMayDeclareItsCookies
func TestAClaimMayDeclareItsCookies(t *testing.T) {
	long := strings.Repeat("n", 32)
	got, err := Parse("version: 1\nclaims:\n  - prefix: /a\n    cookies: [state, \"S_1-x\"]  # two\n"+
		"  - prefix: /b\n    cookies: []\n  - prefix: /c\n    cookies: ["+long+"]\n", parserSource)
	if err != nil {
		t.Fatal(err)
	}
	want := []DeclaredClaim{
		{Prefix: "/a", Cookies: []string{"state", "S_1-x"}},
		{Prefix: "/b"},
		{Prefix: "/c", Cookies: []string{long}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}

	// Names the host lets through although they look close to a platform cookie.
	near, err := Parse("version: 1\nclaims:\n  - prefix: /a\n    cookies: [qits-sessions, my-qits-device]\n", parserSource)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(near[0].Cookies, []string{"qits-sessions", "my-qits-device"}) {
		t.Fatalf("got %+v", near[0].Cookies)
	}
}

// PublicDeclarationParserTest.thePreparedPlatformNamesAreRefusedToo
func TestThePreparedPlatformNamesAreRefusedToo(t *testing.T) {
	if prob := ValidateClaims([]DeclaredClaim{{Prefix: "/a", Cookies: []string{"Qits_Sid"}}}); !strings.Contains(prob, "platform login") {
		t.Fatalf("Qits_Sid: %q", prob)
	}
	if prob := ValidateClaims([]DeclaredClaim{{Prefix: "/a", Cookies: []string{"__Host-qits-device"}}}); prob == "" {
		t.Fatal("__Host-qits-device accepted")
	}
	if !platformCookies["__host-qits-device"] || !platformCookies["qits-sid"] {
		t.Fatal("the prepared login cookie names are not in the platform set")
	}
}

// PublicDeclarationParserTest.aCookieNameTheHostRefusesRefusesTheFile
func TestACookieNameTheHostRefusesRefusesTheFile(t *testing.T) {
	for _, name := range []string{"__Host-x", "__Secure-x", "-a", "a b", "a=b", "a.b", "a!", "a~", strings.Repeat("n", 33), `""`} {
		msg := refusal(t, "version: 1\nclaims:\n  - prefix: /a\n    cookies: ["+name+"]\n")
		if !strings.Contains(msg, "invalid cookie name") {
			t.Errorf("%s: refusal %q", name, msg)
		}
	}
	for _, name := range []string{"qits-session", "QITS_SESSION", "Qits_Device", "qits_device", "qits-sid", "QITS_SID"} {
		msg := refusal(t, "version: 1\nclaims:\n  - prefix: /a\n    cookies: ["+name+"]\n")
		if !strings.Contains(msg, "is reserved for platform login") {
			t.Errorf("%s: refusal %q", name, msg)
		}
	}
	for _, c := range []struct{ yaml, want string }{
		{"version: 1\nclaims:\n  - prefix: /a\n    cookies: [sid, sid]\n", `duplicate cookie name "sid" on "/a"`},
		{"version: 1\nclaims:\n  - prefix: /a\n    cookies: sid\n", ":4: `cookies` must be a flow list"},
		{"version: 1\nclaims:\n  - prefix: /a\n    cookies: [a]\n    cookies: [b]\n", ":5: duplicate `cookies` on claim \"/a\""},
		{"version: 1\nclaims:\n  - prefix: /a\n    path: /b\n", ":4: unknown claim key \"path\" (only `prefix`, `cookies` and `access` allowed)"},
	} {
		if msg := refusal(t, c.yaml); !strings.Contains(msg, c.want) {
			t.Errorf("refusal %q does not contain %q", msg, c.want)
		}
	}
}

func TestStripCommentAndUnquote(t *testing.T) {
	if got := stripComment("key: value # note"); got != "key: value" {
		t.Fatalf("stripComment gave %q", got)
	}
	if got := stripComment("   # whole line"); got != "" {
		t.Fatalf("stripComment gave %q", got)
	}
	if got := stripComment("a#b"); got != "a#b" {
		t.Fatalf("a '#' without a space before it is not a comment, got %q", got)
	}
	for in, want := range map[string]string{`"x"`: "x", `'x'`: "x", `"x'`: `"x'`, `"`: `"`, "": ""} {
		if got := unquote(in); got != want {
			t.Errorf("unquote(%q) = %q, want %q", in, got, want)
		}
	}
}

// qits-5197: a claim says `access: open | key`, open when it says none, and the file `issuer:`.
func TestAClaimMayDeclareItsAccessAndTheFileThatItIssues(t *testing.T) {
	d, err := ParseDeclaration("version: 1\nissuer: true\nclaims:\n  - prefix: /join\n    access: open\n"+
		"  - prefix: /join/sh\n    access: key\n  - prefix: /join/nodes-agent\n    cookies: [s]\n    access: \"key\"\n  - prefix: /b\n", "p")
	if err != nil {
		t.Fatal(err)
	}
	want := Declaration{Issuer: true, Claims: []DeclaredClaim{
		{Prefix: "/join", Issuer: true},
		{Prefix: "/join/sh", Access: AccessKey, Issuer: true},
		{Prefix: "/join/nodes-agent", Cookies: []string{"s"}, Access: AccessKey, Issuer: true},
		{Prefix: "/b", Issuer: true},
	}}
	if !reflect.DeepEqual(d, want) {
		t.Fatalf("got %+v, want %+v", d, want)
	}
	for _, issuer := range []string{"", "issuer: false\n"} {
		d, err := ParseDeclaration("version: 1\n"+issuer+"claims:\n  - prefix: /a\n", "p")
		if err != nil || d.Issuer || !reflect.DeepEqual(d.Claims, []DeclaredClaim{{Prefix: "/a"}}) {
			t.Fatalf("%q: %+v %v", issuer, d, err)
		}
	}
}

func TestAnAccessOrIssuerThatIsNotKnownRefusesTheFile(t *testing.T) {
	for _, c := range []struct{ yaml, want string }{
		{"version: 1\nclaims:\n  - prefix: /a\n    access: closed\n", ":4: `access` of claim \"/a\" must be open or key, not \"closed\""},
		{"version: 1\nclaims:\n  - prefix: /a\n    access: Key\n", "must be open or key"},
		{"version: 1\nclaims:\n  - prefix: /a\n    access:\n", "must be open or key"},
		{"version: 1\nclaims:\n  - prefix: /a\n    access: key\n    access: open\n", ":5: duplicate `access` on claim \"/a\""},
		{"version: 1\nissuer: yes\nclaims: []\n", ":2: `issuer` must be true or false, not \"yes\""},
		{"version: 1\nissuer: true\nissuer: true\nclaims: []\n", ":3: duplicate `issuer`"},
		{"version: 1\nclaims:\n  - prefix: /a\n    issuer: true\n", ":4: unknown claim key \"issuer\""},
	} {
		if msg := refusal(t, c.yaml); !strings.Contains(msg, c.want) {
			t.Errorf("refusal %q does not contain %q", msg, c.want)
		}
	}
	if prob := ValidateClaims([]DeclaredClaim{{Prefix: "/a", Access: "closed"}}); !strings.Contains(prob, `invalid access "closed"`) {
		t.Fatalf("validated %q", prob)
	}
}
