package publicclaims

import (
	"slices"
	"testing"
)

func TestParseAndValidatePublicYAML(t *testing.T) {
	raw := `version: 1
claims:
  - prefix: /onboarding/api/redeem
    cookies: [state, sid]
  - prefix: /landing
`
	claims, err := Parse(raw, "public.yml")
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if len(claims) != 2 || claims[0].Prefix != "/onboarding/api/redeem" || !slices.Equal(claims[0].Cookies, []string{"state", "sid"}) {
		t.Fatalf("unexpected parsed claims: %+v", claims)
	}
	if !Overlaps("/a", "/a/b") || !Overlaps("/a/b", "/a") || Overlaps("/a", "/ab") {
		t.Fatal("Overlaps logic mismatch")
	}

	// Reserved prefix & login cookie rejection.
	if _, err := Parse("version: 1\nclaims:\n  - prefix: /idp/foo\n", "test"); err == nil {
		t.Fatal("expected reserved /idp rejection")
	}
	if _, err := Parse("version: 1\nclaims:\n  - prefix: /ok\n    cookies: [qits_session]\n", "test"); err == nil {
		t.Fatal("expected platform login cookie rejection")
	}
	if _, err := Parse("version: 1\nclaims:\n\t- prefix: /ok\n", "test"); err == nil {
		t.Fatal("expected tab rejection")
	}
}

func TestCookieLimits(t *testing.T) {
	// 5 cookies on one app -> refused.
	errMsg := checkCookieLimits([]GrantedClaim{
		{Principal: "application:foo", Prefix: "/a", Cookies: []string{"c1", "c2", "c3", "c4", "c5"}},
	}, "application:foo")
	if errMsg == "" {
		t.Fatal("expected per-app cookie limit error")
	}
	// 4 cookies on one app -> allowed.
	if msg := checkCookieLimits([]GrantedClaim{
		{Principal: "application:foo", Prefix: "/a", Cookies: []string{"c1", "c2", "c3", "c4"}},
	}, "application:foo"); msg != "" {
		t.Fatalf("unexpected limit error for 4 cookies: %s", msg)
	}
}
