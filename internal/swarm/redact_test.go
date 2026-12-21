package swarm

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

func bind(source, target string) spec.BindSpec { return spec.BindSpec{Source: source, Target: target} }

func cleaner(t *testing.T, s ServiceSpec) func(string) string {
	t.Helper()
	return newTestDriver(t, newScript()).redactor(context.Background(), s)
}

func TestAHandedOutSecretIsBlankedInEverySpelling(t *testing.T) {
	const secret = `p"a/s\s w&rd+<ü`
	s := baseSpec()
	s.ExtraEnv = map[string]string{"FLAGGED": secret}
	s.SecretEnvKeys = []string{"FLAGGED"}
	clean := cleaner(t, s)
	inJSON, _ := json.Marshal(secret)
	twice, _ := json.Marshal(string(inJSON))
	for name, form := range map[string]string{
		"plain": secret, "json": string(inJSON), "json in json": string(twice),
		"query": url.QueryEscape(secret), "path": url.PathEscape(secret),
		"lower-case percent": strings.ToLower(url.QueryEscape("p\"a/s\\s")) + url.QueryEscape(" w&rd+<ü"),
		"base64":             base64.StdEncoding.EncodeToString([]byte(secret)), "base64url": base64.RawURLEncoding.EncodeToString([]byte(secret)),
		"basic pair": base64.StdEncoding.EncodeToString([]byte("u:" + secret)), "basic pair 2": base64.StdEncoding.EncodeToString([]byte("us:" + secret)),
	} {
		if name == "lower-case percent" {
			form = strings.NewReplacer("%2F", "%2f", "%5C", "%5c", "%2B", "%2b", "%3C", "%3c", "%C3%BC", "%c3%bc").Replace(url.QueryEscape(secret))
		}
		got := clean("got <" + form + "> end")
		if !strings.Contains(got, "***") || strings.Contains(got, "w&rd") || strings.Contains(got, "w%26rd") || strings.Contains(got, form) {
			t.Errorf("%s: %q from %q", name, got, form)
		}
		if !strings.HasPrefix(got, "got <") || !strings.HasSuffix(got, "> end") {
			t.Errorf("%s: lost the text around it: %q", name, got)
		}
	}
}

func TestShortSecretsAreBlankedWhereTheyStandAlone(t *testing.T) {
	s := baseSpec()
	s.ExtraEnv = map[string]string{"PIN": "42", "LIST": "alpha-line\nxy\n{\n", "API_TOKEN": "abc12", "TOKEN_REQUIRED": "true"}
	s.SecretEnvKeys = []string{"PIN", "LIST"}
	got := cleaner(t, s)("pin 42, 1421 rows, xy and alpha-line, abc12 is true {")
	if got != "pin ***, 1421 rows, *** and ***, *** is true {" {
		t.Fatalf("got %q", got)
	}
}

func TestAKeyCutByTheLogTailIsBlanked(t *testing.T) {
	clean := cleaner(t, baseSpec())
	body := strings.Repeat("MIIEvQIBADANBgkqhkiG9w0BAQEFAASC", 2)
	for name, log := range map[string]string{
		"without its first line": body + "\nshortEnd==\n-----END PRIVATE KEY-----\nafter",
		"without either line":    "svc.1.x@node    | " + body + "\nafter",
		"whole":                  "-----BEGIN EC PRIVATE KEY-----\n" + body + "\n-----END EC PRIVATE KEY-----\nafter",
	} {
		if got := clean(log); strings.Contains(got, "MIIE") || strings.Contains(got, "shortEnd") || !strings.Contains(got, "after") {
			t.Errorf("%s: %q", name, got)
		}
	}
	digest := "r/app@sha256:" + strings.Repeat("0123abcd", 8)
	if got := clean("image " + digest); got != "image "+digest {
		t.Errorf("a digest is no secret: %q", got)
	}
}

func TestNamedCredentialsAreBlankedToTheEndOfTheirValue(t *testing.T) {
	clean := cleaner(t, baseSpec())
	for in, want := range map[string]string{
		"password: hunter2":                               "password: ***",
		"password = hunter2":                              "password = ***",
		"DB_PASSWORD=hun,ter;2&x y":                       "DB_PASSWORD=***",
		"X-Api-Key: hunter2":                              "X-Api-Key: ***",
		"Authorization: Digest hunter2":                   "Authorization: ***",
		`{"clientSecret": "hun,ter 2\"x","a":1}`:          `{"clientSecret": "***","a":1}`,
		`{"m":"{\"password\":\"hunter2\",\"a\":1}"}`:      `{"m":"{\"password\":\"***\",\"a\":1}"}`,
		"dsn postgres://u:hun/t@er2@db/x and more":        "dsn postgres://u:***@db/x and more",
		"clone https://hunter2@git/x":                     "clone https://***@git/x",
		"run --api-token hunter2 --port 80":               "run --api-token *** --port 80",
		"password: \nnext line":                           "password: \nnext line",
		"password authentication failed for user \"app\"": "password authentication failed for user \"app\"",
		"GET http://localhost:8080/q/health/ready 503":    "GET http://localhost:8080/q/health/ready 503",
	} {
		if got := clean(in); got != want {
			t.Errorf("%q\n got %q\nwant %q", in, got, want)
		}
	}
}

func TestAnApplyErrorIsRedactedAndKeepsItsCause(t *testing.T) {
	s := baseSpec()
	s.Resources = []ResourceBinding{{Name: "db", Values: map[string]string{"PASSWORD": "hunter2-db"}}}
	r := absentService(newScript(), s.ServiceName).on("service create", fail("bad --env QITS_RESOURCE_DB_PASSWORD=hunter2-db"))
	_, err := newTestDriver(t, r).Apply(context.Background(), s)
	if err == nil || strings.Contains(err.Error(), "hunter2") || !strings.Contains(err.Error(), "docker service create "+s.ServiceName+" failed: bad") {
		t.Fatalf("got %v", err)
	}
	r = absentService(newScript(), s.ServiceName).on("service create", scriptResult{err: context.Canceled})
	if _, err := newTestDriver(t, r).Apply(context.Background(), s); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}
