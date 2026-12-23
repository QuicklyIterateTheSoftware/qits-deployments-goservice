package deploy

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

// The docker commands that create and update qits-public, with its real deployments.yml. The file
// was written by the deployer before qits-5006 (commit 65ec3c0), so a difference here is one that
// restarts the public host on 443.
func TestTheDockerCommandsOfQitsPublicAreAsBefore(t *testing.T) {
	raw, err := os.ReadFile("testdata/qits-public.deployments.yml")
	if err != nil {
		t.Fatal(err)
	}
	h := newHarness(t)
	h.certificates()
	t.Setenv(domain.EnvTrustAnchors, "ANCHORS")
	h.git.file("1.0.0", ".config/qits/public.yml", "version: 1\nclaims:\n  - prefix: /shop\n    cookies: [cart]\n", "")
	h.ships("shop", "1.0.0", "qits", "", "")
	for _, version := range []string{"1.0.1", "1.0.2"} {
		// Another project's endpoint, approved in between, is none of its business.
		h.ships("nodes-control", version+"-n", "proj-1", "", "  - https: /join\n    cookies: [state]\n")
		if version == "1.0.2" {
			h.answer("nodes-control", "/join", true)
		}
		h.spec(version, string(raw))
		h.announce(rel{app: "qits-public", version: version})
		if d := h.deployments("qits-public")[0]; d.Status != "ACTIVE" {
			t.Fatalf("%s %s", d.Status, deref(d.Detail))
		}
		h.docker.svc("dev-qits-public").Networks = nil // it is isolated, else it is created again
	}
	var got strings.Builder
	for _, argv := range h.applied("dev-qits-public") {
		got.WriteString(strings.Join(argv, "\n") + "\n\n")
	}
	text := regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f-]{27}`).ReplaceAllString(got.String(), "<id>")
	text = regexp.MustCompile(`"version":\d+,`).ReplaceAllString(text, `"version":<time>,`)
	text = regexp.MustCompile(`(spec-hash=)[0-9a-f]+`).ReplaceAllString(text, "$1<of the ids above>")
	const file = "testdata/qits-public.commands"
	if os.Getenv("QITS_GOLDEN_UPDATE") == "true" {
		if err := os.WriteFile(file, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if text != string(want) {
		t.Fatalf("the commands are\n%s\nand were\n%s", text, want)
	}
}
