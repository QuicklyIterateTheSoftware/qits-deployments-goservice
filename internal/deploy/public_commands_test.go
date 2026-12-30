package deploy

import (
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

// What nodes-control is told of qits-public, with its real deployments.yml: a difference here is one that
// restarts the public host on 443. The first and the next version, which reads what runs.
func TestTheDefinitionOfQitsPublicIsAsBefore(t *testing.T) {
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
		// Another project's endpoint, deployed in between, is none of its business.
		h.ships("nodes-control", version+"-n", "proj-1", "", "  - https: /join\n    cookies: [state]\n")
		h.spec(version, string(raw))
		h.announce(rel{app: "qits-public", version: version})
		if d := h.deployments("qits-public")[0]; d.Status != "ACTIVE" {
			t.Fatalf("%s %s", d.Status, deref(d.Detail))
		}
	}
	h.wantDefinitions("dev-qits-public", "testdata/qits-public.definitions.json")
}

// The same for the tunnel port of the gateway, 47812/udp.
func TestTheDefinitionOfTheGatewayIsAsBefore(t *testing.T) {
	raw, err := os.ReadFile("testdata/qits-gateway.deployments.yml")
	if err != nil {
		t.Fatal(err)
	}
	h := newRenameHarness(t).harness
	t.Setenv(domain.EnvTrustAnchors, "ANCHORS")
	for _, version := range []string{"1.0.1", "1.0.2", "1.0.3"} {
		h.spec(version, string(raw))
		h.announce(rel{app: "qits-gateway", version: version})
		if d := h.deployments("qits-gateway")[0]; d.Status != "ACTIVE" {
			t.Fatalf("%s %s", d.Status, deref(d.Detail))
		}
	}
	if n := len(h.docker.CallsLike("service", "create")); n != 1 {
		t.Fatalf("created %d times", n)
	}
	h.wantDefinitions("dev-qits-gateway", "testdata/qits-gateway.definitions.json")
}

func (h *harness) wantDefinitions(service, file string) {
	t := h.t
	t.Helper()
	var got strings.Builder
	for _, req := range h.nodes.Defined() {
		if req.Name != service {
			continue
		}
		raw, err := json.MarshalIndent(req, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		got.Write(append(raw, '\n'))
	}
	text := regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f-]{27}`).ReplaceAllString(got.String(), "<id>")
	text = regexp.MustCompile(`("version\\*":)\d{10,},`).ReplaceAllString(text, "$1<time>,")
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
		t.Fatalf("the definitions are\n%s\nand were\n%s", text, want)
	}
}
