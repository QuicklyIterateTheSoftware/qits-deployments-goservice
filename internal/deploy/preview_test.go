package deploy

// The preview against the environment a deployment really submits (qits-5031).

import (
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
)

const everyResource = "resources: postgresql:db, postgresql-monitor:stats, idp:client\n"

func newPreviewHarness(t *testing.T) *renameHarness {
	h := newRenameHarness(t)
	t.Setenv(domain.EnvTrustAnchors, "anchors")
	h.e.Settings.Driver = h.e
	h.certSrv.handle(jsonReply(200, map[string]any{"serial": "0A", "chain": "chain", "key": "key"}))
	return h
}

func (h *renameHarness) preview(app string) settings.PreviewDTO {
	h.t.Helper()
	asked := len(h.certSrv.recorded()) + len(h.idp.recorded()) + len(h.pg.calls)
	got, err := h.e.Settings.Preview(h.ctx, app, "dev", "")
	if err != nil {
		h.t.Fatal(err)
	}
	if n := len(h.certSrv.recorded()) + len(h.idp.recorded()) + len(h.pg.calls); n != asked {
		h.t.Fatal("a preview asks for no certificate, client or database")
	}
	return got
}

func previewKeys(entries []settings.PreviewEntryDTO) []string {
	var out []string
	for _, e := range entries {
		out = append(out, e.Key)
	}
	return out
}

func TestThePreviewStatesWhatTheDeploymentSubmits(t *testing.T) {
	const serial, claims = "QITS_RESOURCE_CERTIFICATE_SERIAL", domain.EnvPublicClaimTable
	for name, c := range map[string]struct {
		spec string
		kept []string // what only a deployment learns
	}{
		"no tls":         {"routes: /demo\n", nil},
		"tls: own":       {"routes: /demo\ningress: direct\ntls: own\n", []string{serial}},
		"tls: wildcard":  {"routes: /demo\ningress: direct\ntls: wildcard\n", []string{serial}},
		"a public name":  {"ingress: direct\ntls: own\npublic_name: true\nhost: shop\n", []string{claims, serial}},
		"every resource": {everyResource + "routes: /demo\n", nil},
	} {
		t.Run(name, func(t *testing.T) {
			h := newPreviewHarness(t)
			h.put("qits-demo", "GREETING", "hello", false)
			h.spec("1.0.0", c.spec)
			h.announce(rel{app: "qits-demo", version: "1.0.0"})
			if d := h.deployments("qits-demo")[0]; d.Status != "ACTIVE" {
				t.Fatalf("deployment %+v", d)
			}
			got := h.preview("qits-demo")
			submitted := len(h.docker.Service("dev-qits-demo").Env)
			if len(got.Added)+len(got.Removed)+len(got.Changed) != 0 || int(got.Unchanged) != submitted-len(c.kept) ||
				!slices.Equal(previewKeys(got.Kept), c.kept) {
				t.Fatalf("of %d submitted, kept %v:\n%s", submitted, previewKeys(got.Kept), got.Text)
			}
		})
	}
}

func TestThePreviewOfAVariantStatesItsVariant(t *testing.T) {
	h := newPreviewHarness(t)
	h.spec("1.0.0", "routes: /demo\nvariants: blue\n")
	h.git.file("1.0.0", ".config/qits/deployments.blue.yml", "routes: /blue\n", "sha-blue")
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	if got := h.preview("qits-demo-blue"); int(got.Unchanged) != len(h.docker.Service("dev-qits-demo-blue").Env) || len(got.Kept) != 0 {
		t.Fatalf("%s", got.Text)
	}
}

// The next deployment states nothing of what the running one was given.
func TestThePreviewRemovesExactlyWhatTheDeploymentRemoves(t *testing.T) {
	h := newPreviewHarness(t)
	h.put("qits-demo", "GREETING", "hello", false)
	h.spec("1.0.0", everyResource+"ingress: direct\ntls: own\nroutes: /demo\n")
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	live := h.docker.Service("dev-qits-demo")
	live.Env = append(live.Env, "HAND_ADDED=x", "QITS_RESOURCE_CERTIFICATE_PEM=old")
	if err := h.e.Settings.Delete(h.ctx, "qits-demo", "dev", "GREETING"); err != nil {
		t.Fatal(err)
	}
	h.spec("1.0.0", "routes: /demo\n")

	removed := previewKeys(h.preview("qits-demo").Removed)
	for _, k := range []string{"GREETING", "HAND_ADDED", "QITS_RESOURCE_CERTIFICATE_PEM", "QITS_RESOURCE_DB_URL", "QITS_RESOURCE_IDP_URL",
		"QITS_RESOURCE_STATS_URL", domain.EnvServedHosts, domain.EnvTLSCertFile, domain.EnvTLSKeyFile} {
		if !slices.Contains(removed, k) {
			t.Errorf("%s is not listed as removed: %v", k, removed)
		}
	}
	before := h.docker.Service("dev-qits-demo").Env
	if _, err := h.e.Redeploy(h.ctx, domain.ApplicationKeyOf(&h.env.ID, "qits-demo")); err != nil {
		t.Fatal(err)
	}
	h.drain()
	var rm []string
	for _, pair := range before {
		k, _, _ := strings.Cut(pair, "=")
		if !slices.ContainsFunc(h.docker.Service("dev-qits-demo").Env, func(now string) bool { return strings.HasPrefix(now, k+"=") }) {
			rm = append(rm, k)
		}
	}
	if slices.Sort(rm); !slices.Equal(rm, removed) {
		t.Fatalf("the deployment removes %v\nthe preview lists %v", rm, removed)
	}
}

func TestThePreviewStatesAnAddedResourceAndCertificate(t *testing.T) {
	h := newPreviewHarness(t)
	h.spec("1.0.0", "routes: /demo\n")
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	h.docker.Put("dev-qits-other", &fakeSvc{Tasks: "Running"})
	h.spec("1.0.0", everyResource+"ingress: direct\ntls: wildcard\nroutes: /demo\n")
	got := h.preview("qits-demo")
	if added := previewKeys(got.Added); len(added) != 10 || slices.Contains(added, domain.EnvTLSCertFile) || !slices.Contains(added, domain.EnvServedHosts) {
		t.Fatalf("while no service holds a certificate a deployment may go without one:\n%s", got.Text)
	}
	h.docker.Put("dev-qits-other", &fakeSvc{Tasks: "Running", Labels: map[string]string{domain.LabelCertificateSerial: "0A"}})
	if got = h.preview("qits-demo"); !slices.Contains(previewKeys(got.Added), domain.EnvTLSCertFile) {
		t.Fatalf("%s", got.Text)
	}
	mustContain(t, got.Text, "+ QITS_RESOURCE_DB_PASSWORD=********")
}

func TestThePreviewIsOfTheActiveVersionWhateverFailedAfterIt(t *testing.T) {
	h := newPreviewHarness(t)
	h.spec("1.0.0", "ingress: direct\ntls: own\nroutes: /demo\n")
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	h.seedDeployment(depSeed{app: "qits-demo", status: "FAILED", version: "1.1.0", container: "dev-qits-demo"})
	if got := h.preview("qits-demo"); len(got.Removed)+len(got.Changed) != 0 {
		t.Fatalf("%s", got.Text)
	}
}

func TestAPreviewWithoutTheReleasesFileIsRefused(t *testing.T) {
	h := newPreviewHarness(t)
	h.spec("1.0.0", "ingress: direct\ntls: own\nroutes: /demo\n")
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	h.git.answer("1.0.0", specPath, http.StatusServiceUnavailable, "")
	_, err := h.e.Settings.Preview(h.ctx, "qits-demo", "dev", "")
	if statusOf(t, err) != http.StatusConflict {
		t.Fatal(err)
	}
	mustContain(t, err.Error(), "what the next deployment of qits-demo@1.0.0 states is unknown")
}

func TestThePreviewWritesNoRow(t *testing.T) {
	h := newPreviewHarness(t)
	h.spec("1.0.0", everyResource+"ingress: direct\ntls: own\npublic_name: true\nhost: shop\n")
	h.announce(rel{app: "qits-demo", version: "1.0.0"})
	h.spec("1.0.0", "resources: postgresql:more\ningress: direct\ntls: own\npublic_name: true\nhost: shop\n")
	if _, err := h.pool.Exec(h.ctx, "DELETE FROM pd_public_claim_table"); err != nil {
		t.Fatal(err)
	}
	rows := func() map[string]int {
		n := map[string]int{}
		for _, table := range []string{"pd_resource", "pd_public_claim_table", "pd_deployment", "pd_deployment_request"} {
			var c int
			if err := h.pool.QueryRow(h.ctx, "SELECT count(*) FROM "+table).Scan(&c); err != nil {
				t.Fatal(err)
			}
			n[table] = c
		}
		return n
	}
	before := rows()
	h.docker.ResetCalls()
	h.preview("qits-demo")
	if after := rows(); !maps.Equal(before, after) {
		t.Fatalf("before %v, after %v", before, after)
	}
	for _, c := range h.docker.Calls {
		if !slices.Contains([]string{"service ls", "service inspect"}, strings.Join(c[:2], " ")) {
			t.Errorf("a preview only reads docker: %v", c)
		}
	}
}
