package deploy

// qits-5347 / qits-6061: an ordinary service still takes a temporary own certificate;
// public-ingress keeps its trusted certificate on its standalone public-endpoint host.

import (
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

func (h *harness) certificate(serial string, temporary bool) {
	h.certSrv.handle(jsonReply(200, map[string]any{"serial": serial, "chain": "c-" + serial, "key": "k", "temporary": temporary}))
}

func TestAnotherServiceStillTakesATemporaryCertificate(t *testing.T) {
	h := newHarness(t)
	h.certificate("A1", false)
	h.ships("one", "1.0.0", "proj-1", "tls: own\nhost: one\n", "")
	h.certificate("F0", true)
	h.ships("one", "1.0.1", "proj-1", "tls: own\nhost: one\n", "")
	h.wantActive("one", "")
	l := h.docker.Service("dev-one").Labels
	if l[domain.LabelCertificateSerial] != "F0" {
		t.Fatalf("%v", l)
	}
}
