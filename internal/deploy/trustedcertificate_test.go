package deploy

// qits-5347: the public ingress never runs with a temporary certificate in place of a trusted one.

import (
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

func (h *harness) certificate(serial string, temporary bool) {
	h.certSrv.handle(jsonReply(200, map[string]any{"serial": serial, "chain": "c-" + serial, "key": "k", "temporary": temporary}))
}

// ingressHolds is the serial the ingress runs with, and whether it is marked as temporary.
func (h *harness) ingressHolds(serial, temporary string) {
	h.t.Helper()
	l := h.docker.Service(ingressService).Labels
	if l[domain.LabelCertificateSerial] != serial || l[domain.LabelCertificateTemporary] != temporary {
		h.t.Fatalf("serial %q, temporary %q", l[domain.LabelCertificateSerial], l[domain.LabelCertificateTemporary])
	}
}

func TestNothingPutsATemporaryCertificateOverATrustedOne(t *testing.T) {
	for name, deploy := range map[string]func(*harness, *time.Time){
		"a release": func(h *harness, _ *time.Time) { h.ingress("1.0.2") },
		"a redeploy": func(h *harness, _ *time.Time) {
			if _, err := h.e.Redeploy(h.ctx, h.appID(ingressApp)); err != nil {
				h.t.Fatal(err)
			}
			h.drain()
		},
		"a rollback": func(h *harness, _ *time.Time) { h.rollsBack(ingressApp, "1.0.0") },
		"other trust anchors": func(h *harness, at *time.Time) {
			h.hasAnchors("OTHER")
			h.ticks(at, 2*time.Minute)
		},
		"a certificate that expires": func(h *harness, _ *time.Time) {
			h.e.Certs.OnExpiring(h.ctx, certs.CertificateExpiringPayload{Serial: "A1", CurrentSerial: "F0", Set: ingressApp})
			h.drain()
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newIngressHarness(t)
			h.e.Certs.QueueRedeploy = h.e.QueueRedeployLive
			at := time.Now()
			h.e.PublicIngress.SetClock(func() time.Time { return at })
			h.certificate("A1", false)
			h.runsIngress("1.0.0")
			h.runsIngress("1.0.1")
			h.ingressHolds("A1", "")
			h.docker.ResetCalls()

			h.certificate("F0", true)
			deploy(h, &at)
			waits := func() {
				t.Helper()
				d := h.deployments(ingressApp)[0]
				if d.Status != "QUEUED" || !strings.Contains(deref(d.Detail), "only a temporary certificate for public-ingress") {
					t.Fatalf("%s %s", d.Status, deref(d.Detail))
				}
			}
			waits()
			h.e.RetryRedeploys(h.ctx)
			waits()

			// It gives up, and changes nothing.
			if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET created_at = created_at - interval '11 minutes' WHERE status = 'QUEUED'"); err != nil {
				t.Fatal(err)
			}
			h.e.RetryRedeploys(h.ctx)
			d := h.deployments(ingressApp)
			if d[0].Status != "FAILED" || !strings.Contains(deref(d[0].Detail), "the running service keeps its certificate, which is trusted, and nothing was changed") || d[1].Status != "ACTIVE" {
				t.Fatalf("%s %s, then %s", d[0].Status, deref(d[0].Detail), d[1].Status)
			}
			if got := h.applied(ingressService); len(got) != 0 {
				t.Fatalf("%v", got)
			}
			h.ingressHolds("A1", "")

			// So does every later release, until a trusted one comes.
			h.ingress("1.0.3")
			waits()
			h.certificate("B2", false)
			h.e.RetryRedeploys(h.ctx)
			h.ingressIsActive()
			h.ingressHolds("B2", "")
		})
	}
}

// The event of the temporary pair deploys nothing; that of the trusted one does.
func TestOnlyATrustedCertificateIsRolledOutOverATrustedOne(t *testing.T) {
	h := newIngressHarness(t)
	h.e.Certs.QueueRedeploy = h.e.QueueRedeployLive
	issued := func(serial string, temporary bool) int {
		h.certificate(serial, temporary)
		before := len(h.deployments(ingressApp))
		h.e.Certs.OnIssued(h.ctx, certs.CertificateIssuedPayload{Serial: serial, Set: ingressApp, Temporary: temporary})
		h.drain()
		return len(h.deployments(ingressApp)) - before
	}
	h.certificate("A1", false)
	h.runsIngress("1.0.0")
	if n := issued("F0", true); n != 0 {
		t.Fatalf("%d deployments for a temporary certificate", n)
	}
	if n := issued("B2", false); n != 1 {
		t.Fatalf("%d deployments for a trusted one", n)
	}
	h.ingressIsActive()
	h.ingressHolds("B2", "")
}

// The second name of the certificate changes the set, so qits-certificates first answers with a temporary
// pair. An ingress from before it goes on with its one name until the new certificate is issued.
func TestTheSecondNameWaitsForItsTrustedCertificate(t *testing.T) {
	h := newIngressHarness(t)
	h.e.Certs.QueueRedeploy = h.e.QueueRedeployLive
	h.certificate("A1", false)
	h.runsIngress("1.0.0")
	h.docker.Service(ingressService).Labels[domain.LabelServedHosts] = "*.public.wohlben.eu"
	h.docker.ResetCalls()

	h.certificate("F0", true)
	if _, err := h.e.Redeploy(h.ctx, h.appID(ingressApp)); err != nil {
		t.Fatal(err)
	}
	h.drain()
	if d := h.deployments(ingressApp)[0]; d.Status != "QUEUED" || len(h.applied(ingressService)) != 0 {
		t.Fatalf("%s %s", d.Status, deref(d.Detail))
	}
	h.certificate("B2", false)
	h.e.RetryRedeploys(h.ctx)
	h.ingressIsActive()
	h.ingressHolds("B2", "")
	if got := h.docker.Service(ingressService).Labels[domain.LabelServedHosts]; got != "*.public.wohlben.eu,public.qits.wohlben.eu" {
		t.Fatal(got)
	}
}

func TestTheFirstIngressMayStartWithATemporaryCertificate(t *testing.T) {
	h := newIngressHarness(t)
	h.certificate("F0", true)
	h.runsIngress("1.0.0")
	h.ingressHolds("F0", "true")
	h.certificate("F1", true) // another temporary one takes nothing away
	h.runsIngress("1.0.1")
	h.ingressHolds("F1", "true")
	h.certificate("A1", false)
	h.runsIngress("1.0.2")
	h.ingressHolds("A1", "")

	// Deployed by a deployer that did not mark it: the same certificate replaces nothing.
	h.certificate("A1", true)
	h.runsIngress("1.0.3")
}

func TestWhatTheIngressRunsWithIsNotGuessed(t *testing.T) {
	h := newIngressHarness(t)
	h.certificate("A1", false)
	h.runsIngress("1.0.0")
	row := h.deployments(ingressApp)[0]
	h.certificate("F0", true)
	bind, _, err := h.e.Certs.ForDeploy(h.ctx, ingressApp, ingressService, spec.TLSOwn, []string{"*.public.wohlben.eu"})
	if err != nil || !bind.Temporary {
		t.Fatalf("%+v %v", bind, err)
	}
	h.docker.SetScript(func([]string) (swarmRes, bool) { return failRes("away"), true })
	err = h.e.Certs.KeepTrusted(h.ctx, deref(row.EnvironmentID), ingressApp, ingressService, bind)
	if err == nil || !certs.MayComeLater(err) || !strings.Contains(err.Error(), "is not known") {
		t.Fatal(err)
	}
}

func TestAnotherServiceStillTakesATemporaryCertificate(t *testing.T) {
	h := newHarness(t)
	h.certificate("A1", false)
	h.ships("one", "1.0.0", "proj-1", "tls: own\nhost: one\n", "")
	h.certificate("F0", true)
	h.ships("one", "1.0.1", "proj-1", "tls: own\nhost: one\n", "")
	h.wantActive("one", "")
	l := h.docker.Service("dev-one").Labels
	if _, marked := l[domain.LabelCertificateTemporary]; marked || l[domain.LabelCertificateSerial] != "F0" {
		t.Fatalf("%v", l)
	}
}
