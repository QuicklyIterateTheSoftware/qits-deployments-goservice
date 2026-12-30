package certs

// Certificates while the swarm of some services is silent (qits-5935).

import (
	"context"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
)

// twoSwarms gives r a second swarm, and put runs a service in one of them.
func (r *rollout) twoSwarms() (own, other *swarmtest.Docker, put func(*swarmtest.Docker, domain.LabelledService)) {
	r.t.Helper()
	if _, err := r.m.Pool.Exec(context.Background(), "TRUNCATE pd_service_home"); err != nil {
		r.t.Fatal(err)
	}
	h, err := homes.Load(context.Background(), r.m.Pool)
	if err != nil {
		r.t.Fatal(err)
	}
	own = swarmtest.New()
	other = own.Elsewhere("swarm-2", "workstation")
	r.m.Driver = own.Driver(r.t, swarm.Config{}, h)
	return own, other, func(in *swarmtest.Docker, s domain.LabelledService) {
		s.Labels[domain.LabelApplication] = r.envID + ":" + s.Label(domain.LabelAppName)
		in.Put(s.Service, &swarmtest.Service{Tasks: "Running", Labels: s.Labels})
	}
}

func TestANewCertificateReachesTheServicesOfASilentSwarmLater(t *testing.T) {
	ctx := context.Background()
	r := newRollout(t)
	own, other, put := r.twoSwarms()
	put(own, r.service("one", "", "aa", "wildcard"))
	put(other, r.service("two", "", "aa", "wildcard"))
	other.Silent(time.Now().Add(-10 * time.Minute))
	r.m.OnIssued(ctx, issued("bb", ""))
	assertRedeployed(t, r, "one")
	// The redeploy of one fails, which is not repeated.
	r.deployed("one", "FAILED", "dev-one")
	for range 3 {
		r.later()
		r.m.dedupe = map[string]time.Time{}
		r.m.RetryRollouts(ctx)
	}
	assertRedeployed(t, r, "one")

	other.Silent(time.Time{})
	r.m.RetryRollouts(ctx)
	assertRedeployed(t, r, "one", "two")
	// What two is owed by now is not forgotten in the next silence.
	other.Silent(time.Now().Add(-10 * time.Minute))
	r.m.RetryRollouts(ctx)
	if len(r.m.owed) != 1 || len(r.m.unplaced) != 0 {
		t.Fatalf("owed %v, unplaced %v", r.m.owed, r.m.unplaced)
	}
}

func TestWhatASilentSwarmMayHoldIsNotTakenForMissing(t *testing.T) {
	ctx := context.Background()
	r := newRollout(t)
	own, other, put := r.twoSwarms()
	peer := &fakeCertificates{}
	r.m.Client = certificatesPeer(t, peer)
	put(own, r.service("one", "", "", ""))
	put(other, r.service("two", "", "aa", "own"))
	other.Silent(time.Now().Add(-10 * time.Minute))
	m, wildcard := r.m, func() error {
		_, _, err := r.m.ForDeploy(ctx, "one", "dev-one", spec.TLSWildcard, nil)
		return err
	}
	if err := wildcard(); err == nil || !strings.Contains(err.Error(), "could not be listed") || !m.WillHold(ctx, spec.TLSWildcard) {
		t.Errorf("a cold boot: %v", err)
	}
	temporary := certBinding(peers.PublicCert{Serial: "cc", Temporary: true})
	if m.KeepTrusted(ctx, r.envID, "two", "dev-two", &temporary) == nil {
		t.Error("the certificate of two would be replaced")
	}
	if err := m.KeepTrusted(ctx, r.envID, "one", "dev-one", &temporary); err != nil {
		t.Error(err)
	}
	m.Release(ctx, "two", "stage-two")
	m.Release(ctx, "one", "dev-one")
	if !m.owedDrops["two"] || m.owedDrops["one"] {
		t.Errorf("owed %v", m.owedDrops)
	}
	// One that is known to hold a certificate is answer enough.
	put(own, r.service("three", "", "aa", "wildcard"))
	if err := wildcard(); err == nil || strings.Contains(err.Error(), "could not be listed") {
		t.Errorf("%v", err)
	}
}

// One application has two services for a while, and each its own kind of certificate.
func TestANewCertificateReachesTheSecondServiceOfAnApplication(t *testing.T) {
	for name, order := range map[string][2]string{"own first": {"own", "wildcard"}, "own last": {"wildcard", "own"}} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			r := newRollout(t)
			a, b := r.service("one", "", "aa", order[0]), r.service("one", "", "aa", order[1])
			a.Service, b.Service = "dev-a-one", "dev-b-one"
			r.script(a, b)
			r.m.OnIssued(ctx, issued("bb", ""))
			assertRedeployed(t, r, "one")
			r.later()
			r.m.OnIssued(ctx, issued("cc", "one"))
			r.m.OnIssued(ctx, issued("dd", "another"))
			assertRedeployed(t, r, "one", "one")
		})
	}
}

// Of two services on the same kind the first has the new certificate already.
func TestAServiceWithTheNewCertificateDoesNotSettleItForTheSecondOne(t *testing.T) {
	r := newRollout(t)
	a, b := r.service("one", "", "bb", "wildcard"), r.service("one", "", "aa", "wildcard")
	a.Service, b.Service = "dev-a-one", "dev-b-one"
	r.script(a, b)
	r.m.OnIssued(context.Background(), issued("bb", ""))
	assertRedeployed(t, r, "one")
}
