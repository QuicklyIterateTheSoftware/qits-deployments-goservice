package certs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

// --- fakes -------------------------------------------------------------------------------------

// fakeRunner answers `docker service ls -q` and the label inspect with the scripted services.
type fakeRunner struct {
	mu       sync.Mutex
	services []domain.LabelledService
	failLs   bool
	inspect  *swarm.CmdResult // answered as it is, in place of the labels
	calls    [][]string
}

func (r *fakeRunner) Run(_ context.Context, _ []string, _ string, _ string, args ...string) (swarm.CmdResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, append([]string(nil), args...))
	if len(args) >= 2 && args[0] == "service" && args[1] == "ls" {
		if r.failLs {
			return swarm.CmdResult{ExitCode: 1, Stderr: "cannot connect to the docker daemon"}, nil
		}
		var ids []string
		for i := range r.services {
			ids = append(ids, "id"+string(rune('a'+i)))
		}
		return swarm.CmdResult{Stdout: strings.Join(ids, "\n")}, nil
	}
	if len(args) >= 2 && args[0] == "service" && args[1] == "inspect" {
		if r.inspect != nil {
			return *r.inspect, nil
		}
		var b strings.Builder
		for _, s := range r.services {
			raw, _ := json.Marshal(s.Labels)
			b.WriteString(s.Service + "\t" + string(raw) + "\n")
		}
		return swarm.CmdResult{Stdout: b.String()}, nil
	}
	return swarm.CmdResult{ExitCode: 1}, errors.New("unexpected docker call")
}

func driverWith(r *fakeRunner) *swarm.Driver { return swarm.NewDriver(swarm.Config{}, r) }

type staticTokens struct{}

func (staticTokens) Token(context.Context) (string, error) { return "t0k", nil }

// fakeCertificates stands in for qits-certificates behind its public-certificate URL.
type fakeCertificates struct {
	mu            sync.Mutex
	wildcard      *peers.PublicCert
	wildcardCode  int // when wildcard is nil: 503 unless set
	ownStatus     int
	deleteStatus  int
	fetches       int
	registrations []string // app:names
	drops         []string
}

func (f *fakeCertificates) handler(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Header.Get("Authorization") != "Bearer t0k" {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	switch {
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/public-certificate"):
		f.fetches++
		if f.wildcard == nil {
			code := f.wildcardCode
			if code == 0 {
				code = http.StatusServiceUnavailable
			}
			w.WriteHeader(code)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"serial": f.wildcard.Serial, "names": f.wildcard.Names, "chain": f.wildcard.Chain, "key": f.wildcard.Key})
	case strings.Contains(r.URL.Path, "/own-certificates/"):
		app := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		if r.Method == http.MethodDelete {
			f.drops = append(f.drops, app)
			if f.deleteStatus != 0 {
				w.WriteHeader(f.deleteStatus)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		var body struct {
			Names []string `json:"names"`
		}
		_ = json.Unmarshal(raw, &body)
		f.registrations = append(f.registrations, app+":"+strings.Join(body.Names, ","))
		if f.ownStatus != 0 {
			w.WriteHeader(f.ownStatus)
			_, _ = w.Write([]byte("refused"))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"serial": "9e0b77c1d2", "names": body.Names,
			"certificate": "-----BEGIN CERTIFICATE-----\nown\n-----END CERTIFICATE-----\n",
			"key":         "-----BEGIN PRIVATE KEY-----\nown key\n-----END PRIVATE KEY-----\n",
		})
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func certificatesPeer(t *testing.T, f *fakeCertificates) *peers.CertificatesClient {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(f.handler))
	t.Cleanup(srv.Close)
	return &peers.CertificatesClient{PublicCertURL: srv.URL + "/certificates/api/public-certificate", Tokens: staticTokens{}, HTTP: srv.Client()}
}

var held = peers.PublicCert{
	Serial: "4a1f",
	Names:  []string{"*.qits.wohlben.eu"},
	Chain:  "-----BEGIN CERTIFICATE-----\nwild\n-----END CERTIFICATE-----\n",
	Key:    "-----BEGIN PRIVATE KEY-----\nwild key\n-----END PRIVATE KEY-----\n",
}

func holder(service, serial string) domain.LabelledService {
	return domain.LabelledService{Service: service, Labels: map[string]string{domain.LabelCertificateSerial: serial}}
}

// --- PublicCertificatesTest: the served names ----------------------------------------------------

func TestServedHosts(t *testing.T) {
	m := &Manager{PlatformDomain: "wohlben.eu"}
	platform, tiered, single := domain.Project{Slug: "qits"}, domain.Project{Slug: "acme", Environments: true}, domain.Project{Slug: "nodes"}
	cases := []struct {
		project   domain.Project
		env, host string
		want      []string
	}{
		{platform, "dev", "registry", []string{"registry.qits.wohlben.eu"}},
		{platform, "dev", "landing", []string{"qits.wohlben.eu"}},
		// A project has environments unless it states otherwise, and qits-dns then gives its
		// services no name without one.
		{tiered, "dev", "ci", []string{"ci.dev.acme.wohlben.eu"}},
		{tiered, "dev", "landing", []string{"dev.acme.wohlben.eu"}},
		{single, "dev", "api", []string{"api.nodes.wohlben.eu"}},
		{single, "dev", "landing", []string{"nodes.wohlben.eu"}},
		// No project, no environment where the name needs one, no host label: nothing is served.
		{domain.Project{}, "dev", "ci", nil},
		{tiered, " ", "ci", nil},
		{platform, "dev", " ", nil},
	}
	for _, c := range cases {
		if got := m.ServedHosts(c.project, c.env, c.host); !reflect.DeepEqual(got, c.want) {
			t.Errorf("ServedHosts(%+v, %q, %q) = %v, want %v", c.project, c.env, c.host, got, c.want)
		}
	}
	if got := (&Manager{PlatformDomain: "  "}).ServedHosts(platform, "dev", "ci"); got != nil {
		t.Errorf("no domain must serve nothing, got %v", got)
	}
}

func TestCertsAppDefaultsToTheGoService(t *testing.T) {
	if got := (&Manager{}).certsApp(); got != "qits-certificates-goservice" {
		t.Fatalf("default certificates app %q", got)
	}
	if got := (&Manager{CertificatesApp: "qits-certificates"}).certsApp(); got != "qits-certificates" {
		t.Fatalf("configured certificates app %q", got)
	}
	if (&Manager{}).log() == nil {
		t.Fatal("log must fall back to the default logger")
	}
}

// --- PdDirectAccessDeployTest: the certificate a deployment is handed -----------------------------

func TestForDeployWithoutTLSAsksForNothing(t *testing.T) {
	f := &fakeCertificates{wildcard: &held}
	m := &Manager{Client: certificatesPeer(t, f)}
	b, serial, err := m.ForDeploy(context.Background(), "qits-ci", "dev-qits-ci", spec.TLSNone, nil)
	if err != nil || b != nil || serial != "" {
		t.Fatalf("tls none: %v %q %v", b, serial, err)
	}
	if f.fetches != 0 {
		t.Fatalf("nothing is fetched for a service without tls, fetched %d", f.fetches)
	}
}

func TestForDeployWithoutAClientIsUnavailable(t *testing.T) {
	_, _, err := (&Manager{}).ForDeploy(context.Background(), "qits-ci", "dev-qits-ci", spec.TLSWildcard, nil)
	if err == nil || !strings.Contains(err.Error(), "certificate unavailable") {
		t.Fatalf("expected certificate unavailable, got %v", err)
	}
}

func TestATlsWildcardServiceIsHandedTheCertificateAndItsNames(t *testing.T) {
	f := &fakeCertificates{wildcard: &held}
	m := &Manager{Client: certificatesPeer(t, f)}
	b, serial, err := m.ForDeploy(context.Background(), "qits-held", "dev-qits-held", spec.TLSWildcard, []string{"held.qits.wohlben.eu"})
	if err != nil {
		t.Fatal(err)
	}
	if serial != held.Serial || b.Name != domain.CertificateResource || b.Values["SERIAL"] != held.Serial {
		t.Fatalf("binding %+v serial %q", b, serial)
	}
	if b.CertPEM != held.Chain || b.CertKey != held.Key {
		t.Fatalf("the chain and key are handed as secrets: %+v", b)
	}
	if f.fetches != 1 {
		t.Fatalf("fetches %d", f.fetches)
	}
}

func TestAColdBootDeploysWithoutACertificate(t *testing.T) {
	// qits-3261 case b: no service holds a certificate yet, so qits-certificates may not exist.
	f := &fakeCertificates{}
	m := &Manager{Client: certificatesPeer(t, f), Driver: driverWith(&fakeRunner{services: []domain.LabelledService{{Service: "dev-plain"}}})}
	b, serial, err := m.ForDeploy(context.Background(), "qits-none", "dev-qits-none", spec.TLSWildcard, nil)
	if err != nil || b != nil || serial != "" {
		t.Fatalf("cold boot: %v %q %v", b, serial, err)
	}
	if f.fetches != 1 {
		t.Fatalf("asked once, got %d", f.fetches)
	}
	// Without any driver nothing can hold a certificate either.
	m.Driver = nil
	if b, _, err := m.ForDeploy(context.Background(), "qits-none", "dev-qits-none", spec.TLSWildcard, nil); err != nil || b != nil {
		t.Fatalf("no driver: %v %v", b, err)
	}
}

func TestACertificateThatCannotBeFetchedFailsTheDeployment(t *testing.T) {
	// qits-3261: no volume fallback. A certificate is handed out on this platform, so this is no cold boot.
	f := &fakeCertificates{}
	m := &Manager{Client: certificatesPeer(t, f), Driver: driverWith(&fakeRunner{services: []domain.LabelledService{holder("dev-other", "4a1f")}})}
	_, _, err := m.ForDeploy(context.Background(), "qits-fails", "dev-qits-fails", spec.TLSWildcard, nil)
	if err == nil || !strings.Contains(err.Error(), "certificate unavailable") || !strings.Contains(err.Error(), "no public certificate held yet") {
		t.Fatalf("expected the refusal, got %v", err)
	}
	// A peer that answers with an error names that error.
	f.wildcardCode = http.StatusForbidden
	_, _, err = m.ForDeploy(context.Background(), "qits-fails", "dev-qits-fails", spec.TLSWildcard, nil)
	if err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected the peer's status in the refusal, got %v", err)
	}
}

func TestQitsCertificatesKeepsTheCertificateItHoldsWhenItCannotAnswer(t *testing.T) {
	// qits-3261 case a: qits-certificates is stop-first and is the source; its own deployment hands
	// the serial its live service holds, whose secrets swarm still has.
	f := &fakeCertificates{}
	r := &fakeRunner{services: []domain.LabelledService{holder("dev-other", "77"), holder("dev-qits-certificates-goservice", held.Serial)}}
	m := &Manager{Client: certificatesPeer(t, f), Driver: driverWith(r)}
	b, serial, err := m.ForDeploy(context.Background(), "qits-certificates-goservice", "dev-qits-certificates-goservice", spec.TLSWildcard, nil)
	if err != nil {
		t.Fatal(err)
	}
	if serial != held.Serial || b.Values["SERIAL"] != held.Serial || b.CertPEM != "" || b.CertKey != "" {
		t.Fatalf("expected the held serial without chain or key, got %+v %q", b, serial)
	}
}

func TestQitsCertificatesHoldingNothingDeploysWithoutOne(t *testing.T) {
	f := &fakeCertificates{}
	cases := map[string]*swarm.Driver{
		"another holds one": driverWith(&fakeRunner{services: []domain.LabelledService{holder("dev-other", "77")}}),
		"no driver":         nil,
	}
	for name, d := range cases {
		m := &Manager{Client: certificatesPeer(t, f), Driver: d}
		b, serial, err := m.ForDeploy(context.Background(), "qits-certificates-goservice", "dev-qits-certificates-goservice", spec.TLSWildcard, nil)
		if err != nil || b != nil || serial != "" {
			t.Errorf("%s: %v %q %v", name, b, serial, err)
		}
	}
}

func TestServicesThatCannotBeListedAreNoColdBoot(t *testing.T) {
	// qits-certificates itself is refused too: without the listing its held certificate is unknown,
	// and going on would take it off the live service.
	for _, app := range []string{"qits-unlisted", "qits-certificates-goservice"} {
		m := &Manager{Client: certificatesPeer(t, &fakeCertificates{}), Driver: driverWith(&fakeRunner{failLs: true})}
		b, _, err := m.ForDeploy(context.Background(), app, "dev-"+app, spec.TLSWildcard, nil)
		if b != nil || err == nil || !strings.Contains(err.Error(), "certificate unavailable") || !strings.Contains(err.Error(), "could not be listed") {
			t.Fatalf("%s: %v %v", app, b, err)
		}
	}
}

func TestATlsOwnServiceRegistersItsServedHostsAndIsHandedTheirPair(t *testing.T) {
	f := &fakeCertificates{wildcard: &held}
	m := &Manager{Client: certificatesPeer(t, f)}
	b, serial, err := m.ForDeploy(context.Background(), "repo-own-held", "dev-repo-own-held", spec.TLSOwn, []string{"ownheld.qits.wohlben.eu"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(f.registrations, []string{"repo-own-held:ownheld.qits.wohlben.eu"}) {
		t.Fatalf("registrations %v", f.registrations)
	}
	if f.fetches != 0 {
		t.Fatal("the wildcard is never asked for")
	}
	if serial != "9e0b77c1d2" || b.Values["SERIAL"] != "9e0b77c1d2" || b.CertKey != "-----BEGIN PRIVATE KEY-----\nown key\n-----END PRIVATE KEY-----\n" || !strings.Contains(b.CertPEM, "own") {
		t.Fatalf("binding %+v", b)
	}
	if len(f.drops) != 0 {
		t.Fatalf("nothing dropped: %v", f.drops)
	}
}

func TestATlsOwnRegistrationThatFailsFailsTheDeployment(t *testing.T) {
	f := &fakeCertificates{wildcard: &held, ownStatus: http.StatusConflict}
	m := &Manager{Client: certificatesPeer(t, f)}
	_, _, err := m.ForDeploy(context.Background(), "repo-own-refused", "dev-repo-own-refused", spec.TLSOwn, []string{"x.qits.wohlben.eu"})
	if err == nil || !strings.Contains(err.Error(), "certificate unavailable") || !strings.Contains(err.Error(), "409") {
		t.Fatalf("expected the refusal, got %v", err)
	}
}

func TestATlsOwnServiceWithoutAHostFailsWithoutAsking(t *testing.T) {
	f := &fakeCertificates{wildcard: &held}
	m := &Manager{Client: certificatesPeer(t, f)}
	_, _, err := m.ForDeploy(context.Background(), "repo-own-nohost", "dev-repo-own-nohost", spec.TLSOwn, nil)
	if err == nil || !strings.Contains(err.Error(), "at least one served host") {
		t.Fatalf("expected the refusal, got %v", err)
	}
	if len(f.registrations) != 0 {
		t.Fatalf("nothing registered: %v", f.registrations)
	}
	// qits-certificates itself cannot declare tls: own.
	_, _, err = m.ForDeploy(context.Background(), "qits-certificates-goservice", "dev-x", spec.TLSOwn, []string{"c.qits.wohlben.eu"})
	if err == nil || !strings.Contains(err.Error(), "cannot declare tls: own") {
		t.Fatalf("expected the self refusal, got %v", err)
	}
}

func ownService(service, app string) domain.LabelledService {
	return domain.LabelledService{Service: service, Labels: map[string]string{domain.LabelAppName: app, domain.LabelTLS: string(spec.TLSOwn)}}
}

func TestSwitchingBackFromTlsOwnDropsTheSet(t *testing.T) {
	f := &fakeCertificates{}
	m := &Manager{Client: certificatesPeer(t, f), Driver: driverWith(&fakeRunner{services: []domain.LabelledService{ownService("dev-repo-own-back", "repo-own-back")}})}
	// The service being redeployed is the one still labelled own: it does not keep the set.
	m.Release(context.Background(), "repo-own-back", "dev-repo-own-back")
	if !reflect.DeepEqual(f.drops, []string{"repo-own-back"}) {
		t.Fatalf("drops %v", f.drops)
	}
}

func TestAnotherEnvironmentStillOnTlsOwnKeepsTheSet(t *testing.T) {
	f := &fakeCertificates{}
	r := &fakeRunner{services: []domain.LabelledService{ownService("dev-repo-own-other", "repo-own-other"), ownService("prod-repo-own-other", "repo-own-other")}}
	m := &Manager{Client: certificatesPeer(t, f), Driver: driverWith(r)}
	m.Release(context.Background(), "repo-own-other", "dev-repo-own-other")
	if len(f.drops) != 0 {
		t.Fatalf("the set is per application, and still in use: %v", f.drops)
	}
}

// Whether another environment still uses the set is unknown then, and a deleted one is gone.
func TestServicesThatCannotBeListedKeepTheSetAndTheDropIsOwed(t *testing.T) {
	ctx := context.Background()
	f := &fakeCertificates{}
	r := &fakeRunner{failLs: true}
	m := &Manager{Client: certificatesPeer(t, f), Driver: driverWith(r)}
	m.Release(ctx, "x", "dev-x")
	if len(f.drops) != 0 {
		t.Fatalf("drops %v", f.drops)
	}
	r.failLs = false
	m.AfterDeploy(ctx, "x", "dev-x", false)
	if !reflect.DeepEqual(f.drops, []string{"x"}) {
		t.Fatalf("the next deployment pays the drop: %v", f.drops)
	}
}

// The other environment's service is in the listing, but not to be read (qits-4362).
func TestAGarbledListingKeepsTheSetAndTheDropIsOwed(t *testing.T) {
	ctx := context.Background()
	const x = "dev-x\t{}\n"
	for what, answer := range map[string]swarm.CmdResult{
		"a line without labels": {Stdout: x + "prod-x\n"},
		"cut labels":            {Stdout: x + "prod-x\t{\"qits"},
		"a service left out":    {Stdout: x},
	} {
		f := &fakeCertificates{}
		r := &fakeRunner{services: []domain.LabelledService{{Service: "dev-x"}, ownService("prod-x", "x")}, inspect: &answer}
		m := &Manager{Client: certificatesPeer(t, f), Driver: driverWith(r)}
		m.Release(ctx, "x", "dev-x")
		if len(f.drops) != 0 || !m.owedDrops["x"] {
			t.Errorf("%s: drops %v, owed %v", what, f.drops, m.owedDrops)
		}
	}
}

func TestAServiceRemovedMeanwhileDoesNotHoldTheDropUp(t *testing.T) {
	f := &fakeCertificates{}
	r := &fakeRunner{services: []domain.LabelledService{ownService("dev-x", "x"), {Service: "dev-y"}},
		inspect: &swarm.CmdResult{ExitCode: 1, Stdout: "dev-y\tnull\n", Stderr: "no such service: ida\n"}}
	m := &Manager{Client: certificatesPeer(t, f), Driver: driverWith(r)}
	m.Release(context.Background(), "x", "dev-x")
	if !reflect.DeepEqual(f.drops, []string{"x"}) {
		t.Fatalf("drops %v", f.drops)
	}
}

func TestAFailedDropIsOwedAndNeverFails(t *testing.T) {
	f := &fakeCertificates{deleteStatus: http.StatusForbidden}
	m := &Manager{Client: certificatesPeer(t, f)}
	m.Release(context.Background(), "repo-own-owed", "")
	if !reflect.DeepEqual(f.drops, []string{"repo-own-owed"}) {
		t.Fatalf("asked, and it failed: %v", f.drops)
	}
	if !m.owedDrops["repo-own-owed"] {
		t.Fatalf("the failed drop is remembered as owed: %v", m.owedDrops)
	}
	// Without a client there is nobody to ask.
	(&Manager{}).Release(context.Background(), "repo-own-owed", "")
}

func TestAFailedDropIsTriedAgainOnTheNextDeployment(t *testing.T) {
	ctx := context.Background()
	f := &fakeCertificates{deleteStatus: http.StatusForbidden}
	r := &fakeRunner{services: []domain.LabelledService{ownService("dev-x", "x")}}
	m := &Manager{Client: certificatesPeer(t, f), Driver: driverWith(r)}
	if !m.HoldsOwn(ctx, "dev-x") || m.HoldsOwn(ctx, "dev-y") {
		t.Fatal("the live label says who holds its own")
	}
	m.AfterDeploy(ctx, "x", "dev-x", true)
	r.services = nil // the live service no longer says own; the owed drop is tried again all the same
	m.AfterDeploy(ctx, "x", "dev-x", false)
	f.deleteStatus = 0
	m.AfterDeploy(ctx, "x", "dev-x", false)
	if len(f.drops) != 3 {
		t.Fatalf("drops %v", f.drops)
	}
	// Once it went through it is owed no more, and an application that was never own drops nothing.
	m.AfterDeploy(ctx, "x", "dev-x", false)
	m.AfterDeploy(ctx, "never-own", "dev-never-own", false)
	if len(f.drops) != 3 {
		t.Fatalf("drops %v", f.drops)
	}
	// A deployment back on tls: own makes an owed drop moot.
	f.deleteStatus = http.StatusForbidden
	m.Release(ctx, "x", "dev-x")
	if _, _, err := m.ForDeploy(ctx, "x", "dev-x", spec.TLSOwn, []string{"x.qits.wohlben.eu"}); err != nil {
		t.Fatal(err)
	}
	m.AfterDeploy(ctx, "x", "dev-x", false)
	if len(f.drops) != 4 {
		t.Fatalf("a wanted set was dropped: %v", f.drops)
	}
}

// --- PdCertificateRolloutTest -------------------------------------------------------------------

type rollout struct {
	t          *testing.T
	m          *Manager
	runner     *fakeRunner
	envID      string
	redeployed []string
	whys       []string
}

func openPool(t *testing.T) *db.Pool {
	t.Helper()
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := db.Migrate(ctx, pool, migrations.FS, db.MigrateOptions{}); err != nil {
		t.Fatal(err)
	}
	return pool
}

func newRollout(t *testing.T) *rollout {
	t.Helper()
	pool := openPool(t)
	envID := ids.New().String()
	if _, err := store.New(pool).InsertEnvironment(context.Background(), store.InsertEnvironmentParams{
		ID: envID, Name: "cert-rollout-" + envID[len(envID)-8:], Network: "qits-net", CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	r := &rollout{t: t, runner: &fakeRunner{}, envID: envID}
	r.m = &Manager{Pool: pool, Driver: driverWith(r.runner), QueueRedeploy: func(_ context.Context, app, envName, why string) error {
		if !strings.HasPrefix(envName, "cert-rollout-") {
			t.Errorf("redeployed into %q", envName)
		}
		r.redeployed = append(r.redeployed, app)
		r.whys = append(r.whys, why)
		return nil
	}}
	return r
}

// service mirrors the Java fixture: tls is "", "wildcard" or "own"; reload and serial may be empty.
func (r *rollout) service(app, reload, serial, tls string) domain.LabelledService {
	labels := map[string]string{domain.LabelAppName: app, domain.LabelEnvironment: r.envID}
	if tls != "" {
		labels[domain.LabelTLS] = tls
	}
	if reload != "" {
		labels[domain.LabelCertificateReload] = reload
	}
	if serial != "" {
		labels[domain.LabelCertificateSerial] = serial
	}
	labels[domain.LabelServedHosts] = app + ".qits.wohlben.eu"
	return domain.LabelledService{Service: "dev-" + app, Labels: labels}
}

func (r *rollout) script(svcs ...domain.LabelledService) { r.runner.services = svcs }

func issued(serial, set string) CertificateIssuedPayload {
	return CertificateIssuedPayload{Kind: "public", Serial: serial, PreviousSerial: "aa", Names: []string{"*.qits.wohlben.eu"}, Set: set}
}

func assertRedeployed(t *testing.T, r *rollout, want ...string) {
	t.Helper()
	if want == nil {
		want = []string{}
	}
	got := r.redeployed
	if got == nil {
		got = []string{}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("redeployed %v, want %v", got, want)
	}
}

func TestAServiceWithoutACertificateIsRedeployedForAnyNameItServes(t *testing.T) {
	r := newRollout(t)
	r.script(r.service("fresh", "restart", "", ""))
	r.m.OnIssued(context.Background(), issued("bb", ""))
	assertRedeployed(t, r, "fresh")
	if r.whys[0] != "The certificate bb covers fresh.qits.wohlben.eu" {
		t.Fatalf("why %q", r.whys[0])
	}
}

func TestANewNameRedeploysOnlyTheServiceThatServesIt(t *testing.T) {
	r := newRollout(t)
	at := func(app, reload, hosts string) domain.LabelledService {
		s := r.service(app, reload, "aa", "")
		s.Labels[domain.LabelServedHosts] = hosts
		return s
	}
	r.script(at("landing", "restart", "acme.wohlben.eu"), at("covered", "restart", "x.qits.wohlben.eu"), at("memory", "", "acme.wohlben.eu"))
	ev := CertificateIssuedPayload{Serial: "bb", PreviousSerial: "AA", Names: []string{"wohlben.eu", "*.qits.wohlben.eu"}, AddedNames: []string{"wohlben.eu"}}
	r.m.OnIssued(context.Background(), ev)
	// Nothing either serves is newly covered: acme.wohlben.eu is not, x.qits was before.
	assertRedeployed(t, r)

	ev.Serial, ev.Names, ev.AddedNames = "cc", append(ev.Names, "acme.wohlben.eu"), []string{"acme.wohlben.eu"}
	r.m.OnIssued(context.Background(), ev)
	assertRedeployed(t, r, "landing")
}

func TestAWildcardCoversOneLabelOnly(t *testing.T) {
	names := []string{"*.qits.wohlben.eu", "wohlben.eu"}
	for host, want := range map[string]bool{
		"registry.qits.wohlben.eu": true, "REGISTRY.qits.wohlben.eu": true, "wohlben.eu": true,
		"a.b.qits.wohlben.eu": false, "qits.wohlben.eu": false, "x.wohlben.eu": false, "": false, "localhost": false,
	} {
		if covers(names, host) != want {
			t.Errorf("covers %q = %v", host, !want)
		}
	}
}

func TestAStagingCertificateRedeploysNothing(t *testing.T) {
	r := newRollout(t)
	r.script(r.service("fresh", "restart", "", ""))
	ev := issued("bb", "")
	ev.Staging = true
	r.m.OnIssued(context.Background(), ev)
	// Neither does another kind of certificate, nor an event without a serial.
	other := issued("bb", "")
	other.Kind = "internal"
	r.m.OnIssued(context.Background(), other)
	r.m.OnIssued(context.Background(), issued(" ", ""))
	assertRedeployed(t, r)
}

func TestAnExpiringSerialRedeploysItsHoldersOnce(t *testing.T) {
	r := newRollout(t)
	r.script(
		r.service("old", "restart", "00AA", ""),
		r.service("current", "restart", "bb", ""),
		r.service("memory", "", "aa", ""))
	ev := CertificateExpiringPayload{Serial: "aa", CurrentSerial: "bb"}
	r.m.OnExpiring(context.Background(), ev)
	r.m.OnExpiring(context.Background(), ev)
	// serials compare as hex; the second event is a dupe
	assertRedeployed(t, r, "old")
	if r.whys[0] != "The certificate aa expires; bb is current" {
		t.Fatalf("why %q", r.whys[0])
	}
}

func TestNoNewerSerialRedeploysNothing(t *testing.T) {
	r := newRollout(t)
	r.script(r.service("old", "restart", "aa", ""))
	r.m.OnExpiring(context.Background(), CertificateExpiringPayload{Serial: "aa", CurrentSerial: "AA"})
	r.m.OnExpiring(context.Background(), CertificateExpiringPayload{Serial: "aa", CurrentSerial: " "})
	r.m.OnExpiring(context.Background(), CertificateExpiringPayload{Kind: "internal", Serial: "aa", CurrentSerial: "bb"})
	assertRedeployed(t, r)
}

func TestEveryTlsServiceIsRedeployedOnANewSerial(t *testing.T) {
	// Its secrets hold the generation it started with (qits-3261).
	r := newRollout(t)
	r.script(
		r.service("held", "", "aa", "wildcard"),
		r.service("current", "", "bb", "wildcard"),
		r.service("plain", "", "", ""))
	r.m.OnIssued(context.Background(), issued("bb", ""))
	r.m.OnIssued(context.Background(), issued("bb", ""))
	// once per serial, never the one that holds it
	assertRedeployed(t, r, "held")
	if r.whys[0] != "The certificate bb is new and held holds one generation" {
		t.Fatalf("why %q", r.whys[0])
	}
}

func TestATlsServiceDeployedWithoutACertificateGetsTheFirstOne(t *testing.T) {
	r := newRollout(t)
	r.script(r.service("cold", "", "", "wildcard"))
	r.m.OnIssued(context.Background(), issued("aa", ""))
	assertRedeployed(t, r, "cold")
}

func TestAMemoryServiceIsNotRedeployedOnANewSerial(t *testing.T) {
	r := newRollout(t)
	r.script(r.service("swaps", "memory", "aa", "wildcard"), r.service("unlabelled", "", "aa", "wildcard"))
	r.m.OnIssued(context.Background(), issued("bb", ""))
	assertRedeployed(t, r, "unlabelled")
}

func TestAMemoryServiceIsNotRedeployedForAnExpiringSerial(t *testing.T) {
	r := newRollout(t)
	r.script(r.service("swaps", "memory", "aa", "wildcard"), r.service("restarts", "restart", "aa", "wildcard"))
	r.m.OnExpiring(context.Background(), CertificateExpiringPayload{Serial: "aa", CurrentSerial: "bb"})
	assertRedeployed(t, r, "restarts")
}

func TestAnOwnSerialRedeploysOnlyItsApplication(t *testing.T) {
	r := newRollout(t)
	r.script(
		r.service("qits-public", "", "aa", "own"),
		r.service("qits-other", "", "aa", "own"),
		r.service("wild", "", "aa", "wildcard"),
		r.service("wild-restart", "restart", "aa", "wildcard"))
	r.m.OnIssued(context.Background(), issued("cc", "qits-public"))
	r.m.OnIssued(context.Background(), issued("cc", "qits-public"))
	// its own set alone, once per serial
	assertRedeployed(t, r, "qits-public")
}

func TestAWildcardSerialNeverTouchesAnOwnService(t *testing.T) {
	r := newRollout(t)
	r.script(
		r.service("qits-public", "", "aa", "own"),
		r.service("qits-public-restart", "restart", "aa", "own"),
		r.service("wild", "", "aa", "wildcard"))
	r.m.OnIssued(context.Background(), issued("bb", "wildcard"))
	assertRedeployed(t, r, "wild")
}

func TestAnEventWithoutASetIsTheWildcards(t *testing.T) {
	r := newRollout(t)
	r.script(r.service("qits-public", "", "aa", "own"), r.service("wild", "", "aa", "wildcard"))
	r.m.OnIssued(context.Background(), issued("bb", " "))
	assertRedeployed(t, r, "wild")
}

func TestAnOwnServiceThatReloadsInMemoryIsNotRedeployed(t *testing.T) {
	r := newRollout(t)
	r.script(r.service("qits-public", "memory", "aa", "own"), r.service("qits-other", "memory", "aa", "wildcard"))
	r.m.OnIssued(context.Background(), issued("cc", "qits-public"))
	assertRedeployed(t, r)
}

func TestAnExpiringOwnSerialRedeploysOnlyItsHolders(t *testing.T) {
	r := newRollout(t)
	r.script(r.service("qits-public", "", "aa", "own"), r.service("wild", "restart", "aa", "wildcard"))
	r.m.OnExpiring(context.Background(), CertificateExpiringPayload{Kind: "public", Serial: "aa", CurrentSerial: "bb", Set: "qits-public"})
	assertRedeployed(t, r, "qits-public")
	r.redeployed = nil
	r.m.OnExpiring(context.Background(), CertificateExpiringPayload{Serial: "aa", CurrentSerial: "bb"})
	// the wildcard's expiry reaches the wildcard alone
	assertRedeployed(t, r, "wild")
}

func TestRolloutSkipsServicesItCannotPlace(t *testing.T) {
	r := newRollout(t)
	unknownEnv := r.service("elsewhere", "restart", "aa", "wildcard")
	unknownEnv.Labels[domain.LabelEnvironment] = "no-such-environment"
	noApp := r.service("", "restart", "aa", "wildcard")
	r.script(unknownEnv, noApp)
	r.m.OnIssued(context.Background(), issued("bb", ""))
	assertRedeployed(t, r)
}

func TestAFailedRedeployIsLoggedAndTheRolloutGoesOn(t *testing.T) {
	r := newRollout(t)
	r.script(r.service("one", "restart", "aa", "wildcard"), r.service("two", "restart", "aa", "wildcard"))
	var asked []string
	r.m.QueueRedeploy = func(_ context.Context, app, _, _ string) error {
		asked = append(asked, app)
		return errors.New("queue unavailable")
	}
	r.m.OnIssued(context.Background(), issued("bb", ""))
	if !reflect.DeepEqual(asked, []string{"one", "two"}) {
		t.Fatalf("asked %v", asked)
	}
}

// failing makes the queue refuse app until the returned func is called, and counts what is asked of it.
func (r *rollout) failing(app string) (asked *int, mend func()) {
	queue, down, n := r.m.QueueRedeploy, true, 0
	r.m.QueueRedeploy = func(ctx context.Context, a, envName, why string) error {
		if a == app {
			n++
			if down {
				return errors.New("queue unavailable")
			}
		}
		return queue(ctx, a, envName, why)
	}
	return &n, func() { down = false }
}

func TestARedeployThatCouldNotBeQueuedIsTriedAgainOnTheNextEvent(t *testing.T) {
	ctx := context.Background()
	r := newRollout(t)
	r.script(r.service("one", "restart", "aa", "wildcard"), r.service("two", "restart", "aa", "wildcard"))
	_, mend := r.failing("one")
	r.m.OnIssued(ctx, issued("bb", ""))
	assertRedeployed(t, r, "two") // one that fails never stops another
	mend()
	r.m.OnIssued(ctx, issued("bb", ""))
	r.m.OnIssued(ctx, issued("bb", ""))
	assertRedeployed(t, r, "two", "one")
}

// deployed records a deployment of app made now.
func (r *rollout) deployed(app, status, container string) {
	r.t.Helper()
	p := store.InsertDeploymentParams{ID: ids.New().String(), ApplicationName: app, EnvironmentID: &r.envID, Status: status, CreatedAt: time.Now().UTC()}
	if container != "" {
		p.ContainerName = &container
	}
	if _, err := store.New(r.m.Pool).InsertDeployment(context.Background(), p); err != nil {
		r.t.Fatal(err)
	}
}

// later lets the waits of every owed redeploy pass.
func (r *rollout) later() {
	for k, o := range r.m.owed {
		o.next = time.Time{}
		r.m.owed[k] = o
	}
}

func TestARedeployThatCannotBeQueuedIsSpacedOutAndStopsNoOther(t *testing.T) {
	ctx := context.Background()
	r := newRollout(t)
	var logs bytes.Buffer
	r.m.Log = slog.New(slog.NewTextHandler(&logs, nil))
	r.script(r.service("one", "restart", "aa", "wildcard"))
	asked, mend := r.failing("one")
	r.m.OnIssued(ctx, issued("bb", ""))
	r.m.RetryRollouts(ctx) // the first retry is the next tick
	if *asked != 2 {
		t.Fatalf("asked %d times", *asked)
	}
	for range 3 {
		r.m.RetryRollouts(ctx)
		r.m.OnIssued(ctx, issued("bb", ""))
	}
	if *asked != 2 || strings.Count(logs.String(), "could not be queued") != 2 {
		t.Fatalf("asked %d times, logs %s", *asked, logs.String())
	}
	r.script(r.service("one", "restart", "aa", "wildcard"), r.service("own", "", "aa", "own"))
	r.m.OnIssued(ctx, issued("cc", "own"))
	assertRedeployed(t, r, "own")
	r.later()
	r.m.OnIssued(ctx, issued("cc", "own")) // its row may still wait for the worker
	assertRedeployed(t, r, "own")
	r.deployed("own", "ACTIVE", "dev-own")
	mend()
	r.later()
	r.m.RetryRollouts(ctx)
	r.m.RetryRollouts(ctx)
	assertRedeployed(t, r, "own", "one")
}

func TestAQueuedRedeployIsRepeatedOnlyWhenItNeverReachedTheService(t *testing.T) {
	ctx := context.Background()
	for name, c := range map[string]struct {
		status, container string
		again             bool
	}{
		"refused before it changed anything": {"FAILED", "", true},
		"failed its health check":            {"FAILED", "dev-one", false},
		"rolled back":                        {"ROLLED_BACK", "dev-one", false},
		"active without the new serial":      {"ACTIVE", "dev-one", false},
		"still waiting for the git host":     {"QUEUED", "", false},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRollout(t)
			r.script(r.service("one", "restart", "aa", "wildcard"))
			r.m.OnIssued(ctx, issued("bb", ""))
			r.deployed("one", c.status, c.container)
			r.m.RetryRollouts(ctx)
			assertRedeployed(t, r, "one") // not before its wait
			r.later()
			r.m.RetryRollouts(ctx)
			r.m.OnIssued(ctx, issued("bb", ""))
			if c.again {
				assertRedeployed(t, r, "one", "one")
			} else {
				assertRedeployed(t, r, "one")
			}
		})
	}
}

func TestAnOwedRedeployIsDroppedOnceTheServiceHoldsTheCertificateOrIsGone(t *testing.T) {
	ctx := context.Background()
	r := newRollout(t)
	for _, now := range [][]domain.LabelledService{{r.service("one", "restart", "bb", "wildcard")}, {}} {
		r.script(r.service("one", "restart", "aa", "wildcard"))
		asked, _ := r.failing("one")
		r.m.OnIssued(ctx, issued("bb", ""))
		r.script(now...)
		r.later()
		r.m.RetryRollouts(ctx)
		if *asked != 1 || len(r.m.owed) != 0 {
			t.Fatalf("asked %d, owed %v", *asked, r.m.owed)
		}
	}
}

func TestANewerCertificateReplacesTheOwedOne(t *testing.T) {
	ctx := context.Background()
	r := newRollout(t)
	r.script(r.service("one", "restart", "aa", "wildcard"))
	_, mend := r.failing("one")
	r.m.OnIssued(ctx, issued("bb", ""))
	mend()
	r.m.OnIssued(ctx, issued("cc", ""))
	r.m.RetryRollouts(ctx)
	assertRedeployed(t, r, "one")
	if !strings.Contains(r.whys[0], "cc") {
		t.Fatalf("why %q", r.whys[0])
	}
}

func TestACertificateIsNotForgottenWhileTheServicesCannotBeListed(t *testing.T) {
	ctx := context.Background()
	r := newRollout(t)
	r.script(r.service("one", "restart", "aa", "wildcard"))
	r.runner.failLs = true
	r.m.OnIssued(ctx, issued("bb", ""))
	assertRedeployed(t, r)
	r.runner.failLs = false
	r.m.RetryRollouts(ctx)
	r.m.RetryRollouts(ctx)
	assertRedeployed(t, r, "one")
}

func TestRolloutWithoutItsCollaboratorsDoesNothing(t *testing.T) {
	r := newRollout(t)
	r.script(r.service("one", "restart", "aa", "wildcard"))
	queue := r.m.QueueRedeploy

	r.m.QueueRedeploy = nil
	r.m.OnIssued(context.Background(), issued("bb", ""))

	r.m.QueueRedeploy = queue
	driver := r.m.Driver
	r.m.Driver = nil
	r.m.OnIssued(context.Background(), issued("bb", ""))

	// Services that cannot be listed redeploy nothing.
	r.m.Driver = driverWith(&fakeRunner{failLs: true})
	r.m.OnIssued(context.Background(), issued("bb", ""))

	// Neither do environments that cannot be read.
	r.m.Driver = driver
	closed := openPool(t)
	closed.Close()
	r.m.Pool = closed
	r.m.OnIssued(context.Background(), issued("bb", ""))
	assertRedeployed(t, r)
}

func TestTheDedupeWindowExpires(t *testing.T) {
	r := newRollout(t)
	r.script(r.service("one", "restart", "aa", "wildcard"))
	r.m.OnIssued(context.Background(), issued("bb", ""))
	r.deployed("one", "ACTIVE", "dev-one")
	r.m.RetryRollouts(context.Background())
	r.m.OnIssued(context.Background(), issued("bb", ""))
	assertRedeployed(t, r, "one")
	// Age the remembered rollout past the window: the same serial redeploys again.
	for k := range r.m.dedupe {
		r.m.dedupe[k] = time.Now().Add(-DedupeWindow - time.Minute)
	}
	r.m.OnIssued(context.Background(), issued("bb", ""))
	assertRedeployed(t, r, "one", "one")
}

func TestHeldSerialAndAnyHasCertificate(t *testing.T) {
	live := []domain.LabelledService{{Service: "dev-a"}, holder("dev-b", " 0a ")}
	if heldSerial(live, "dev-b") != " 0a " || heldSerial(live, "dev-missing") != "" {
		t.Fatal("held serial")
	}
	if !anyHasCertificate(live) || anyHasCertificate([]domain.LabelledService{holder("dev-a", "  ")}) {
		t.Fatal("dev-b holds one, and a blank serial is no certificate")
	}
}

func TestCertBinding(t *testing.T) {
	b := certBinding(peers.PublicCert{Serial: "01", Chain: "chain", Key: "key"})
	want := swarm.ResourceBinding{Name: "certificate", Values: map[string]string{"SERIAL": "01"}, CertPEM: "chain", CertKey: "key"}
	if !reflect.DeepEqual(b, want) {
		t.Fatalf("binding %+v", b)
	}
}
