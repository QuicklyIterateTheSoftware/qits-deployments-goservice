// Package certs manages wildcard and per-app own TLS certificate delivery and rollout
// matching qits-deployments-service's PublicCertificates and CertificateRollout.
package certs

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// DedupeWindow matches CertificateRollout.DEDUPE.
const DedupeWindow = 30 * time.Minute

// Manager fetches certificates for deployments and triggers rolling redeploys on certificate events.
type Manager struct {
	Pool            *db.Pool
	Client          *peers.CertificatesClient
	Driver          *swarm.Driver
	PlatformDomain  string
	CertificatesApp string // default "qits-certificates-goservice"
	QueueRedeploy   func(ctx context.Context, app, envName, why string) error
	Log             *slog.Logger

	mu sync.Mutex
	// owedDrops are the applications whose own certificate is still to be deleted: the next
	// successful deployment of each tries again. Memory only. A set a restart forgets costs
	// qits-certificates renewals and grants nothing.
	owedDrops map[string]bool
	dedupe    map[string]time.Time
}

func (m *Manager) certsApp() string {
	if strings.TrimSpace(m.CertificatesApp) != "" {
		return m.CertificatesApp
	}
	return "qits-certificates-goservice"
}

func (m *Manager) log() *slog.Logger {
	if m.Log != nil {
		return m.Log
	}
	return slog.Default()
}

// ServedHosts computes the FQDNs served by (projectSlug, envName, hostLabel).
func (m *Manager) ServedHosts(projectSlug, envName, hostLabel string) []string {
	dom := strings.TrimSpace(m.PlatformDomain)
	host := strings.TrimSpace(hostLabel)
	if dom == "" || host == "" {
		return nil
	}
	proj := strings.TrimSpace(projectSlug)
	if proj == "" {
		proj = "qits"
	}
	primary := host + "." + proj + "." + dom
	if host == "landing" {
		primary = proj + "." + dom
	}
	out := []string{primary}
	if proj != "qits" && strings.TrimSpace(envName) != "" {
		scoped := host + "." + envName + "." + proj + "." + dom
		if host == "landing" {
			scoped = envName + "." + proj + "." + dom
		}
		out = append(out, scoped)
	}
	return out
}

// ForDeploy fetches the appropriate TLS certificate binding (wildcard or own) for a deployment.
func (m *Manager) ForDeploy(ctx context.Context, appName, serviceName string, tlsMode spec.TLSMode, servedHosts []string) (*swarm.ResourceBinding, string, error) {
	if tlsMode == spec.TLSNone {
		return nil, "", nil
	}
	if m.Client == nil {
		return nil, "", fmt.Errorf("[certificate unavailable: certificates client not configured]")
	}
	if tlsMode == spec.TLSOwn {
		if appName == m.certsApp() {
			return nil, "", fmt.Errorf("[certificate unavailable: %s cannot declare tls: own]", appName)
		}
		if len(servedHosts) == 0 {
			return nil, "", fmt.Errorf("[certificate unavailable: tls: own requires at least one served host]")
		}
		cert, err := m.Client.PutOwn(ctx, appName, servedHosts)
		if err != nil {
			return nil, "", fmt.Errorf("[certificate unavailable: %v]", err)
		}
		// The set is wanted again, so a drop still owed is moot.
		m.settleDrop(appName)
		b := certBinding(cert)
		return &b, cert.Serial, nil
	}

	// tls: wildcard
	cert, avail, err := m.Client.FetchWildcard(ctx)
	if err == nil && avail {
		b := certBinding(cert)
		return &b, cert.Serial, nil
	}
	reason := "no public certificate held yet"
	if err != nil {
		reason = err.Error()
	}
	// Going on without a certificate takes a live service's away, so it needs an answer that there
	// is none to lose. Services that cannot be listed are no such answer, for qits-certificates
	// either (Java deployed that one without a certificate).
	live, listed := m.liveServices(ctx)
	if !listed {
		return nil, "", fmt.Errorf("[certificate unavailable: %s; the live services could not be listed, so whether one holds a certificate is unknown; nothing was changed, the running service keeps its certificate]", reason)
	}
	if appName == m.certsApp() {
		if serial := heldSerial(live, serviceName); serial != "" {
			return &swarm.ResourceBinding{Name: domain.CertificateResource, Values: map[string]string{"SERIAL": serial}}, serial, nil
		}
		return nil, "", nil
	}
	// Cold boot allowance: if NO live service holds a certificate serial yet, allow deploy without cert.
	if !anyHasCertificate(live) {
		m.log().Warn("wildcard certificate unavailable on cold boot; deploying without cert", "application", appName)
		return nil, "", nil
	}
	return nil, "", fmt.Errorf("[certificate unavailable: %s]", reason)
}

// HoldsOwn reports whether the live service carries tls=own. False when it does not exist or the
// services cannot be listed.
func (m *Manager) HoldsOwn(ctx context.Context, service string) bool {
	live, _ := m.liveServices(ctx)
	return slices.ContainsFunc(live, func(s domain.LabelledService) bool {
		return s.Service == service && s.Label(domain.LabelTLS) == string(spec.TLSOwn)
	})
}

// AfterDeploy runs once a deployment of appName that is not tls: own is live: its own certificate
// is dropped when the service it replaced carried tls=own (heldOwn, read before the update rewrote
// the label), or when an earlier drop is still owed (qits-3417). It never fails the deployment.
func (m *Manager) AfterDeploy(ctx context.Context, appName, service string, heldOwn bool) {
	m.mu.Lock()
	owed := m.owedDrops[appName]
	m.mu.Unlock()
	if heldOwn || owed {
		m.Release(ctx, appName, service)
	}
}

func (m *Manager) settleDrop(appName string) {
	m.mu.Lock()
	delete(m.owedDrops, appName)
	m.mu.Unlock()
}

// owe remembers a drop for the next successful deployment of appName.
func (m *Manager) owe(appName string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.owedDrops == nil {
		m.owedDrops = map[string]bool{}
	}
	m.owedDrops[appName] = true
}

// Release deletes an app's own certificate unless another live service of appName still uses
// tls: own. While the services cannot be listed that is unknown, so the drop is only owed.
func (m *Manager) Release(ctx context.Context, appName, exceptService string) {
	if m.Client == nil {
		return
	}
	live, listed := m.liveServices(ctx)
	if !listed {
		m.owe(appName)
		m.log().Warn("the live services could not be listed, so the own certificate is kept; the next deployment of the application tries again", "application", appName)
		return
	}
	for _, s := range live {
		if s.Service != exceptService && s.Label(domain.LabelAppName) == appName && s.Label(domain.LabelTLS) == string(spec.TLSOwn) {
			m.settleDrop(appName)
			return
		}
	}
	if err := m.Client.DeleteOwn(ctx, appName); err != nil {
		m.owe(appName)
		m.log().Warn("failed deleting own certificate; the next deployment of the application tries again", "application", appName, "error", err)
		return
	}
	m.settleDrop(appName)
}

// CertificateIssuedPayload is the bus payload of CertificateIssued.
type CertificateIssuedPayload struct {
	Kind           string   `json:"kind"`
	Serial         string   `json:"serial"`
	PreviousSerial string   `json:"previousSerial"`
	Names          []string `json:"names"`
	AddedNames     []string `json:"addedNames"`
	RemovedNames   []string `json:"removedNames"`
	Staging        bool     `json:"staging"`
	Set            string   `json:"set"`
}

// CertificateExpiringPayload is the bus payload of CertificateExpiring.
type CertificateExpiringPayload struct {
	Kind          string `json:"kind"`
	Serial        string `json:"serial"`
	CurrentSerial string `json:"currentSerial"`
	Set           string `json:"set"`
}

// OnIssued handles CertificateIssued events. A service with a tls label holds one generation and is
// redeployed for every new serial of its set. One labelled only certificate-reload=restart is
// redeployed when the certificate covers a name it serves that the one it holds does not.
func (m *Manager) OnIssued(ctx context.Context, ev CertificateIssuedPayload) {
	if ev.Kind != "" && ev.Kind != "public" {
		return
	}
	if strings.TrimSpace(ev.Serial) == "" || ev.Staging {
		return
	}
	set := strings.TrimSpace(ev.Set)
	if set == "" {
		set = "wildcard"
	}
	// The names of the certificate this one replaces.
	previous := slices.DeleteFunc(slices.Clone(ev.Names), func(n string) bool { return slices.Contains(ev.AddedNames, n) })
	previous = append(previous, ev.RemovedNames...)
	m.rolloutTargets(ctx, set, ev.Serial, func(t rolloutTarget) string {
		if sameSerial(ev.Serial, t.serial) {
			return ""
		}
		if t.pinned {
			return fmt.Sprintf("The certificate %s is new and %s holds one generation", ev.Serial, t.app)
		}
		// On another serial, or on none, the held names are not known: any covered name counts.
		var heldNames []string
		if sameSerial(ev.PreviousSerial, t.serial) {
			heldNames = previous
		}
		for _, host := range t.hosts {
			if covers(ev.Names, host) && !covers(heldNames, host) {
				return fmt.Sprintf("The certificate %s covers %s", ev.Serial, host)
			}
		}
		return ""
	})
}

func sameSerial(a, b string) bool {
	return strings.TrimSpace(a) != "" && swarm.CanonicalSerial(a) == swarm.CanonicalSerial(b)
}

// covers reports whether names cover host: an equal name, or a wildcard for the host's parent (one
// label only, as TLS matches), whatever the case.
func covers(names []string, host string) bool {
	host = strings.ToLower(strings.TrimSpace(host))
	_, parent, dotted := strings.Cut(host, ".")
	return host != "" && slices.ContainsFunc(names, func(n string) bool {
		n = strings.ToLower(strings.TrimSpace(n))
		return n == host || dotted && n == "*."+parent
	})
}

// OnExpiring handles CertificateExpiring events.
func (m *Manager) OnExpiring(ctx context.Context, ev CertificateExpiringPayload) {
	if ev.Kind != "" && ev.Kind != "public" {
		return
	}
	if strings.TrimSpace(ev.Serial) == "" || strings.TrimSpace(ev.CurrentSerial) == "" {
		return
	}
	if swarm.CanonicalSerial(ev.Serial) == swarm.CanonicalSerial(ev.CurrentSerial) {
		return
	}
	set := strings.TrimSpace(ev.Set)
	if set == "" {
		set = "wildcard"
	}
	m.rolloutTargets(ctx, set, ev.CurrentSerial, func(t rolloutTarget) string {
		if !sameSerial(ev.Serial, t.serial) {
			return ""
		}
		return fmt.Sprintf("The certificate %s expires; %s is current", ev.Serial, ev.CurrentSerial)
	})
}

// rolloutTarget is one live service a certificate may be rolled out to.
type rolloutTarget struct {
	app    string
	serial string   // the certificate it holds, "" for none
	hosts  []string // the names it serves
	pinned bool     // it has a tls label: only a new task sees a new certificate
}

// rolloutTargets redeploys the live services of set for which whyFn gives a reason.
func (m *Manager) rolloutTargets(ctx context.Context, set, targetSerial string, whyFn func(rolloutTarget) string) {
	if m.Driver == nil || m.QueueRedeploy == nil {
		return
	}
	svcs, ok := m.Driver.LabelledServices(ctx)
	if !ok {
		return
	}
	envs, err := store.New(m.Pool).ListEnvironments(ctx)
	if err != nil {
		return
	}
	envByID := make(map[string]string, len(envs))
	for _, e := range envs {
		envByID[e.ID] = e.Name
	}

	now := time.Now()
	for _, svc := range svcs {
		if svc.Label(domain.LabelCertificateReload) == string(spec.CertReloadMemory) {
			continue
		}
		tlsVal := svc.Label(domain.LabelTLS)
		restart := svc.Label(domain.LabelCertificateReload) == string(spec.CertReloadRestart)
		pinned := tlsVal == string(spec.TLSWildcard) || tlsVal == string(spec.TLSOwn)
		if !restart && !pinned {
			continue
		}
		app := strings.TrimSpace(svc.Label(domain.LabelAppName))
		envID := strings.TrimSpace(svc.Label(domain.LabelEnvironment))
		envName := envByID[envID]
		if app == "" || envName == "" {
			continue
		}
		svcSet := "wildcard"
		if tlsVal == string(spec.TLSOwn) {
			svcSet = app
		}
		if svcSet != set {
			continue
		}
		why := whyFn(rolloutTarget{
			app: app, serial: svc.Label(domain.LabelCertificateSerial), pinned: pinned,
			hosts: strings.Split(svc.Label(domain.LabelServedHosts), ","),
		})
		if why == "" {
			continue
		}
		dedupeKey := envID + "|" + app + "|" + swarm.CanonicalSerial(targetSerial)
		m.mu.Lock()
		if m.dedupe == nil {
			m.dedupe = map[string]time.Time{}
		}
		if last, exists := m.dedupe[dedupeKey]; exists && now.Sub(last) < DedupeWindow {
			m.mu.Unlock()
			continue
		}
		m.dedupe[dedupeKey] = now
		m.mu.Unlock()

		if err := m.QueueRedeploy(ctx, app, envName, why); err != nil {
			m.log().Warn("certificate rollout redeploy failed", "application", app, "environment", envName, "error", err)
		}
	}
}

// liveServices lists the live services; false means the runtime could not say. Without a driver
// there are none.
func (m *Manager) liveServices(ctx context.Context) ([]domain.LabelledService, bool) {
	if m.Driver == nil {
		return nil, true
	}
	return m.Driver.LabelledServices(ctx)
}

func heldSerial(live []domain.LabelledService, serviceName string) string {
	for _, s := range live {
		if s.Service == serviceName {
			return s.Label(domain.LabelCertificateSerial)
		}
	}
	return ""
}

func anyHasCertificate(live []domain.LabelledService) bool {
	return slices.ContainsFunc(live, func(s domain.LabelledService) bool {
		return strings.TrimSpace(s.Label(domain.LabelCertificateSerial)) != ""
	})
}

func certBinding(c peers.PublicCert) swarm.ResourceBinding {
	return swarm.ResourceBinding{
		Name:    domain.CertificateResource,
		Values:  map[string]string{"SERIAL": c.Serial},
		CertPEM: c.Chain,
		CertKey: c.Key,
	}
}
