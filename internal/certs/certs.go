// Package certs manages wildcard and per-app own TLS certificate delivery and rollout
// matching qits-deployments-service's PublicCertificates and CertificateRollout.
package certs

import (
	"context"
	"fmt"
	"log/slog"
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
	Pool             *db.Pool
	Client           *peers.CertificatesClient
	Driver           *swarm.Driver
	PlatformDomain   string
	CertificatesApp  string // default "qits-certificates-goservice"
	QueueRedeploy    func(ctx context.Context, app, envName, why string) error
	Log              *slog.Logger

	mu        sync.Mutex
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
		b := certBinding(cert)
		return &b, cert.Serial, nil
	}

	// tls: wildcard
	cert, avail, err := m.Client.FetchWildcard(ctx)
	if err == nil && avail {
		b := certBinding(cert)
		return &b, cert.Serial, nil
	}
	if appName == m.certsApp() {
		if serial := m.heldSerial(ctx, serviceName); serial != "" {
			return &swarm.ResourceBinding{Name: domain.CertificateResource, Values: map[string]string{"SERIAL": serial}}, serial, nil
		}
		return nil, "", nil
	}
	// Cold boot allowance: if NO live service holds a certificate serial yet, allow deploy without cert.
	if !m.anyServiceHasCertificate(ctx) {
		m.log().Warn("wildcard certificate unavailable on cold boot; deploying without cert", "application", appName)
		return nil, "", nil
	}
	reason := "no public certificate held yet"
	if err != nil {
		reason = err.Error()
	}
	return nil, "", fmt.Errorf("[certificate unavailable: %s]", reason)
}

// Release deletes an app's own certificate unless another live service of appName still uses tls: own.
func (m *Manager) Release(ctx context.Context, appName, exceptService string) {
	if m.Client == nil {
		return
	}
	if m.Driver != nil {
		if svcs, ok := m.Driver.LabelledServices(ctx); ok {
			for _, s := range svcs {
				if s.Service != exceptService && s.Label(domain.LabelAppName) == appName && s.Label(domain.LabelTLS) == string(spec.TLSOwn) {
					return
				}
			}
		}
	}
	if err := m.Client.DeleteOwn(ctx, appName); err != nil {
		m.mu.Lock()
		if m.owedDrops == nil {
			m.owedDrops = map[string]bool{}
		}
		m.owedDrops[appName] = true
		m.mu.Unlock()
		m.log().Warn("failed deleting own certificate; will retry", "application", appName, "error", err)
	}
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

// OnIssued handles CertificateIssued events (redeploying restart/pinned services).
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
	m.rolloutTargets(ctx, set, ev.Serial, func(targetSerial, app string, pinned bool) string {
		if swarm.CanonicalSerial(ev.Serial) == swarm.CanonicalSerial(targetSerial) {
			return ""
		}
		if pinned {
			return fmt.Sprintf("The certificate %s is new and %s holds one generation", ev.Serial, app)
		}
		return fmt.Sprintf("The certificate %s was issued", ev.Serial)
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
	m.rolloutTargets(ctx, set, ev.CurrentSerial, func(targetSerial, _ string, _ bool) string {
		if swarm.CanonicalSerial(ev.Serial) != swarm.CanonicalSerial(targetSerial) {
			return ""
		}
		return fmt.Sprintf("The certificate %s expires; %s is current", ev.Serial, ev.CurrentSerial)
	})
}

func (m *Manager) rolloutTargets(ctx context.Context, set, targetSerial string, whyFn func(heldSerial, app string, pinned bool) string) {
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
		why := whyFn(svc.Label(domain.LabelCertificateSerial), app, pinned)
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

func (m *Manager) heldSerial(ctx context.Context, serviceName string) string {
	if m.Driver == nil {
		return ""
	}
	svcs, ok := m.Driver.LabelledServices(ctx)
	if !ok {
		return ""
	}
	for _, s := range svcs {
		if s.Service == serviceName {
			return s.Label(domain.LabelCertificateSerial)
		}
	}
	return ""
}

func (m *Manager) anyServiceHasCertificate(ctx context.Context) bool {
	if m.Driver == nil {
		return false
	}
	svcs, ok := m.Driver.LabelledServices(ctx)
	if !ok {
		return false
	}
	for _, s := range svcs {
		if strings.TrimSpace(s.Label(domain.LabelCertificateSerial)) != "" {
			return true
		}
	}
	return false
}

func certBinding(c peers.PublicCert) swarm.ResourceBinding {
	return swarm.ResourceBinding{
		Name:    domain.CertificateResource,
		Values:  map[string]string{"SERIAL": c.Serial},
		CertPEM: c.Chain,
		CertKey: c.Key,
	}
}
