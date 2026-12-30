// Package certs manages wildcard and per-app own TLS certificate delivery and rollout
// matching qits-deployments-service's PublicCertificates and CertificateRollout.
package certs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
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
	Pool                      *db.Pool
	Client                    *peers.CertificatesClient
	Driver                    *swarm.Driver
	PlatformDomain            string
	CertificatesApp           string // default "qits-certificates-goservice"
	QueueRedeploy             func(ctx context.Context, app, envName, why string) error
	OnPublicIngressCertIssued func(ctx context.Context)
	Log                       *slog.Logger

	mu sync.Mutex
	// owedDrops are the applications whose own certificate is still to be deleted: the next
	// successful deployment of each tries again. Memory only. A set a restart forgets costs
	// qits-certificates renewals and grants nothing.
	owedDrops map[string]bool

	// rolloutMu holds the rest. unplaced are the certificates whose services could not be listed yet.
	rolloutMu sync.Mutex
	unplaced  []certRollout
	owed      map[string]owedRollout // by rolloutTarget.key
	dedupe    map[string]time.Time   // when a redeploy was queued, by key and serial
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

// ServedHosts are the names a service with hostLabel serves in envName: the one qits-dns gives it
// under its project, or none without a host label.
func (m *Manager) ServedHosts(project domain.Project, envName, hostLabel string) []string {
	if host := project.Host(envName, hostLabel, m.PlatformDomain); host != "" {
		return []string{host}
	}
	return nil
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
			return nil, "", fmt.Errorf("[certificate unavailable: %w]", err)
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
	if err == nil {
		err = domain.NotReached(errors.New("no public certificate held yet"))
	}
	// Going on without a certificate takes a live service's away, so it needs an answer that there
	// is none to lose. Services that cannot be listed are no such answer, for qits-certificates
	// either (Java deployed that one without a certificate).
	live, dark, listed := m.liveServices(ctx)
	if appName == m.certsApp() {
		listed = listed && !slices.ContainsFunc(dark, func(u domain.UnknownService) bool { return u.Service == serviceName })
	} else if !anyHasCertificate(live) {
		listed = listed && len(dark) == 0
	}
	if !listed {
		return nil, "", domain.NotReached(fmt.Errorf("[certificate unavailable: %w; the live services could not be listed, so whether one holds a certificate is unknown; nothing was changed, the running service keeps its certificate]", err))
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
	return nil, "", fmt.Errorf("[certificate unavailable: %w]", err)
}

// ForRename is ForDeploy for one side of a rename that has stopped the predecessor for the successor. When either is
// qits-certificates, nobody may be left to ask, so both are treated as that one: it starts without a certificate.
func (m *Manager) ForRename(ctx context.Context, appName, otherName, serviceName string, tlsMode spec.TLSMode, servedHosts []string) (*swarm.ResourceBinding, string, error) {
	if own := m.certsApp(); tlsMode != spec.TLSNone && (appName == own || otherName == own) {
		appName, tlsMode = own, spec.TLSWildcard
	}
	return m.ForDeploy(ctx, appName, serviceName, tlsMode, servedHosts)
}

// MayComeLater reports whether an own certificate that ForDeploy did not get may be given soon.
// qits-certificates answers 400 for a project it has not heard of yet.
func MayComeLater(err error) bool {
	if errors.Is(err, errKeepsTrusted) {
		return true
	}
	var answer *peers.OwnCertificateError
	if errors.As(err, &answer) {
		return answer.Status == http.StatusBadRequest || answer.Status >= 500
	}
	var unreached *url.Error
	return errors.As(err, &unreached)
}

var errKeepsTrusted = errors.New("the running service keeps its certificate")

// KeepTrusted is why offered must not be deployed as the certificate of the public ingress app, or
// nil: it is temporary, and the ingress runs with one that is not known to be. Nobody outside trusts a
// temporary one, and no service could register its paths. While the services are not known, what
// the ingress runs with is not known either. The first deployment may start with a temporary one.
func (m *Manager) KeepTrusted(ctx context.Context, envID, app, service string, offered *swarm.ResourceBinding) error {
	if offered == nil || !offered.Temporary {
		return nil
	}
	const only = "[certificate unavailable: qits-certificates has only a temporary certificate for %s until Let's Encrypt has issued one, and nobody outside the platform trusts it; "
	live, dark, listed := m.liveServices(ctx)
	if !listed || slices.ContainsFunc(dark, func(u domain.UnknownService) bool { return u.Service == service || u.MayBeOf(envID, app, service) }) {
		return fmt.Errorf(only+"the live services could not be listed, so whether a trusted one would be replaced is not known; %w, nothing was changed]", app, errKeepsTrusted)
	}
	for _, s := range live {
		own := s.Service == service || s.Label(domain.LabelEnvironment) == envID && s.Label(domain.LabelAppName) == app
		if own && runsTrusted(s) && !sameSerial(s.Label(domain.LabelCertificateSerial), offered.Values["SERIAL"]) {
			return fmt.Errorf(only+"%w, which is trusted, and nothing was changed]", app, errKeepsTrusted)
		}
	}
	return nil
}

// runsTrusted reports whether s holds a certificate that is not known to be temporary. Only the public
// ingress is marked when it is.
func runsTrusted(s domain.LabelledService) bool {
	return strings.TrimSpace(s.Label(domain.LabelCertificateSerial)) != "" && s.Label(domain.LabelCertificateTemporary) != "true"
}

// WillHold reports whether a deployment with tlsMode is given a certificate, without asking for one:
// it is, or it fails, unless it is tls: wildcard while no live service holds a certificate yet.
func (m *Manager) WillHold(ctx context.Context, tlsMode spec.TLSMode) bool {
	if tlsMode != spec.TLSWildcard {
		return tlsMode == spec.TLSOwn
	}
	live, dark, listed := m.liveServices(ctx)
	return !listed || anyHasCertificate(live) || len(dark) > 0
}

// HoldsOwn reports whether the live service carries tls=own. False when it does not exist or the
// services cannot be listed, or its swarm is silent.
func (m *Manager) HoldsOwn(ctx context.Context, service string) bool {
	live, _, _ := m.liveServices(ctx)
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
// tls: own. While the services cannot be listed, or one of appName is in a silent swarm, that is unknown, so the drop is
// only owed.
func (m *Manager) Release(ctx context.Context, appName, exceptService string) {
	if m.Client == nil {
		return
	}
	live, dark, listed := m.liveServices(ctx)
	if !listed || slices.ContainsFunc(dark, func(u domain.UnknownService) bool {
		_, app, known := strings.Cut(u.Application, ":")
		return u.Service != exceptService && (!known || app == appName)
	}) {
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
	Temporary      bool     `json:"temporary"`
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
	if set == spec.PublicIngressApplication && !ev.Temporary && m.OnPublicIngressCertIssued != nil {
		m.OnPublicIngressCertIssued(ctx)
	}
	// The names of the certificate this one replaces.
	previous := slices.DeleteFunc(slices.Clone(ev.Names), func(n string) bool { return slices.Contains(ev.AddedNames, n) })
	previous = append(previous, ev.RemovedNames...)
	m.rolloutTargets(ctx, set, ev.Serial, func(t rolloutTarget) string {
		if sameSerial(ev.Serial, t.serial) || ev.Temporary && t.keepsTrusted {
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
	if set == spec.PublicIngressApplication && m.OnPublicIngressCertIssued != nil {
		m.OnPublicIngressCertIssued(ctx)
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
	service string // its name in the swarm; one application may have two for a while
	key     string // its environment and application
	app     string
	envID   string
	env     string
	set     string   // the certificate set it uses
	serial  string   // the certificate it holds, "" for none
	hosts   []string // the names it serves
	pinned  bool     // it has a tls label: only a new task sees a new certificate
	// keepsTrusted is the public ingress with a trusted certificate: no temporary one replaces it.
	keepsTrusted bool
}

// certRollout is one certificate to be rolled out to the services of set that why names a reason for.
type certRollout struct {
	set, serial string
	why         func(rolloutTarget) string
	at          time.Time
	placed      map[string]bool // the services, by name, that it was decided for
}

// owedRollout is the redeploy one service is owed for a certificate. It is settled once the service
// has no reason for it any more, a deployment made after the certificate is ACTIVE, or the redeploy
// reached the service, whatever came of it there: a service is never put through the same failing
// update again. Memory only, as the owed egress secrets are.
type owedRollout struct {
	certRollout
	failed   int       // tries in a row that could not be queued
	queued   int       // redeploys queued
	queuedAt time.Time // the last of them
	next     time.Time // no try before this
}

// rolloutTargets redeploys the live services of set for which whyFn gives a reason.
func (m *Manager) rolloutTargets(ctx context.Context, set, targetSerial string, whyFn func(rolloutTarget) string) {
	if m.Driver == nil || m.QueueRedeploy == nil {
		return
	}
	m.rolloutMu.Lock()
	defer m.rolloutMu.Unlock()
	m.unplaced = append(m.unplaced, certRollout{set: set, serial: swarm.CanonicalSerial(targetSerial), why: whyFn, at: storedNow(), placed: map[string]bool{}})
	m.settleRollouts(ctx, false)
}

// RetryRollouts tries the redeploys still owed for a certificate again. It runs on the deploy
// worker, so a redeploy queued before has its row by now unless it could not be recorded.
func (m *Manager) RetryRollouts(ctx context.Context) {
	if m.Driver == nil || m.QueueRedeploy == nil {
		return
	}
	m.rolloutMu.Lock()
	defer m.rolloutMu.Unlock()
	if len(m.unplaced) > 0 || len(m.owed) > 0 {
		m.settleRollouts(ctx, true)
	}
}

// settleRollouts owes the new certificates to the services they concern and queues what is due.
func (m *Manager) settleRollouts(ctx context.Context, onWorker bool) {
	targets, dark, err := m.targets(ctx)
	if err != nil {
		m.log().Warn("the services to roll a certificate out to could not be read; the next tick tries again", "error", err)
		return
	}
	if m.owed == nil {
		m.owed, m.dedupe = map[string]owedRollout{}, map[string]time.Time{}
	}
	for _, c := range m.unplaced {
		for _, t := range targets {
			if c.placed[t.service] {
				continue
			}
			c.placed[t.service] = true
			if t.set != c.set || c.why(t) == "" || m.owed[t.key].serial == c.serial {
				continue
			}
			if last, ok := m.dedupe[t.key+"|"+c.serial]; ok && time.Since(last) < DedupeWindow {
				continue
			}
			m.owed[t.key] = owedRollout{certRollout: c}
		}
	}
	// A certificate waits for the services of a silent swarm, and is not decided a second time for the others.
	m.unplaced = slices.DeleteFunc(m.unplaced, func(c certRollout) bool {
		return !slices.ContainsFunc(dark, func(u domain.UnknownService) bool { return !c.placed[u.Service] })
	})

	left := map[string]owedRollout{}
	for _, u := range dark { // what one is owed stays so
		key := strings.Replace(u.Application, ":", "|", 1)
		if o, ok := m.owed[key]; ok {
			left[key] = o
			delete(m.owed, key)
		}
	}
	for _, t := range targets {
		o, ok := m.owed[t.key]
		if !ok || o.set != t.set || o.why(t) == "" {
			continue // another service of the application may be the one that it is owed for
		}
		delete(m.owed, t.key)
		// Off the worker, a queued redeploy without a row may only be waiting for its turn.
		if o.queued == 0 || onWorker {
			o, ok = m.settleRollout(ctx, t, o)
		}
		if ok {
			left[t.key] = o
		}
	}
	// A service that is gone or takes no certificate any more is owed none: its next deployment
	// fetches the current one.
	m.owed = left
}

// settleRollout queues the redeploy t is owed if it is due, and reports whether it is still owed.
func (m *Manager) settleRollout(ctx context.Context, t rolloutTarget, o owedRollout) (owedRollout, bool) {
	why := o.why(t)
	rows, err := store.New(m.Pool).ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
		ApplicationName: t.app, EnvironmentID: &t.envID,
	})
	if err != nil {
		return o, true
	}
	busy, reached := false, ""
	for _, d := range rows {
		switch {
		case d.Status == "QUEUED" || d.Status == "STARTING":
			busy = true
		case d.Status == "ACTIVE" && !d.CreatedAt.Before(o.at):
			return o, false
		case o.queued > 0 && !d.CreatedAt.Before(o.queuedAt) && d.ContainerName != nil && *d.ContainerName != "":
			reached = d.ID
		}
	}
	if busy {
		return o, true // it decides what runs
	}
	if reached != "" {
		m.log().Warn("the redeploy for a certificate did not succeed and is not repeated", "application", t.app, "environment", t.env, "deployment", reached, "why", why)
		return o, false
	}
	now := storedNow()
	if now.Before(o.next) {
		return o, true
	}
	if err := m.QueueRedeploy(ctx, t.app, t.env, why); err != nil {
		// The first retry is the next event or tick, the further ones are spaced out.
		o.next = now
		if o.failed > 0 {
			o.next = now.Add(domain.RedeployBackoff(time.Minute, o.failed-1))
		}
		o.failed++
		m.log().Warn("the redeploy for a certificate could not be queued; it stays owed", "application", t.app, "environment", t.env, "try", o.failed, "next", o.next, "error", err)
		return o, true
	}
	m.dedupe[t.key+"|"+o.serial] = now
	o.queuedAt, o.next = now, now.Add(domain.RedeployBackoff(domain.RefusedRedeployRetry, o.queued))
	o.failed, o.queued = 0, o.queued+1
	return o, true
}

// targets lists the live services that take a new certificate by a redeploy. dark are the services in a silent swarm,
// any of which may be one.
func (m *Manager) targets(ctx context.Context) (out []rolloutTarget, dark []domain.UnknownService, _ error) {
	svcs, dark, ok := m.Driver.ServicesInReach(ctx)
	if !ok {
		return nil, nil, errors.New("the live services could not be listed")
	}
	envs, err := store.New(m.Pool).ListEnvironments(ctx)
	if err != nil {
		return nil, nil, err
	}
	envByID := make(map[string]string, len(envs))
	for _, e := range envs {
		envByID[e.ID] = e.Name
	}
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
		set := "wildcard"
		if tlsVal == string(spec.TLSOwn) {
			set = app
		}
		out = append(out, rolloutTarget{
			service: svc.Service, key: envID + "|" + app, app: app, envID: envID, env: envName, set: set,
			serial: svc.Label(domain.LabelCertificateSerial), pinned: pinned,
			hosts:        strings.Split(svc.Label(domain.LabelServedHosts), ","),
			keepsTrusted: svc.Label(domain.LabelPublicIngress) == "true" && runsTrusted(svc),
		})
	}
	return out, dark, nil
}

// storedNow is the time as the database keeps it, to compare with a row's.
func storedNow() time.Time { return time.Now().UTC().Truncate(time.Microsecond) }

// liveServices lists the live services, and apart from them those in a silent swarm; false means the runtime could not
// say. Without a driver there are none.
func (m *Manager) liveServices(ctx context.Context) (live []domain.LabelledService, dark []domain.UnknownService, _ bool) {
	if m.Driver == nil {
		return nil, nil, true
	}
	return m.Driver.ServicesInReach(ctx)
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

		Temporary: c.Temporary,
	}
}
