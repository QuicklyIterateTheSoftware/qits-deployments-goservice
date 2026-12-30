package swarm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// Apply has nodes-control make the service that s describes, or give it that version.
// Returns ApplyHandedOff when that is this process's own service. An error's text is kept
// on the deployment row and published, so it carries none of the service's secrets.
func (d *Driver) Apply(ctx context.Context, s ServiceSpec) (ApplyOutcome, error) {
	home, fresh, err := d.homeFor(ctx, s)
	var outcome ApplyOutcome
	if err == nil {
		outcome, err = d.applyNodes(ctx, s, home, fresh)
	}
	if err != nil {
		if s.PutsBack && errors.Is(err, ErrNotKnown) && (fresh || home.State == homes.Docker || home.State == "") {
			// Nothing serves meanwhile, and nobody deploys it again. When its definition could be made, it is kept already.
			if _, kept := d.Nodes.replacing.Load(s.ServiceName); !kept {
				d.Nodes.replacing.Store(s.ServiceName, replacement{spec: s, undefined: true})
			}
		}
		err = d.redactedError(s, err)
	}
	return outcome, err
}

type certSecretPair struct {
	CertSecret string
	KeySecret  string
}

// certificateSecretsOf names the swarm secrets s's certificate is handed in, without creating them:
// the binding they hold and its serial. No binding names none.
func certificateSecretsOf(s ServiceSpec) (certSecretPair, *ResourceBinding, string) {
	if !s.Access.ServesTLS() {
		return certSecretPair{}, nil, ""
	}
	var certRes *ResourceBinding
	for i := range s.Resources {
		if s.Resources[i].Name == domain.CertificateResource && s.Resources[i].CertPEM != "" && s.Resources[i].CertKey != "" {
			certRes = &s.Resources[i]
			break
		}
	}
	if certRes == nil {
		return certSecretPair{}, nil, ""
	}
	serial := certRes.Values["SERIAL"]
	if serial == "" {
		serial = s.CertificateSerial
	}
	canonical := CanonicalSerial(serial)
	if canonical == "" {
		sum := sha256.Sum256([]byte(certRes.CertPEM + "\n" + certRes.CertKey))
		canonical = hex.EncodeToString(sum[:8])
	}
	return certSecretsOfSerial(canonical), certRes, serial
}

func certSecretsOfSerial(canonical string) certSecretPair {
	if len(canonical) > 40 {
		canonical = canonical[:40]
	}
	return certSecretPair{CertSecret: "qits-tls-" + canonical + "-crt", KeySecret: "qits-tls-" + canonical + "-key"}
}

// privateVolumeSource names the docker volume a private volume mounts: the one
// resolvePrivateVolumes chose for its target, else "<ApplicationName>-<name>".
func privateVolumeSource(s ServiceSpec, v spec.VolumeSpec, sources map[string]string) string {
	if src := sources[v.Target]; src != "" {
		return src
	}
	return ownPrivateVolume(s.ApplicationName, v)
}

func (d *Driver) policyOf(s ServiceSpec) updatePolicy {
	order := s.UpdateOrder
	if order == "" {
		order = spec.UpdateOrderStartFirst
	}
	monitor := d.Cfg.UpdateMonitor
	if isResolverApp(s.ApplicationName, s.Access.DNSResolver, d.Cfg.ResolverApplications) && monitor < d.Cfg.HealthStartPeriod {
		monitor = d.Cfg.HealthStartPeriod
	}
	grace := s.StopGracePeriod
	if grace <= 0 {
		grace = spec.DefaultStopGracePeriod
	}
	return updatePolicy{order: order, monitor: monitor, grace: grace}
}

func (d *Driver) buildHealthCmd(s ServiceSpec, hasCert bool) string {
	if s.HealthCmd != "" {
		return s.HealthCmd
	}
	hp := s.HealthPath
	if hp == "" {
		hp = "/q/health/ready"
	}
	plain := "curl -fsS http://localhost:8080" + hp
	tlsDisabled := strings.EqualFold(s.ExtraEnv["QITS_INGRESS_TLS_ENABLED"], "false")
	probesTLS := s.Access.ServesTLS() && hasCert && len(s.Access.ServedHosts) > 0 && !tlsDisabled
	if !probesTLS {
		return plain + " || exit 1"
	}
	host := s.Access.ServedHosts[0]
	if strings.HasPrefix(host, "*.") {
		return plain + " || exit 1" // no name to ask for: which hosts there are is in the service's table
	}
	port := 443
	for _, p := range s.Publishes {
		if p.Published == "443" && (p.Protocol == "" || p.Protocol == "tcp") {
			port = p.Target
			break
		}
	}
	authority := host
	if port != 443 {
		authority = fmt.Sprintf("%s:%d", host, port)
	}
	resolve := fmt.Sprintf(" --resolve %s:%d:127.0.0.1 https://%s", host, port, authority)
	if s.Access.PublicName {
		return plain + " && curl -sSk -o /dev/null --max-time 5" + resolve + "/ || exit 1"
	}
	return plain + " && curl -fsSk --max-time 5" + resolve + hp + " || exit 1"
}

func bookkeepingLabels(s ServiceSpec) []string {
	var out []string
	if s.EnvironmentID != "" {
		out = append(out, domain.LabelEnvironment+"="+s.EnvironmentID)
	}
	out = append(out,
		domain.LabelApplication+"="+s.ApplicationID,
		domain.LabelDeployment+"="+s.DeploymentID,
		domain.LabelAvailableOnEnv+"="+strconv.FormatBool(s.AvailableOnEnv),
		domain.LabelAppName+"="+s.ApplicationName,
	)
	return out
}

// serviceOnlyLabels are the labels that the service has and its tasks have not.
func serviceOnlyLabels(s ServiceSpec) (add []string) {
	exp := s.Exposure
	if exp == "" {
		exp = spec.ExposurePublic
	}
	add = append(add, domain.LabelExposure+"="+string(exp))
	if exp != spec.ExposureIsolated && s.PlacementNetwork != "" {
		add = append(add, domain.LabelPlacement+"="+s.PlacementNetwork)
	}
	port := s.Routing.UpstreamPort
	if port <= 0 {
		port = domain.DefaultUpstreamPort
	}
	add = append(add,
		domain.LabelHosts+"="+strings.Join(s.Routing.Hosts, ","),
		domain.LabelRoutes+"="+strings.Join(s.Routing.Routes, ","),
		domain.LabelUpstreamPort+"="+strconv.Itoa(port),
	)
	if s.Routing.ApiDocs != "" {
		add = append(add, domain.LabelApiDocs+"="+s.Routing.ApiDocs)
	}
	if len(s.Routing.Navigation) > 0 {
		add = append(add, domain.LabelNavigation+"="+formatNavigationLabel(s.Routing.Navigation))
	}
	if s.Access.Ingress == spec.IngressDirect {
		add = append(add, domain.LabelIngress+"=direct")
	}
	if s.Access.ServesTLS() {
		add = append(add, domain.LabelTLS+"="+string(s.Access.TLS))
		if s.Access.CertificateReload != "" {
			add = append(add, domain.LabelCertificateReload+"="+string(s.Access.CertificateReload))
		}
		if len(s.Access.ServedHosts) > 0 {
			add = append(add, domain.LabelServedHosts+"="+strings.Join(s.Access.ServedHosts, ","))
		}
		if s.CertificateSerial != "" {
			add = append(add, domain.LabelCertificateSerial+"="+s.CertificateSerial)
		}
	}
	if s.Access.PublicName {
		add = append(add, domain.LabelPublicName+"=true")
		if s.PublicClaimDigest != "" {
			add = append(add, domain.LabelPublicClaims+"="+s.PublicClaimDigest)
		}
		if s.TrustAnchorsDigest != "" {
			add = append(add, domain.LabelTrustAnchors+"="+s.TrustAnchorsDigest)
		}
	}
	if s.Access.PublicIngress {
		add = append(add, domain.LabelPublicIngress+"=true")
		if s.CertificateTemporary {
			add = append(add, domain.LabelCertificateTemporary+"=true")
		}
		if s.TrustAnchorsDigest != "" {
			add = append(add, domain.LabelTrustAnchors+"="+s.TrustAnchorsDigest)
		}
	}
	if s.Access.TakesHostFrom != "" {
		add = append(add, domain.LabelTakesHostFrom+"="+s.Access.TakesHostFrom)
	}
	return add
}

// StagedEnvVars renders the deployer-owned environment variables for a service spec
// without extras, used by GET /deployments/api/settings/preview/{app}/{env}.
func (d *Driver) StagedEnvVars(s ServiceSpec, hasCert bool) []string {
	return d.deployerEnvVars(s, hasCert)
}

func (d *Driver) deployerEnvVars(s ServiceSpec, hasCert bool) []string {
	var out []string
	if s.EnvironmentName != "" {
		out = append(out, domain.EnvEnvironment+"="+s.EnvironmentName)
	}
	out = append(out, domain.EnvApplication+"="+s.ApplicationName)
	if s.Variant != "" {
		out = append(out, domain.EnvVariant+"="+s.Variant)
	}
	if d.Cfg.PlatformDomain != "" {
		out = append(out, domain.EnvDomain+"="+d.Cfg.PlatformDomain)
	}
	if s.TrustAnchorsPEM != "" {
		out = append(out, domain.EnvTrustAnchors+"="+s.TrustAnchorsPEM)
	}
	if s.Access.PublicName && s.PublicClaimTableJSON != "" {
		out = append(out, domain.EnvPublicClaimTable+"="+s.PublicClaimTableJSON)
	}
	if s.PublicEndpointHost != "" {
		out = append(out, domain.EnvPublicEndpointHost+"="+s.PublicEndpointHost,
			domain.EnvPublicEndpointPort+"="+strconv.Itoa(s.PublicEndpointPort))
	}
	envAttr := s.EnvironmentName
	if envAttr == "" {
		envAttr = "platform"
	}
	otelAttrs := fmt.Sprintf("service.version=%s,deployment.environment.name=%s,service.instance.id=%s",
		s.CommitSha, envAttr, s.ServiceName)
	// The value is percent-encoded, as the OTel list's values are, so a comma or an equals sign
	// cannot add an attribute; a uuid passes unchanged.
	if repo := strings.TrimSpace(s.RepositoryID); repo != "" {
		otelAttrs += ",qits.repository.id=" + strings.ReplaceAll(url.QueryEscape(repo), "+", "%20")
	}
	out = append(out,
		"OTEL_RESOURCE_ATTRIBUTES="+otelAttrs,
		"QUARKUS_OTEL_RESOURCE_ATTRIBUTES="+otelAttrs,
		"OTEL_SERVICE_NAME="+s.ApplicationName,
		"QUARKUS_OTEL_SERVICE_NAME="+s.ApplicationName,
	)
	if s.ApplicationName == "qits-oci-postgresql-private" && d.Cfg.PostgresAdminPass != "" {
		out = append(out, domain.EnvServerPassword+"="+d.Cfg.PostgresAdminPass)
	}
	if s.Access.ServesTLS() && hasCert {
		out = append(out,
			domain.EnvTLSCertFile+"=/run/secrets/qits-tls.crt",
			domain.EnvTLSKeyFile+"=/run/secrets/qits-tls.key",
		)
	}
	if s.Access.ServesTLS() && len(s.Access.ServedHosts) > 0 {
		out = append(out, domain.EnvServedHosts+"="+strings.Join(s.Access.ServedHosts, ","))
	}
	for _, rb := range s.Resources {
		upper := strings.ToUpper(strings.ReplaceAll(rb.Name, "-", "_"))
		for _, k := range sortedKeys(rb.Values) {
			if rb.Name == domain.CertificateResource && (k == "PEM" || k == "KEY") {
				continue
			}
			out = append(out, fmt.Sprintf("%s%s_%s=%s", domain.EnvResourcePrefix, upper, k, rb.Values[k]))
		}
	}
	return out
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// networkAliases is what the placement network attachment declares: the spec's aliases, then
// the renamed_from predecessor's wire alias, so a dialer still holding the old address reaches
// the successor once the predecessor's service is gone.
func networkAliases(s ServiceSpec) []string {
	out := slices.Clone(s.Aliases)
	if pred := renamedPredecessor(s); pred != "" && s.EnvironmentName != "" {
		if old := domain.WireAlias(s.EnvironmentName, pred); !slices.Contains(out, old) {
			out = append(out, old)
		}
	}
	return out
}

// neededAliases are those that the service target has to have: without one it is created again. Its own
// name is none of them, as Swarm answers to that without an alias.
func neededAliases(s ServiceSpec, target string) []string {
	var wanted []string
	for _, a := range s.Aliases {
		if a != s.ServiceName && a != target {
			wanted = append(wanted, a)
		}
	}
	if pred := renamedPredecessor(s); pred != "" && s.TakesOverPredecessor && s.EnvironmentName != "" {
		wanted = append(wanted, domain.WireAlias(s.EnvironmentName, pred))
	}
	return wanted
}
