// Package spec implements the strict line-based .config/qits/deployments.yml parser matching
// qits-deployments-service's DeploymentSpecParser byte-for-byte.
package spec

import (
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

// Enums matching DeploymentSpecParser.
type (
	UpdateOrder       string
	PublishMode       string
	Exposure          string
	Ingress           string
	TLSMode           string
	CertificateReload string
	ResourceType      string
	VolumeScope       string
)

const (
	UpdateOrderStartFirst UpdateOrder = "start-first"
	UpdateOrderStopFirst  UpdateOrder = "stop-first"

	PublishModeHost    PublishMode = "host"
	PublishModeIngress PublishMode = "ingress"

	ExposurePublic   Exposure = "public"
	ExposurePrivate  Exposure = "private"
	ExposureIsolated Exposure = "isolated"

	IngressUnset  Ingress = ""
	IngressDirect Ingress = "direct"

	TLSNone     TLSMode = ""
	TLSWildcard TLSMode = "wildcard"
	TLSOwn      TLSMode = "own"

	CertReloadUnset   CertificateReload = ""
	CertReloadRestart CertificateReload = "restart"
	CertReloadMemory  CertificateReload = "memory"

	ResourcePostgres        ResourceType = "postgresql"
	ResourcePostgresMonitor ResourceType = "postgresql-monitor"
	ResourceIdpClient       ResourceType = "idp-client"

	VolumePrivate VolumeScope = "private"
	VolumeShared  VolumeScope = "shared"

	DefaultUpstreamPort    = 8080
	DefaultReplicas        = 1
	MaxReplicas            = 5
	DefaultStopGracePeriod = 30 * time.Second
	MaxStopGracePeriod     = time.Hour
	MinMemoryBytes         = 6 * 1024 * 1024
)

var (
	mountTargetPattern = regexp.MustCompile(`^(?:/[A-Za-z0-9._-]+)+$`)
	privateVolPattern  = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,30}[a-z0-9])?$`)
	variantPattern     = regexp.MustCompile(`^[a-z][a-z0-9-]{0,30}$`)
	routePattern       = regexp.MustCompile(`^/(?:[a-z0-9]+(?:-[a-z0-9]+)*)?(?:/[a-z0-9]+(?:-[a-z0-9]+)*)*$`)
	apiDocsPattern     = regexp.MustCompile(`^/(?:[a-z0-9]+(?:-[a-z0-9]+)*)(?:/[a-z0-9]+(?:-[a-z0-9]+)*)*$`)
	hostLabelPattern   = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)
	subpathPattern     = regexp.MustCompile(`^[a-z0-9]+(?:-[a-z0-9]+)*(?:/[a-z0-9]+(?:-[a-z0-9]+)*)*$`)
	capPattern         = regexp.MustCompile(`^[A-Z][A-Z_]*$`)
	memoryPattern      = regexp.MustCompile(`^([1-9][0-9]{0,15})([bkmgBKMG]?)$`)
	ipv4Pattern        = regexp.MustCompile(`^\d{1,3}(\.\d{1,3}){3}$`)
	// One whole number per unit, units descending and each at most once.
	stopGracePattern     = regexp.MustCompile(`^(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?(?:(\d+)ms)?$`)
	rollbackFloorPattern = regexp.MustCompile(`^[0-9]{1,18}(?:\.[0-9]{1,18})+$`)

	allowedSharedVolumes = map[string]bool{
		"qits_shared_dot_claude":      true,
		"qits_shared_m2":              true,
		"qits_shared_pnpm":            true,
		"qits-edge-letsencrypt":       true,
		"qits-edge-private-wireguard": true,
	}
	ownedSharedVolumes = map[string]string{
		"qits-edge-letsencrypt":       "qits-edge",
		"qits-edge-private-wireguard": "qits-edge",
	}
	readerBoundSharedVolumes = map[string]map[string]bool{
		"qits-edge-private-wireguard": {"qits-gateway": true},
	}
	allowedCaps = map[string]bool{
		"NET_ADMIN": true,
	}
	allowedSysctls = map[string]bool{
		"net.ipv4.ip_forward=0":          true,
		"net.ipv4.conf.all.forwarding=0": true,
		"net.ipv6.conf.all.forwarding=0": true,
	}
	allowedNavSlots = map[string]bool{
		"services.details":  true,
		"daemons.details":   true,
		"libs.details":      true,
		"apps.details":      true,
		"frontends.details": true,
		"cli.details":       true,
		"images.details":    true,
		"project.detail":    true,
		"platform":          true,
		"system":            true,
	}
)

// ResourceSpec is one entry of `resources:`.
type ResourceSpec struct {
	Type     ResourceType
	Name     string
	Database string // empty for default or idp-client/monitor
}

// VolumeSpec is one entry of `volumes:`.
type VolumeSpec struct {
	Scope    VolumeScope
	Name     string
	Target   string
	ReadOnly bool
}

// BindSpec is one entry of `binds:`.
type BindSpec struct {
	Source   string
	Target   string
	ReadOnly bool
}

// PublishSpec is one entry of `publishes:`.
type PublishSpec struct {
	Raw       string
	IP        string
	Published string // port number or "${QITS_PORT}"
	Target    int
	Protocol  string // "tcp" or "udp"
}

// PortKey returns "<published>/<protocol>".
func (p PublishSpec) PortKey() string {
	return p.Published + "/" + p.Protocol
}

// BindsAllInterfaces reports whether the publish names no address, or the one that means all.
func (p PublishSpec) BindsAllInterfaces() bool {
	return p.IP == "" || p.IP == "0.0.0.0"
}

// CheckPublishes refuses a publish that names an address. Swarm's publish has no ip field in either
// mode, so the port would be open on every interface instead (Java bindsAllInterfaces).
func CheckPublishes(publishes []PublishSpec) error {
	for _, p := range publishes {
		if !p.BindsAllInterfaces() {
			return fmt.Errorf("swarm cannot publish %s on %s: a service publish has no ip field, so this port would be on every interface", p.Published, p.IP)
		}
	}
	return nil
}

// NavigationEntry is one parsed entry of `navigation-entries:` or retired `navigation:`.
type NavigationEntry struct {
	Slot     string
	Label    string
	Position int
	Subpath  string
}

// Spec holds every parsed field of a `.config/qits/deployments[.variant].yml`.
type Spec struct {
	Declared            bool
	Application         string
	RenamedFrom         string
	DeployBranches      []string
	AvailableOnEnv      bool
	HealthPath          string
	HealthCmd           string
	Resources           []ResourceSpec
	Volumes             []VolumeSpec
	Binds               []BindSpec
	Publishes           []PublishSpec
	Aliases             []string
	UpdateOrder         UpdateOrder
	PublishMode         PublishMode
	PublishModeExplicit bool
	Exposure            Exposure
	CapAdd              []string
	Sysctls             []string
	Image               string
	Variants            []string
	StopGracePeriod     time.Duration
	Replicas            int
	Memory              string
	// ImageDefaults is parsed and checked, so a file that still declares it stays readable, and is
	// never applied: image_defaults is retired (qits-4310).
	ImageDefaults     map[string]string
	ImageDefaultOrder []string
	InheritSettings   []string
	// RetiredSettings are the settings this release no longer reads. It is not handed their stored
	// values, which the deployer deletes once no version that may be put back reads them (qits-5378).
	RetiredSettings []string
	// RetiredMounts are the paths whose volume or bind an update may take from the running service,
	// or replace with another. Without it such an update is refused.
	RetiredMounts       []string
	Routes              []string
	UpstreamPort        int
	Host                string
	BrowserHostDeclared bool
	Navigation          []NavigationEntry
	ApiDocs             string
	Ingress             Ingress
	TLS                 TLSMode
	PublicName          bool
	PublicIngress       bool
	DNSResolver         bool
	CertificateReload   CertificateReload
	TakesHostFrom       string
	RollbackFloor       string
	RollbackFloorReason string
}

// Defaults returns the undeclared default spec.
func Defaults() Spec {
	return Spec{
		Declared:        false,
		UpdateOrder:     UpdateOrderStartFirst,
		PublishMode:     PublishModeHost,
		Exposure:        ExposurePublic,
		StopGracePeriod: DefaultStopGracePeriod,
		Replicas:        DefaultReplicas,
		UpstreamPort:    DefaultUpstreamPort,
		ImageDefaults:   map[string]string{},
	}
}

// Parse parses a main deployments.yml file.
func Parse(raw, source string) (Spec, error) {
	return parseInternal(raw, source, false)
}

// ParseVariant parses a `.config/qits/deployments.<variant>.yml` file.
func ParseVariant(raw, source string) (Spec, error) {
	return parseInternal(raw, source, true)
}

func parseInternal(raw, source string, variantFile bool) (Spec, error) {
	s := Defaults()
	s.Declared = strings.TrimSpace(raw) != "" // an empty file says nothing
	seenKeys := map[string]bool{}
	seenNav := false
	seenNavEntries := false
	hasHealthPath := false
	hasHealthCmd := false
	bindTargets := map[string]bool{}
	volTargets := map[string]bool{}
	volKeys := map[string]bool{}
	resNames := map[string]bool{}
	resDbs := map[string]bool{}

	lines := splitLines(raw)
	for idx, rawLine := range lines {
		lineNo := idx + 1
		line := stripComment(rawLine)
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || trimmed == "---" {
			continue
		}
		if len(line) > 0 && unicode.IsSpace(rune(line[0])) {
			return Spec{}, fmt.Errorf("%s:%d: indented lines are not supported; deployments.yml is flat key: value", source, lineNo)
		}
		colon := strings.IndexByte(line, ':')
		if colon < 1 {
			return Spec{}, fmt.Errorf("%s:%d: expected key: value", source, lineNo)
		}
		key := strings.TrimSpace(line[:colon])
		val := unquote(strings.TrimSpace(line[colon+1:]))
		if seenKeys[key] {
			return Spec{}, fmt.Errorf("%s:%d: duplicate key `%s`", source, lineNo, key)
		}
		seenKeys[key] = true

		switch key {
		case "application":
			v, err := domain.RequireName(val, "application name")
			if err != nil {
				return Spec{}, fmt.Errorf("%s:%d: %w", source, lineNo, err)
			}
			s.Application = v

		case "renamed_from":
			v, err := domain.RequireName(val, "renamed_from application name")
			if err != nil {
				return Spec{}, fmt.Errorf("%s:%d: %w", source, lineNo, err)
			}
			s.RenamedFrom = v

		case "deployment_target":
			// Retired key: accepted unvalidated and dropped.

		case "deploy_branches":
			items, err := splitCSV(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			for _, b := range items {
				if _, err := domain.RequireBranch(b); err != nil {
					return Spec{}, fmt.Errorf("%s:%d: %w", source, lineNo, err)
				}
			}
			s.DeployBranches = items

		case "available_on_env":
			b, err := parseStrictBool(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			s.AvailableOnEnv = b

		case "health_path":
			v, err := domain.RequireHealthPath(val)
			if err != nil {
				return Spec{}, fmt.Errorf("%s:%d: %w", source, lineNo, err)
			}
			s.HealthPath = v
			hasHealthPath = true

		case "health_cmd":
			if strings.TrimSpace(val) == "" || len(val) > 512 || hasControlChar(val) {
				return Spec{}, fmt.Errorf("%s:%d: invalid health_cmd", source, lineNo)
			}
			s.HealthCmd = val
			hasHealthCmd = true

		case "resources":
			items, err := splitCSV(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			for _, item := range items {
				rs, err := parseResource(item, source, lineNo)
				if err != nil {
					return Spec{}, err
				}
				if resNames[rs.Name] {
					return Spec{}, fmt.Errorf("%s:%d: duplicate resource name `%s`", source, lineNo, rs.Name)
				}
				resNames[rs.Name] = true
				if rs.Database != "" {
					if resDbs[rs.Database] {
						return Spec{}, fmt.Errorf("%s:%d: duplicate database name `%s`", source, lineNo, rs.Database)
					}
					resDbs[rs.Database] = true
				}
				s.Resources = append(s.Resources, rs)
			}

		case "volumes":
			items, err := splitCSV(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			for _, item := range items {
				vs, err := parseVolume(item, source, lineNo, variantFile)
				if err != nil {
					return Spec{}, err
				}
				vk := string(vs.Scope) + ":" + vs.Name
				if volKeys[vk] {
					return Spec{}, fmt.Errorf("%s:%d: duplicate volume `%s`", source, lineNo, vk)
				}
				if volTargets[vs.Target] || bindTargets[vs.Target] {
					return Spec{}, fmt.Errorf("%s:%d: duplicate mount target `%s`", source, lineNo, vs.Target)
				}
				volKeys[vk] = true
				volTargets[vs.Target] = true
				s.Volumes = append(s.Volumes, vs)
			}

		case "binds":
			items, err := splitCSV(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			for _, item := range items {
				bs, err := parseBind(item, source, lineNo)
				if err != nil {
					return Spec{}, err
				}
				if bindTargets[bs.Target] || volTargets[bs.Target] {
					return Spec{}, fmt.Errorf("%s:%d: duplicate mount target `%s`", source, lineNo, bs.Target)
				}
				bindTargets[bs.Target] = true
				s.Binds = append(s.Binds, bs)
			}

		case "publishes":
			items, err := splitCSV(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			seenPorts := map[string]bool{}
			for _, item := range items {
				ps, err := parsePublish(item, source, lineNo)
				if err != nil {
					return Spec{}, err
				}
				pk := ps.PortKey()
				if seenPorts[pk] {
					return Spec{}, fmt.Errorf("%s:%d: duplicate publish `%s`", source, lineNo, pk)
				}
				seenPorts[pk] = true
				s.Publishes = append(s.Publishes, ps)
			}

		case "aliases":
			items, err := splitCSV(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			seenA := map[string]bool{}
			for _, item := range items {
				if err := validateAlias(item, source, lineNo); err != nil {
					return Spec{}, err
				}
				if seenA[item] {
					return Spec{}, fmt.Errorf("%s:%d: duplicate alias `%s`", source, lineNo, item)
				}
				seenA[item] = true
				s.Aliases = append(s.Aliases, item)
			}

		case "update_order":
			switch UpdateOrder(val) {
			case UpdateOrderStartFirst, UpdateOrderStopFirst:
				s.UpdateOrder = UpdateOrder(val)
			default:
				return Spec{}, fmt.Errorf("%s:%d: update_order must be start-first or stop-first, got `%s`", source, lineNo, val)
			}

		case "publish_mode":
			switch PublishMode(val) {
			case PublishModeHost, PublishModeIngress:
				s.PublishMode = PublishMode(val)
				s.PublishModeExplicit = true
			default:
				return Spec{}, fmt.Errorf("%s:%d: publish_mode must be host or ingress, got `%s`", source, lineNo, val)
			}

		case "exposure":
			if val == "both" {
				return Spec{}, fmt.Errorf("%s:%d: exposure `both` is retired (qits-2174); choose public, private, or isolated", source, lineNo)
			}
			switch Exposure(val) {
			case ExposurePublic, ExposurePrivate, ExposureIsolated:
				s.Exposure = Exposure(val)
			default:
				return Spec{}, fmt.Errorf("%s:%d: exposure must be public, private, or isolated, got `%s`", source, lineNo, val)
			}

		case "cap_add":
			items, err := splitCSV(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			seenC := map[string]bool{}
			for _, c := range items {
				if strings.HasPrefix(c, "CAP_") {
					return Spec{}, fmt.Errorf("%s:%d: strip CAP_ prefix from capability `%s`", source, lineNo, c)
				}
				if !capPattern.MatchString(c) || !allowedCaps[c] {
					return Spec{}, fmt.Errorf("%s:%d: capability `%s` is not allowed", source, lineNo, c)
				}
				if seenC[c] {
					return Spec{}, fmt.Errorf("%s:%d: duplicate capability `%s`", source, lineNo, c)
				}
				seenC[c] = true
				s.CapAdd = append(s.CapAdd, c)
			}

		case "sysctls":
			items, err := splitCSV(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			seenS := map[string]bool{}
			for _, rawS := range items {
				eq := strings.IndexByte(rawS, '=')
				if eq < 1 {
					return Spec{}, fmt.Errorf("%s:%d: invalid sysctl `%s`", source, lineNo, rawS)
				}
				sk := strings.TrimSpace(rawS[:eq])
				sv := strings.TrimSpace(rawS[eq+1:])
				canon := sk + "=" + sv
				if !allowedSysctls[canon] {
					return Spec{}, fmt.Errorf("%s:%d: sysctl `%s` is not allowed", source, lineNo, canon)
				}
				if seenS[sk] {
					return Spec{}, fmt.Errorf("%s:%d: duplicate sysctl `%s`", source, lineNo, sk)
				}
				seenS[sk] = true
				s.Sysctls = append(s.Sysctls, canon)
			}

		case "image":
			v, err := domain.RequireName(val, "image name")
			if err != nil {
				return Spec{}, fmt.Errorf("%s:%d: %w", source, lineNo, err)
			}
			s.Image = v

		case "variants":
			items, err := splitCSV(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			seenV := map[string]bool{}
			for _, v := range items {
				if !variantPattern.MatchString(v) {
					return Spec{}, fmt.Errorf("%s:%d: invalid variant name `%s`", source, lineNo, v)
				}
				if seenV[v] {
					return Spec{}, fmt.Errorf("%s:%d: duplicate variant `%s`", source, lineNo, v)
				}
				seenV[v] = true
				s.Variants = append(s.Variants, v)
			}

		case "stop_grace_period":
			d, err := parseStopGracePeriod(val, source, lineNo)
			if err != nil {
				return Spec{}, err
			}
			s.StopGracePeriod = d

		case "replicas":
			n, err := strconv.Atoi(val)
			if err != nil || n < 1 || n > MaxReplicas {
				return Spec{}, fmt.Errorf("%s:%d: replicas must be between 1 and %d, got `%s`", source, lineNo, MaxReplicas, val)
			}
			s.Replicas = n

		case "memory":
			if err := validateMemory(val, source, lineNo); err != nil {
				return Spec{}, err
			}
			s.Memory = val

		case "image_defaults":
			items, err := splitCSV(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			for _, item := range items {
				eq := strings.IndexByte(item, '=')
				if eq < 1 {
					return Spec{}, fmt.Errorf("%s:%d: invalid image_defaults entry `%s`", source, lineNo, item)
				}
				k := strings.TrimSpace(item[:eq])
				v := strings.TrimSpace(item[eq+1:])
				if _, err := domain.RequireSettingKey(k); err != nil {
					return Spec{}, fmt.Errorf("%s:%d: %w", source, lineNo, err)
				}
				if domain.KeptByDeployer(k) {
					return Spec{}, fmt.Errorf("%s:%d: `%s` is owned by the deployer and cannot be in image_defaults", source, lineNo, k)
				}
				if v == "" {
					return Spec{}, fmt.Errorf("%s:%d: image_defaults value for `%s` cannot be empty", source, lineNo, k)
				}
				if _, dup := s.ImageDefaults[k]; dup {
					return Spec{}, fmt.Errorf("%s:%d: duplicate image_defaults key `%s`", source, lineNo, k)
				}
				s.ImageDefaults[k] = v
				s.ImageDefaultOrder = append(s.ImageDefaultOrder, k)
			}

		case "inherit_settings":
			if !variantFile {
				return Spec{}, fmt.Errorf("%s:%d: inherit_settings is only valid in a variant file", source, lineNo)
			}
			items, err := splitCSV(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			seenI := map[string]bool{}
			for _, k := range items {
				if _, err := domain.RequireSettingKey(k); err != nil {
					return Spec{}, fmt.Errorf("%s:%d: %w", source, lineNo, err)
				}
				if domain.KeptByDeployer(k) {
					return Spec{}, fmt.Errorf("%s:%d: `%s` is owned by the deployer and cannot be in inherit_settings", source, lineNo, k)
				}
				if seenI[k] {
					return Spec{}, fmt.Errorf("%s:%d: duplicate inherit_settings key `%s`", source, lineNo, k)
				}
				seenI[k] = true
				s.InheritSettings = append(s.InheritSettings, k)
			}

		case "retired-settings":
			items, err := splitCSV(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			for _, k := range items {
				if _, err := domain.RequireSettingKey(k); err != nil {
					return Spec{}, fmt.Errorf("%s:%d: %w", source, lineNo, err)
				}
				if domain.KeptByDeployer(k) {
					return Spec{}, fmt.Errorf("%s:%d: `%s` is owned by the deployer and cannot be in retired-settings", source, lineNo, k)
				}
				if slices.Contains(s.RetiredSettings, k) {
					return Spec{}, fmt.Errorf("%s:%d: duplicate retired-settings key `%s`", source, lineNo, k)
				}
				s.RetiredSettings = append(s.RetiredSettings, k)
			}

		case "retired-mounts":
			items, err := splitCSV(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			for _, target := range items {
				if len(target) > 255 || !mountTargetPattern.MatchString(target) {
					return Spec{}, fmt.Errorf("%s:%d: `%s` in retired-mounts is not the path of a mount", source, lineNo, target)
				}
				if slices.Contains(s.RetiredMounts, target) {
					return Spec{}, fmt.Errorf("%s:%d: duplicate retired-mounts path `%s`", source, lineNo, target)
				}
				s.RetiredMounts = append(s.RetiredMounts, target)
			}

		case "routes":
			items, err := splitCSV(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			seenR := map[string]bool{}
			for _, r := range items {
				if !routePattern.MatchString(r) {
					return Spec{}, fmt.Errorf("%s:%d: invalid route `%s`", source, lineNo, r)
				}
				if seenR[r] {
					return Spec{}, fmt.Errorf("%s:%d: duplicate route `%s`", source, lineNo, r)
				}
				seenR[r] = true
				s.Routes = append(s.Routes, r)
			}

		case "upstream_port":
			p, err := strconv.Atoi(val)
			if err != nil || p < 1 || p > 65535 {
				return Spec{}, fmt.Errorf("%s:%d: upstream_port must be 1..65535, got `%s`", source, lineNo, val)
			}
			s.UpstreamPort = p

		case "host":
			if !hostLabelPattern.MatchString(val) {
				return Spec{}, fmt.Errorf("%s:%d: invalid host label `%s`", source, lineNo, val)
			}
			s.Host = val
			s.BrowserHostDeclared = true

		case "navigation-entries":
			seenNavEntries = true
			items, err := splitCSV(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			seenPair := map[string]bool{}
			for _, item := range items {
				ne, err := parseNavEntry(item, source, lineNo)
				if err != nil {
					return Spec{}, err
				}
				pk := ne.Slot + "\x00" + ne.Label
				if seenPair[pk] {
					return Spec{}, fmt.Errorf("%s:%d: duplicate navigation entry (%s, %s)", source, lineNo, ne.Slot, ne.Label)
				}
				seenPair[pk] = true
				s.Navigation = append(s.Navigation, ne)
			}
			s.BrowserHostDeclared = true

		case "navigation":
			seenNav = true
			ne, err := parseLegacyNav(val, source, lineNo)
			if err != nil {
				return Spec{}, err
			}
			s.Navigation = []NavigationEntry{ne}

		case "api-docs":
			if len(val) > 255 || !apiDocsPattern.MatchString(val) {
				return Spec{}, fmt.Errorf("%s:%d: invalid api-docs path `%s`", source, lineNo, val)
			}
			s.ApiDocs = val

		case "ingress":
			if val == "edge" {
				return Spec{}, fmt.Errorf("%s:%d: ingress `edge` is retired; omit ingress or use `direct`", source, lineNo)
			}
			if val != string(IngressDirect) {
				return Spec{}, fmt.Errorf("%s:%d: ingress must be `direct`, got `%s`", source, lineNo, val)
			}
			s.Ingress = IngressDirect

		case "tls":
			switch TLSMode(val) {
			case TLSWildcard, TLSOwn:
				s.TLS = TLSMode(val)
			default:
				return Spec{}, fmt.Errorf("%s:%d: tls must be wildcard or own, got `%s`", source, lineNo, val)
			}

		case "public_name":
			b, err := parseStrictBool(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			s.PublicName = b

		case "public_ingress":
			b, err := parseStrictBool(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			s.PublicIngress = b

		case "dns_resolver":
			b, err := parseStrictBool(val, source, lineNo, key)
			if err != nil {
				return Spec{}, err
			}
			s.DNSResolver = b

		case "certificate_reload":
			switch CertificateReload(val) {
			case CertReloadMemory, CertReloadRestart:
				s.CertificateReload = CertificateReload(val)
			default:
				return Spec{}, fmt.Errorf("%s:%d: certificate_reload must be memory or restart, got `%s`", source, lineNo, val)
			}

		case "takes_over_publishes_from":
			return Spec{}, fmt.Errorf("%s:%d: takes_over_publishes_from is retired (qits-4310): a deployment no longer takes a published port over from another application. Remove the line; to move a port, first release the application that holds it without that `publishes:` entry", source, lineNo)

		case "takes_host_from":
			v, err := domain.RequireName(val, "takes_host_from")
			if err != nil {
				return Spec{}, fmt.Errorf("%s:%d: %w", source, lineNo, err)
			}
			s.TakesHostFrom = v

		case "rollback_floor":
			if len(val) == 0 || len(val) > 64 || !rollbackFloorPattern.MatchString(val) {
				return Spec{}, fmt.Errorf("%s:%d: invalid rollback_floor `%s`: must be dot-separated numeric segments of 1..18 digits and at most 64 characters", source, lineNo, val)
			}
			s.RollbackFloor = val

		case "rollback_floor_reason":
			trimmedReason := strings.TrimSpace(val)
			if trimmedReason == "" || len(trimmedReason) > 500 || hasControlChar(val) {
				return Spec{}, fmt.Errorf("%s:%d: invalid rollback_floor_reason: must be non-empty, at most 500 characters, and contain no control characters", source, lineNo)
			}
			s.RollbackFloorReason = trimmedReason

		default:
			return Spec{}, fmt.Errorf("%s:%d: unknown key `%s`", source, lineNo, key)
		}
	}

	// Cross-key validation
	for _, k := range s.RetiredSettings {
		if _, stated := s.ImageDefaults[k]; stated {
			return Spec{}, fmt.Errorf("%s: `%s` is in retired-settings and in image_defaults: a retired setting is one that is no longer used, so remove it from one of them", source, k)
		}
		if slices.Contains(s.InheritSettings, k) {
			return Spec{}, fmt.Errorf("%s: `%s` is in retired-settings and in inherit_settings: a retired setting is one that is no longer used, so remove it from one of them", source, k)
		}
	}
	if hasHealthPath && hasHealthCmd {
		return Spec{}, fmt.Errorf("%s: health_path and health_cmd are mutually exclusive", source)
	}
	if seenNav && seenNavEntries {
		return Spec{}, fmt.Errorf("%s: navigation and navigation-entries are mutually exclusive", source)
	}
	if s.RenamedFrom != "" && s.Application != "" && s.RenamedFrom == s.Application {
		return Spec{}, fmt.Errorf("%s: renamed_from cannot equal application `%s`", source, s.Application)
	}
	if s.Replicas > 1 {
		if len(s.Publishes) > 0 {
			return Spec{}, fmt.Errorf("%s: replicas > 1 cannot be combined with publishes", source)
		}
		if s.PublishModeExplicit && s.PublishMode == PublishModeHost {
			return Spec{}, fmt.Errorf("%s: replicas > 1 cannot be combined with publish_mode: host", source)
		}
		if s.UpdateOrder == UpdateOrderStopFirst {
			return Spec{}, fmt.Errorf("%s: replicas > 1 cannot be combined with update_order: stop-first", source)
		}
	}
	if s.Host != "" && len(s.Routes) == 0 && !s.PublicName {
		return Spec{}, fmt.Errorf("%s: host requires routes unless public_name is true", source)
	}
	if len(s.Navigation) > 0 && len(s.Routes) == 0 {
		return Spec{}, fmt.Errorf("%s: navigation requires routes", source)
	}
	if s.ApiDocs != "" && !underAnyRoute(s.ApiDocs, s.Routes) {
		return Spec{}, fmt.Errorf("%s: api-docs `%s` must sit under one of routes %v", source, s.ApiDocs, s.Routes)
	}
	if s.Ingress == IngressDirect && s.TLS == TLSNone {
		return Spec{}, fmt.Errorf("%s: ingress: direct requires tls (wildcard or own)", source)
	}
	if s.CertificateReload != CertReloadUnset && s.TLS == TLSNone {
		return Spec{}, fmt.Errorf("%s: certificate_reload requires tls", source)
	}
	for _, app := range []string{s.Application, s.RenamedFrom} {
		if err := CheckTLS(s, app, "", source); err != nil {
			return Spec{}, err
		}
	}
	if s.Exposure == ExposureIsolated {
		if len(s.Routes) > 0 || len(s.Aliases) > 0 || len(s.Resources) > 0 || s.Ingress != IngressUnset || s.DNSResolver {
			return Spec{}, fmt.Errorf("%s: exposure: isolated forbids routes, aliases, resources, ingress, and dns_resolver", source)
		}
	}
	if s.PublicIngress {
		if !seenKeys["exposure"] {
			s.Exposure = ExposureIsolated
		}
		if err := checkPublicIngressShape(s, variantFile, seenKeys["exposure"], source); err != nil {
			return Spec{}, err
		}
	}
	if s.TakesHostFrom != "" {
		if s.Application != "" && s.TakesHostFrom == s.Application {
			return Spec{}, fmt.Errorf("%s: takes_host_from cannot equal application", source)
		}
		if s.Host == "" || s.Ingress != IngressDirect || s.PublicName {
			return Spec{}, fmt.Errorf("%s: takes_host_from requires host, ingress: direct, and public_name: false", source)
		}
		if (s.Host == "idp" || s.TakesHostFrom == "qits-idp") &&
			!(s.Host == "idp" && s.TakesHostFrom == "qits-idp" && s.Application == "qits-idp-goservice") {
			return Spec{}, fmt.Errorf("%s: idp host sharing is restricted to qits-idp -> qits-idp-goservice", source)
		}
	}
	if s.RollbackFloor != "" && s.RollbackFloorReason == "" {
		return Spec{}, fmt.Errorf("%s: rollback_floor requires rollback_floor_reason", source)
	}
	if s.RollbackFloorReason != "" && s.RollbackFloor == "" {
		return Spec{}, fmt.Errorf("%s: rollback_floor_reason requires rollback_floor", source)
	}

	// The new task cannot have the port of the machine while the old one has it: start-first would fail each update.
	if len(s.Publishes) > 0 && s.PublishMode == PublishModeHost && s.UpdateOrder == UpdateOrderStartFirst {
		return Spec{}, fmt.Errorf("%s: publishes with publish_mode: host cannot be combined with update_order: start-first, which is the default: two tasks cannot have one port of the machine, so state update_order: stop-first", source)
	}

	if !variantFile {
		for _, v := range s.Volumes {
			if v.Scope != VolumeShared {
				continue
			}
			if err := checkReaderBound(source, v.Name, ownedSharedVolumes[v.Name], s.Application); err != nil {
				return Spec{}, err
			}
		}
	}

	return s, nil
}

// certificatesApplications are the names qits-certificates deploys as, or did.
var certificatesApplications = map[string]bool{"qits-certificates": true, "qits-certificates-goservice": true}

// CheckTLS refuses tls: own for qits-certificates, by the application name the deployer resolved:
// a file may name none of its own, so the parser alone cannot always tell (Java checkTls,
// qits-3417). certificatesApp is the configured name of the application that serves certificates.
func CheckTLS(s Spec, application, certificatesApp, source string) error {
	if s.TLS != TLSOwn || application == "" ||
		!certificatesApplications[application] && application != strings.TrimSpace(certificatesApp) {
		return nil
	}
	return fmt.Errorf("%s: tls: own cannot be declared by the certificates service itself (%s): it must stay on tls: wildcard, which it serves itself before any certificate exists", source, application)
}

// The one service that may be the public ingress, and its ports (qits-5006). PublicIngressPort is open in
// every release of it, PublicHTTPSPort only where the release publishes it (qits-5347).
const (
	PublicIngressApplication = "public-ingress"
	publicIngressRepository  = "public/public-ingress-goservice"
	PublicIngressPort        = 8443
	PublicHTTPSPort          = 443
)

// publicIngressPorts are the two sets of ports that the ingress may publish, sorted. 443 has a
// container port of its own: in host mode docker binds one host port per container port, the last one,
// and goes on reporting the other as published.
var publicIngressPorts = []string{"8443:8443/tcp", "443:8444/tcp 8443:8443/tcp"}

// checkPublicIngressShape accepts a minimal daemon-only public_ingress: true deployments.yml
// as well as older tagged Swarm-era deployments.yml files (for rollbacks), while refusing any
// platform-shared network, wildcard certificate, routing, storage, or variant configuration.
func checkPublicIngressShape(s Spec, variantFile, exposureExplicit bool, source string) error {
	switch {
	case variantFile:
		return fmt.Errorf("%s: public_ingress is not valid in a variant file", source)
	case exposureExplicit && s.Exposure != ExposureIsolated:
		return fmt.Errorf("%s: public_ingress requires exposure: isolated", source)
	case s.TLS == TLSWildcard || s.CertificateReload == CertReloadMemory:
		return fmt.Errorf("%s: public_ingress forbids tls: wildcard and certificate_reload: memory: it never gets the shared certificate, and it cannot fetch one", source)
	case s.PublicName || s.Host != "" || s.RenamedFrom != "":
		return fmt.Errorf("%s: public_ingress forbids public_name, host and renamed_from", source)
	case len(s.Routes) > 0 || len(s.Resources) > 0 || len(s.Volumes) > 0 || len(s.Binds) > 0 ||
		len(s.Aliases) > 0 || s.Ingress != IngressUnset || s.DNSResolver || len(s.Variants) > 0:
		return fmt.Errorf("%s: public_ingress forbids routes, resources, volumes, binds, aliases, ingress, dns_resolver and variants", source)
	}
	if len(s.Publishes) > 0 || s.PublishModeExplicit {
		var published []string
		for _, p := range s.Publishes {
			published = append(published, fmt.Sprintf("%s:%d/%s", p.Published, p.Target, p.Protocol))
		}
		slices.Sort(published)
		if !slices.Contains(publicIngressPorts, strings.Join(published, " ")) || s.PublishMode != PublishModeHost {
			return fmt.Errorf("%s: public_ingress requires publish_mode: host and publishes: 8443:8443, or 443:8444, 8443:8443. "+
				"443:8443 beside 8443:8443 would leave one of them closed: docker binds one host port per container port in host mode", source)
		}
	}
	return nil
}

// CheckPublicIngress refuses public_ingress for anything but the one service that may be it.
// repository is `<project slug>/<repository name>`, "" when it is not known, which is refused.
func CheckPublicIngress(s Spec, application, repository, source string) error {
	if !s.PublicIngress || application == PublicIngressApplication && repository == publicIngressRepository {
		return nil
	}
	if repository == "" {
		repository = "a repository that is not known"
	}
	return fmt.Errorf("%s: public_ingress is for the application %s of the repository %s alone, not for %s of %s",
		source, PublicIngressApplication, publicIngressRepository, application, repository)
}

// checkReaderBound refuses a reader-bound shared volume for an application
// that is neither its owner nor one of its listed readers. An empty
// application is refused too: the file does not name one allowed to read it.
func checkReaderBound(source, volume, owner, application string) error {
	readers, restricted := readerBoundSharedVolumes[volume]
	if !restricted || application == owner && owner != "" || readers[application] {
		return nil
	}
	who := application
	if who == "" {
		who = "an application that does not declare itself"
	}
	return fmt.Errorf("%s: shared volume `%s` cannot be mounted by %s", source, volume, who)
}

// CheckVariant enforces variant-file constraints against mainApp.
func CheckVariant(s Spec, variant, mainApp, source string) error {
	if s.Application == "" {
		return fmt.Errorf("%s: variant `%s` must declare application", source, variant)
	}
	if s.Application == mainApp {
		return fmt.Errorf("%s: variant `%s` application cannot equal main application `%s`", source, variant, mainApp)
	}
	if len(s.Variants) > 0 {
		return fmt.Errorf("%s: variant file cannot declare variants", source)
	}
	if s.RenamedFrom != "" {
		return fmt.Errorf("%s: variant file cannot declare renamed_from", source)
	}
	for _, v := range s.Volumes {
		if v.Scope != VolumeShared {
			continue
		}
		if owner, owned := ownedSharedVolumes[v.Name]; owned && !v.ReadOnly && owner != mainApp {
			return fmt.Errorf("%s: shared volume `%s` is owned by %s and must be :ro", source, v.Name, owner)
		}
		if ownedSharedVolumes[v.Name] != mainApp {
			if err := checkReaderBound(source, v.Name, "", s.Application); err != nil {
				return err
			}
		}
	}
	return nil
}

// volumeApplicationRepositories pins the applications that may claim a guarded
// shared volume to the one repository allowed to release them, as
// `<project slug>/<repository name>` (Java VOLUME_APPLICATION_REPOSITORIES, qits-3259).
var volumeApplicationRepositories = map[string]string{
	"qits-edge":    "qits/qits-edge-service",
	"qits-gateway": "qits/qits-gateway-service",
}

// CheckVolumeReaders refuses a reader-bound shared volume mounted by an
// application that is neither one of its named readers nor a variant of its
// owner (Java checkVolumeReaders, qits-3259). mainApp is the main application
// when the file is a variant, else "". Only the deployer knows the effective
// application name of a file that does not state it, so it calls this too.
func CheckVolumeReaders(volumes []VolumeSpec, application, mainApp, source string) error {
	for _, v := range volumes {
		if v.Scope != VolumeShared {
			continue
		}
		readers, restricted := readerBoundSharedVolumes[v.Name]
		if !restricted || readers[application] {
			continue
		}
		owner := ownedSharedVolumes[v.Name]
		if mainApp != "" && mainApp == owner {
			continue
		}
		names := make([]string, 0, len(readers))
		for r := range readers {
			names = append(names, r)
		}
		slices.Sort(names)
		return fmt.Errorf("%s: `volumes` names `%s`, which only %s and variants of %s may mount — it holds a secret of %s, and %s is not one of them (qits-3259)",
			source, v.Name, strings.Join(names, ", "), owner, owner, application)
	}
	return nil
}

// CheckVolumeRepository refuses a guarded shared volume mounted from the wrong
// repository (Java checkVolumeRepository, qits-3259): a read-write mount of an
// owned volume needs the owner's repository, and any mount of a reader-bound
// one needs the repository of the owner (for the owner's variants) or of the
// named reader. A read-only mount of an owned volume that binds no readers is
// not checked. repository is `<project slug>/<repository name>`, or "" when
// the release did not say, which is refused a guarded mount.
func CheckVolumeRepository(volumes []VolumeSpec, application, mainApp, repository, source string) error {
	for _, v := range volumes {
		if v.Scope != VolumeShared {
			continue
		}
		owner, owned := ownedSharedVolumes[v.Name]
		if !owned {
			continue
		}
		_, readerBound := readerBoundSharedVolumes[v.Name]
		if v.ReadOnly && !readerBound {
			continue
		}
		claimant := application
		if !v.ReadOnly || owner == mainApp {
			claimant = owner
		}
		wanted, pinned := volumeApplicationRepositories[claimant]
		if pinned && wanted == repository {
			continue
		}
		if !pinned {
			wanted = "(none)"
		}
		came := repository
		if came == "" {
			came = "a repository it did not name"
		}
		return fmt.Errorf("%s: `volumes` names `%s` as %s, which only the repository %s may release — this release came from %s (qits-3259)",
			source, v.Name, claimant, wanted, came)
	}
	return nil
}

// PublishesFor substitutes ${QITS_PORT} and checks post-substitution duplicates.
func (s Spec) PublishesFor(qitsPort int) ([]PublishSpec, error) {
	out := make([]PublishSpec, 0, len(s.Publishes))
	seen := map[string]bool{}
	portStr := strconv.Itoa(qitsPort)
	for _, p := range s.Publishes {
		resolved := p
		if resolved.Published == "${QITS_PORT}" {
			resolved.Published = portStr
			resolved.Raw = strings.ReplaceAll(resolved.Raw, "${QITS_PORT}", portStr)
		}
		pk := resolved.PortKey()
		if seen[pk] {
			return nil, fmt.Errorf("duplicate publish `%s` after QITS_PORT=%d substitution", pk, qitsPort)
		}
		seen[pk] = true
		out = append(out, resolved)
	}
	return out, nil
}

// AliasesFor substitutes ${QITS_ENVIRONMENT}.
func (s Spec) AliasesFor(env string) []string {
	out := make([]string, 0, len(s.Aliases))
	for _, a := range s.Aliases {
		out = append(out, strings.ReplaceAll(a, "${QITS_ENVIRONMENT}", env))
	}
	return out
}

// EffectiveApplication returns spec.Application if set, otherwise fallback (repo/released name).
func (s Spec) EffectiveApplication(fallback string) string {
	if s.Application != "" {
		return s.Application
	}
	return fallback
}

// EffectiveBrowserHost derives the browser host label if declared or routes exist.
func (s Spec) EffectiveBrowserHost(appName string) string {
	if s.Host != "" {
		return s.Host
	}
	if !s.BrowserHostDeclared && len(s.Routes) == 0 {
		return ""
	}
	return strings.TrimPrefix(appName, "qits-")
}

// --- helpers ---

func splitLines(raw string) []string {
	normalized := strings.ReplaceAll(raw, "\r\n", "\n")
	normalized = strings.ReplaceAll(normalized, "\r", "\n")
	return strings.Split(normalized, "\n")
}

func stripComment(line string) string {
	for i := 0; i < len(line); i++ {
		if line[i] == '#' && (i == 0 || unicode.IsSpace(rune(line[i-1]))) {
			return line[:i]
		}
	}
	return line
}

func unquote(v string) string {
	if len(v) >= 2 && ((v[0] == '"' && v[len(v)-1] == '"') || (v[0] == '\'' && v[len(v)-1] == '\'')) {
		return v[1 : len(v)-1]
	}
	return v
}

func splitCSV(val, source string, lineNo int, key string) ([]string, error) {
	if val == "" {
		return nil, fmt.Errorf("%s:%d: %s cannot be empty", source, lineNo, key)
	}
	parts := strings.Split(val, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		t := strings.TrimSpace(p)
		if t == "" {
			return nil, fmt.Errorf("%s:%d: blank entry in %s", source, lineNo, key)
		}
		out = append(out, t)
	}
	return out, nil
}

func parseStrictBool(val, source string, lineNo int, key string) (bool, error) {
	if val == "true" {
		return true, nil
	}
	if val == "false" {
		return false, nil
	}
	return false, fmt.Errorf("%s:%d: %s must be true or false, got `%s`", source, lineNo, key, val)
}

func hasControlChar(s string) bool {
	for _, r := range s {
		if unicode.IsControl(r) {
			return true
		}
	}
	return false
}

func parseResource(item, source string, lineNo int) (ResourceSpec, error) {
	parts := strings.Split(item, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return ResourceSpec{}, fmt.Errorf("%s:%d: invalid resource `%s`", source, lineNo, item)
	}
	switch parts[0] {
	case "postgresql":
		name, err := domain.RequireResourceName(parts[1])
		if err != nil {
			return ResourceSpec{}, fmt.Errorf("%s:%d: %w", source, lineNo, err)
		}
		if name == "idp" {
			return ResourceSpec{}, fmt.Errorf("%s:%d: resource name `idp` is reserved for idp:client", source, lineNo)
		}
		dbName := ""
		if len(parts) == 3 {
			dbName, err = domain.RequireDatabaseName(parts[2])
			if err != nil {
				return ResourceSpec{}, fmt.Errorf("%s:%d: %w", source, lineNo, err)
			}
		}
		return ResourceSpec{Type: ResourcePostgres, Name: name, Database: dbName}, nil

	case "postgresql-monitor":
		if len(parts) != 2 {
			return ResourceSpec{}, fmt.Errorf("%s:%d: postgresql-monitor takes only <name>", source, lineNo)
		}
		name, err := domain.RequireResourceName(parts[1])
		if err != nil {
			return ResourceSpec{}, fmt.Errorf("%s:%d: %w", source, lineNo, err)
		}
		if name == "idp" {
			return ResourceSpec{}, fmt.Errorf("%s:%d: resource name `idp` is reserved for idp:client", source, lineNo)
		}
		return ResourceSpec{Type: ResourcePostgresMonitor, Name: name}, nil

	case "idp":
		if len(parts) != 2 || parts[1] != "client" {
			return ResourceSpec{}, fmt.Errorf("%s:%d: invalid idp resource `%s`, expected `idp:client`", source, lineNo, item)
		}
		return ResourceSpec{Type: ResourceIdpClient, Name: "idp"}, nil

	default:
		return ResourceSpec{}, fmt.Errorf("%s:%d: unknown resource kind `%s`", source, lineNo, parts[0])
	}
}

func parseVolume(item, source string, lineNo int, variantFile bool) (VolumeSpec, error) {
	parts := strings.Split(item, ":")
	if len(parts) < 3 || len(parts) > 4 {
		return VolumeSpec{}, fmt.Errorf("%s:%d: invalid volume `%s`", source, lineNo, item)
	}
	scope := VolumeScope(parts[0])
	name := parts[1]
	target := parts[2]
	ro := false
	if len(parts) == 4 {
		if parts[3] != "ro" {
			return VolumeSpec{}, fmt.Errorf("%s:%d: unsupported volume option `%s` (only `ro` allowed)", source, lineNo, parts[3])
		}
		ro = true
	}
	if len(target) > 255 || !mountTargetPattern.MatchString(target) {
		return VolumeSpec{}, fmt.Errorf("%s:%d: invalid mount target `%s`", source, lineNo, target)
	}
	switch scope {
	case VolumePrivate:
		if !privateVolPattern.MatchString(name) {
			return VolumeSpec{}, fmt.Errorf("%s:%d: invalid private volume name `%s`", source, lineNo, name)
		}
	case VolumeShared:
		if !allowedSharedVolumes[name] {
			return VolumeSpec{}, fmt.Errorf("%s:%d: shared volume `%s` is not in the allowlist", source, lineNo, name)
		}
		if _, owned := ownedSharedVolumes[name]; owned && !ro && !variantFile {
			return VolumeSpec{}, fmt.Errorf("%s:%d: owned shared volume `%s` must be mounted :ro", source, lineNo, name)
		}
	default:
		return VolumeSpec{}, fmt.Errorf("%s:%d: volume scope must be private or shared, got `%s`", source, lineNo, parts[0])
	}
	return VolumeSpec{Scope: scope, Name: name, Target: target, ReadOnly: ro}, nil
}

func parseBind(item, source string, lineNo int) (BindSpec, error) {
	parts := strings.Split(item, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return BindSpec{}, fmt.Errorf("%s:%d: invalid bind `%s`", source, lineNo, item)
	}
	src, dst := parts[0], parts[1]
	ro := false
	if len(parts) == 3 {
		if parts[2] != "ro" {
			return BindSpec{}, fmt.Errorf("%s:%d: unsupported bind option `%s` (only `ro` allowed)", source, lineNo, parts[2])
		}
		ro = true
	}
	if len(src) > 255 || !mountTargetPattern.MatchString(src) {
		return BindSpec{}, fmt.Errorf("%s:%d: invalid bind source `%s`", source, lineNo, src)
	}
	if len(dst) > 255 || !mountTargetPattern.MatchString(dst) {
		return BindSpec{}, fmt.Errorf("%s:%d: invalid bind target `%s`", source, lineNo, dst)
	}
	return BindSpec{Source: src, Target: dst, ReadOnly: ro}, nil
}

// portNumber is a port as docker prints it. Another spelling of the same number, 0443 or +443, would
// be another port to everything that compares one.
func portNumber(s string) (int, bool) {
	n, err := strconv.Atoi(s)
	return n, err == nil && n >= 1 && n <= 65535 && strconv.Itoa(n) == s
}

func parsePublish(item, source string, lineNo int) (PublishSpec, error) {
	raw := item
	proto := "tcp"
	body := item
	if slash := strings.LastIndexByte(item, '/'); slash >= 0 {
		proto = strings.ToLower(item[slash+1:])
		if proto != "tcp" && proto != "udp" {
			return PublishSpec{}, fmt.Errorf("%s:%d: invalid publish protocol `%s`", source, lineNo, proto)
		}
		body = item[:slash]
	}
	parts := strings.Split(body, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return PublishSpec{}, fmt.Errorf("%s:%d: invalid publish `%s`", source, lineNo, raw)
	}
	var ip, pub, tgtStr string
	if len(parts) == 3 {
		ip, pub, tgtStr = parts[0], parts[1], parts[2]
		if !ipv4Pattern.MatchString(ip) {
			return PublishSpec{}, fmt.Errorf("%s:%d: invalid publish IP `%s`", source, lineNo, ip)
		}
	} else {
		pub, tgtStr = parts[0], parts[1]
	}
	if strings.Contains(tgtStr, "$") || strings.Contains(ip, "$") {
		return PublishSpec{}, fmt.Errorf("%s:%d: unexpected `$` in publish `%s`", source, lineNo, raw)
	}
	if pub != "${QITS_PORT}" {
		if strings.Contains(pub, "$") {
			return PublishSpec{}, fmt.Errorf("%s:%d: only `${QITS_PORT}` placeholder is allowed in publish `%s`", source, lineNo, raw)
		}
		if _, ok := portNumber(pub); !ok {
			return PublishSpec{}, fmt.Errorf("%s:%d: invalid published port `%s`", source, lineNo, pub)
		}
	}
	tgt, ok := portNumber(tgtStr)
	if !ok {
		return PublishSpec{}, fmt.Errorf("%s:%d: invalid target port `%s`", source, lineNo, tgtStr)
	}
	return PublishSpec{Raw: raw, IP: ip, Published: pub, Target: tgt, Protocol: proto}, nil
}

func validateAlias(item, source string, lineNo int) error {
	substituted := strings.ReplaceAll(item, "${QITS_ENVIRONMENT}", "env")
	if strings.Contains(substituted, "$") {
		return fmt.Errorf("%s:%d: only `${QITS_ENVIRONMENT}` placeholder is allowed in alias `%s`", source, lineNo, item)
	}
	if strings.ContainsAny(substituted, ", \t\r\n") || substituted == "" {
		return fmt.Errorf("%s:%d: invalid alias `%s`", source, lineNo, item)
	}
	return nil
}

func parseStopGracePeriod(val, source string, lineNo int) (time.Duration, error) {
	if val == "" {
		return 0, fmt.Errorf("%s:%d: stop_grace_period cannot be empty", source, lineNo)
	}
	if !stopGracePattern.MatchString(val) {
		return 0, fmt.Errorf("%s:%d: stop_grace_period must be a duration in docker's spelling, whole numbers of h, m, s, ms only, in that order (90s, 10m, 9m30s), got `%s`", source, lineNo, val)
	}
	// What the pattern accepts, time.ParseDuration reads the same way; it still refuses overflow.
	d, err := time.ParseDuration(val)
	if err != nil || d <= 0 || d > MaxStopGracePeriod {
		return 0, fmt.Errorf("%s:%d: stop_grace_period must be > 0 and <= 1h, got `%s`", source, lineNo, val)
	}
	return d, nil
}

func validateMemory(val, source string, lineNo int) error {
	m := memoryPattern.FindStringSubmatch(val)
	if m == nil {
		return fmt.Errorf("%s:%d: invalid memory limit `%s`", source, lineNo, val)
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		return fmt.Errorf("%s:%d: invalid memory limit `%s`", source, lineNo, val)
	}
	var mult int64 = 1
	switch strings.ToLower(m[2]) {
	case "", "b":
		mult = 1
	case "k":
		mult = 1024
	case "m":
		mult = 1024 * 1024
	case "g":
		mult = 1024 * 1024 * 1024
	}
	if n > math.MaxInt64/mult {
		return fmt.Errorf("%s:%d: memory limit overflows int64: `%s`", source, lineNo, val)
	}
	if n*mult < MinMemoryBytes {
		return fmt.Errorf("%s:%d: memory limit `%s` must be at least 6m", source, lineNo, val)
	}
	return nil
}

// ParseNavigationEntries parses a stored comma-separated navigation-entries string (e.g. from
// pd_deployment.navigation_entries or the qits.platform.deployments.navigation label).
func ParseNavigationEntries(raw string) []NavigationEntry {
	var out []NavigationEntry
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if entry, err := parseNavEntry(part, "navigation-entries", 1); err == nil {
			out = append(out, entry)
		}
	}
	return out
}

func parseNavEntry(item, source string, lineNo int) (NavigationEntry, error) {
	colon := strings.LastIndexByte(item, ':')
	if colon < 1 {
		return NavigationEntry{}, fmt.Errorf("%s:%d: invalid navigation entry `%s`", source, lineNo, item)
	}
	head, tail := item[:colon], item[colon+1:]
	dot := strings.LastIndexByte(head, '.')
	if dot < 1 || dot >= len(head)-1 {
		return NavigationEntry{}, fmt.Errorf("%s:%d: navigation entry must have <slot>.<Label>:<pos>: `%s`", source, lineNo, item)
	}
	slot := strings.TrimSpace(head[:dot])
	label := strings.TrimSpace(head[dot+1:])
	if !allowedNavSlots[slot] {
		return NavigationEntry{}, fmt.Errorf("%s:%d: unknown navigation slot `%s`", source, lineNo, slot)
	}
	if label == "" || len(label) > 64 || strings.ContainsAny(label, "\r\n") {
		return NavigationEntry{}, fmt.Errorf("%s:%d: invalid navigation label `%s`", source, lineNo, label)
	}
	posStr, subpath := tail, ""
	if eq := strings.IndexByte(tail, '='); eq >= 0 {
		posStr = tail[:eq]
		subpath = tail[eq+1:]
		if subpath == "" || len(subpath) > 128 || !subpathPattern.MatchString(subpath) {
			return NavigationEntry{}, fmt.Errorf("%s:%d: invalid navigation subpath `%s`", source, lineNo, subpath)
		}
	}
	pos, err := strconv.Atoi(posStr)
	if err != nil || pos < 1 {
		return NavigationEntry{}, fmt.Errorf("%s:%d: invalid navigation position `%s`", source, lineNo, posStr)
	}
	return NavigationEntry{Slot: slot, Label: label, Position: pos, Subpath: subpath}, nil
}

func parseLegacyNav(val, source string, lineNo int) (NavigationEntry, error) {
	colon := strings.LastIndexByte(val, ':')
	if colon < 1 {
		return NavigationEntry{}, fmt.Errorf("%s:%d: invalid navigation `%s`", source, lineNo, val)
	}
	label := strings.TrimSpace(val[:colon])
	if label == "" || len(label) > 120 || strings.ContainsAny(label, "\r\n") {
		return NavigationEntry{}, fmt.Errorf("%s:%d: invalid navigation label `%s`", source, lineNo, label)
	}
	pos, err := strconv.Atoi(strings.TrimSpace(val[colon+1:]))
	if err != nil || pos < 1 {
		return NavigationEntry{}, fmt.Errorf("%s:%d: invalid navigation position `%s`", source, lineNo, val)
	}
	return NavigationEntry{Slot: "system", Label: label, Position: pos}, nil
}

func underAnyRoute(path string, routes []string) bool {
	return slices.ContainsFunc(routes, func(r string) bool {
		return r == "/" || path == r || strings.HasPrefix(path, r+"/")
	})
}
