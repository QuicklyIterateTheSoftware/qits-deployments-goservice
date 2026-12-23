package hostclaims

import (
	"reflect"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

// Ported from HostClaimsTest: the host rule off the services' labels.

const devID = "env-dev-id"

var names = map[string]string{devID: "dev"}

func svc(name, app, exposure, routes, hosts string, more map[string]string) domain.LabelledService {
	labels := map[string]string{domain.LabelAppName: app, domain.LabelEnvironment: devID}
	if exposure != "" {
		labels[domain.LabelExposure] = exposure
	}
	if routes != "" {
		labels[domain.LabelRoutes] = routes
	}
	if hosts != "" {
		labels[domain.LabelHosts] = hosts
	}
	for k, v := range more {
		labels[k] = v
	}
	return domain.LabelledService{Service: name, Labels: labels}
}

var (
	direct       = map[string]string{domain.LabelIngress: "direct"}
	linkedLabels = map[string]string{domain.LabelIngress: "direct", domain.LabelTakesHostFrom: "qits-artifacts"}
)

func javaArtifacts(host string, more map[string]string) domain.LabelledService {
	return svc("dev-qits-artifacts", "qits-artifacts", "private", "/artifacts,/v2", host, more)
}

func goArtifacts(host string, more map[string]string) domain.LabelledService {
	return svc("dev-qits-artifacts-goservice", "qits-artifacts-goservice", "private", "/artifacts,/v2", host, more)
}

func clashes(application string, services ...domain.LabelledService) []string {
	return Problems(ExtractClaims(services, names), []string{"dev"}, application)
}

const (
	both     = "the dev host `registry` is claimed by both qits-artifacts and qits-artifacts-goservice"
	platform = "the host `registry` is qits-artifacts's platform name, and qits-artifacts-goservice claims it"
)

func eq(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestPublicNameHostWithoutRoutesIsAClaimToo(t *testing.T) {
	pub := svc("dev-qits-public", "qits-public", "isolated", "", "public", map[string]string{domain.LabelPublicName: "true"})
	thief := svc("dev-qits-thief", "qits-thief", "private", "/thief", "public", nil)

	claims := ExtractClaims([]domain.LabelledService{pub}, names)
	if want := []HostClaim{{Environment: "dev", Application: "qits-public", Host: "public"}}; !reflect.DeepEqual(claims, want) {
		t.Errorf("claims = %+v", claims)
	}
	eq(t, clashes("qits-thief", pub, thief), []string{"the dev host `public` is claimed by both qits-public and qits-thief"})
}

func TestTwoServicesOfOneApplicationAreOneClaim(t *testing.T) {
	alias := svc("dev-qits-ci", "qits-ci", "public", "/ci", "ci", nil)
	twin := svc("qits-ci-seed", "qits-ci", "public", "/ci", "ci", nil)
	claims := ExtractClaims([]domain.LabelledService{twin, alias}, names)
	if want := []HostClaim{{Environment: "dev", Application: "qits-ci", Host: "ci"}}; !reflect.DeepEqual(claims, want) {
		t.Errorf("claims = %+v", claims)
	}
	eq(t, Problems(claims, []string{"dev"}, "qits-ci"), nil)
}

func TestExtractClaimsSkipsUnnamedHostlessAndEnvironmentless(t *testing.T) {
	services := []domain.LabelledService{
		{Service: "dev-nolabel", Labels: map[string]string{domain.LabelHosts: "x"}},
		svc("dev-qits-nohost", "qits-nohost", "private", "/n", " , ", nil),
		// No environment label, and the service name does not end in -<app>.
		{Service: "stray", Labels: map[string]string{domain.LabelAppName: "qits-stray", domain.LabelHosts: "stray"}},
		// No environment label known, but the name says the environment.
		{Service: "stage-qits-named", Labels: map[string]string{domain.LabelAppName: "qits-named", domain.LabelHosts: " Named , second ", domain.LabelEnvironment: "unknown-id"}},
		// The bare app name is no environment.
		{Service: "-qits-bare", Labels: map[string]string{domain.LabelAppName: "-qits-bare", domain.LabelHosts: "bare"}},
	}
	claims := ExtractClaims(services, names)
	want := []HostClaim{{Environment: "stage", Application: "qits-named", Host: "Named"}}
	if !reflect.DeepEqual(claims, want) {
		t.Errorf("claims = %+v, want %+v", claims, want)
	}
}

func TestExtractClaimsPrefersTheAliasedService(t *testing.T) {
	// The alias carries direct labels, the twin does not: the alias decides the claim, whatever the sort.
	twin := svc("a-twin", "qits-x", "private", "/x", "x", nil)
	alias := svc("dev-qits-x", "qits-x", "private", "/x", "x", linkedLabels)
	claims := ExtractClaims([]domain.LabelledService{twin, alias}, names)
	want := []HostClaim{{Environment: "dev", Application: "qits-x", Host: "x", Direct: true, TakesHostFrom: "qits-artifacts"}}
	if !reflect.DeepEqual(claims, want) {
		t.Errorf("claims = %+v", claims)
	}
}

func TestTheCheckBeforeAnApplyReadsTheDeployingServicesIngressAndLink(t *testing.T) {
	d := Deploying{
		Service:         "dev-qits-artifacts-goservice",
		EnvironmentID:   devID,
		ApplicationName: "qits-artifacts-goservice",
		Exposure:        spec.ExposurePrivate,
		Hosts:           []string{"registry"},
		Ingress:         spec.IngressDirect,
		TakesHostFrom:   "qits-artifacts",
	}
	l := labelled(d)
	if l.Label(domain.LabelIngress) != "direct" || l.Label(domain.LabelTakesHostFrom) != "qits-artifacts" {
		t.Errorf("labels = %v", l.Labels)
	}
	if _, ok := l.Labels[domain.LabelPublicName]; ok {
		t.Errorf("no public-name label expected: %v", l.Labels)
	}
	eq(t, clashes("qits-artifacts-goservice", javaArtifacts("registry", direct), l), nil)

	noIngress := labelled(Deploying{Service: "dev-qits-x", EnvironmentID: devID, ApplicationName: "qits-x", Exposure: spec.ExposurePrivate, Hosts: d.Hosts})
	for _, k := range []string{domain.LabelIngress, domain.LabelTakesHostFrom} {
		if _, ok := noIngress.Labels[k]; ok {
			t.Errorf("unexpected %s in %v", k, noIngress.Labels)
		}
	}

	// Defaults: no exposure is public, no environment or hosts leaves the labels out.
	bare := labelled(Deploying{Service: "s", ApplicationName: "a", PublicName: true})
	want := map[string]string{domain.LabelAppName: "a", domain.LabelExposure: "public", domain.LabelPublicName: "true"}
	if !reflect.DeepEqual(bare.Labels, want) {
		t.Errorf("bare labels = %v", bare.Labels)
	}
}

func TestTheClashCheckAllowsALinkedDirectPairInEveryStepOfTheCutover(t *testing.T) {
	eq(t, clashes("qits-artifacts-goservice", javaArtifacts("registry", direct), goArtifacts("registry", linkedLabels)), nil)
	eq(t, clashes("qits-artifacts", javaArtifacts("registry", direct), goArtifacts("registry", linkedLabels)), nil)
	eq(t, clashes("qits-artifacts", javaArtifacts("registry-java", direct), goArtifacts("registry", linkedLabels)), nil)
	eq(t, clashes("qits-artifacts-goservice", javaArtifacts("registry-java", direct), goArtifacts("registry", linkedLabels)), []string{platform})
}

func TestAnUnlinkedDirectClaimantIsRefused(t *testing.T) {
	a := svc("dev-qits-a", "qits-a", "private", "/a", "ci", direct)
	b := svc("dev-qits-b", "qits-b", "private", "/b", "ci", direct)
	ci := []string{"the dev host `ci` is claimed by both qits-a and qits-b"}
	eq(t, clashes("qits-b", a, b), ci)
	eq(t, clashes("qits-a", a, b), ci)
	eq(t, clashes("qits-artifacts-goservice", javaArtifacts("registry", direct), goArtifacts("registry", direct)), []string{platform, both})
	eq(t, clashes("qits-artifacts-goservice", goArtifacts("registry", direct)), []string{platform})
	eq(t, clashes("qits-artifacts-goservice", goArtifacts("registry", linkedLabels)), []string{platform})
	wrongLink := map[string]string{domain.LabelIngress: "direct", domain.LabelTakesHostFrom: "qits-z"}
	eq(t, clashes("qits-b", a, svc("dev-qits-b", "qits-b", "private", "/b", "ci", wrongLink)), ci)
	// A third application is not told about a clash between two others.
	eq(t, clashes("qits-c", a, b), nil)
}

func TestTheClashCheckRefusesAClaimWithoutDirectIngressEvenWhenLinked(t *testing.T) {
	eq(t, clashes("qits-artifacts-goservice", javaArtifacts("registry", direct), goArtifacts("registry", nil)), []string{platform, both})
	eq(t, clashes("qits-artifacts-goservice", javaArtifacts("registry", nil), goArtifacts("registry", linkedLabels)), []string{platform, both})
	publicName := map[string]string{domain.LabelPublicName: "true"}
	for k, v := range linkedLabels {
		publicName[k] = v
	}
	eq(t, clashes("qits-artifacts-goservice", javaArtifacts("registry", direct), goArtifacts("registry", publicName)), []string{platform, both})
	publicDirect := svc("dev-qits-x", "qits-x", "public", "/x", "registry", linkedLabels)
	eq(t, clashes("qits-x", javaArtifacts("registry", direct), publicDirect), []string{
		"the host `registry` is qits-artifacts's platform name, and qits-x claims it",
		"the dev host `registry` is claimed by both qits-artifacts and qits-x",
	})
}

func TestTheIdentityProvidersHostIsNeverShared(t *testing.T) {
	idp := svc("dev-qits-idp", "qits-idp", "private", "/idp", "idp", direct)
	taker := svc("dev-qits-idp-go", "qits-idp-go", "private", "/idp", "idp",
		map[string]string{domain.LabelIngress: "direct", domain.LabelTakesHostFrom: "qits-idp"})
	eq(t, clashes("qits-idp-go", idp, taker), []string{
		"the host `idp` is qits-idp's platform name, and qits-idp-go claims it",
		"the dev host `idp` is claimed by both qits-idp and qits-idp-go",
	})
}

func TestQitsIdpGoserviceMayTakeIdpFromQitsIdpAndOwnItAfterCutover(t *testing.T) {
	idp := svc("dev-qits-idp", "qits-idp", "private", "/idp", "idp", direct)
	goLinked := svc("dev-qits-idp-goservice", "qits-idp-goservice", "private", "/idp", "idp",
		map[string]string{domain.LabelIngress: "direct", domain.LabelTakesHostFrom: "qits-idp"})
	eq(t, clashes("qits-idp-goservice", idp, goLinked), nil)
	eq(t, clashes("qits-idp", idp, goLinked), nil)
	goAlone := svc("dev-qits-idp-goservice", "qits-idp-goservice", "private", "/idp", "idp", direct)
	eq(t, clashes("qits-idp-goservice", goAlone), nil)
}

func TestAHostThatIsAnEnvironmentNameIsRefused(t *testing.T) {
	door := svc("dev-qits-door", "qits-door", "private", "/door", "Stage", nil)
	eq(t, Problems(ExtractClaims([]domain.LabelledService{door}, names), []string{"dev", " stage ", " "}, "qits-door"),
		[]string{"the host `stage` of qits-door is an environment name, whose door it would hide"})
	// Not ours: nobody else is told.
	eq(t, Problems(ExtractClaims([]domain.LabelledService{door}, names), []string{"stage"}, "qits-other"), nil)
}

func TestProblemsSkipsBlankHosts(t *testing.T) {
	eq(t, Problems([]HostClaim{{Environment: "dev", Application: "a", Host: "  "}}, nil, "a"), nil)
}

func TestApplicationName(t *testing.T) {
	if got := ApplicationName("qits-projects-service", spec.Spec{Application: "qits-projects"}); got != "qits-projects" {
		t.Errorf("got %q", got)
	}
	if got := ApplicationName("qits-projects-service", spec.Spec{}); got != "qits-projects-service" {
		t.Errorf("got %q", got)
	}
}

func TestProblemsAHostIsClaimedOncePerProject(t *testing.T) {
	claim := func(app, project string) HostClaim {
		return HostClaim{Environment: "dev", Application: app, Project: project, Host: "landing"}
	}
	both := func(a, b string) string { return "the dev host `landing` is claimed by both " + a + " and " + b }
	for name, c := range map[string]struct {
		claims []HostClaim
		want   []string
	}{
		"two projects":   {[]HostClaim{claim("a", "acme"), claim("x", "nodes")}, nil},
		"one project":    {[]HostClaim{claim("a", "acme"), claim("b", "nodes"), claim("x", "nodes")}, []string{both("b", "x")}},
		"not known":      {[]HostClaim{claim("a", ""), claim("x", "nodes")}, []string{both("a", "x")}},
		"ours not known": {[]HostClaim{claim("a", "acme"), claim("x", "")}, []string{both("a", "x")}},
		"behind one that is not known": {[]HostClaim{claim("a", ""), claim("b", "nodes"), claim("x", "nodes")},
			[]string{both("a", "x"), both("b", "x")}},
	} {
		t.Run(name, func(t *testing.T) { eq(t, Problems(c.claims, []string{"dev"}, "x"), c.want) })
	}
}
