package hostclaims

import (
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

func TestProblemsAndLinkedDirectHandover(t *testing.T) {
	envNames := map[string]string{"e1": "dev"}

	// Two private direct apps where go takes host from java -> allowed!
	services := []domain.LabelledService{
		{
			Service: "dev-qits-deployments",
			Labels: map[string]string{
				domain.LabelEnvironment: "e1",
				domain.LabelAppName:     "qits-deployments",
				domain.LabelExposure:    string(spec.ExposurePrivate),
				domain.LabelIngress:     string(spec.IngressDirect),
				domain.LabelHosts:       "deployments",
			},
		},
		{
			Service: "dev-qits-deployments-goservice",
			Labels: map[string]string{
				domain.LabelEnvironment:   "e1",
				domain.LabelAppName:       "qits-deployments-goservice",
				domain.LabelExposure:      string(spec.ExposurePrivate),
				domain.LabelIngress:       string(spec.IngressDirect),
				domain.LabelHosts:         "deployments",
				domain.LabelTakesHostFrom: "qits-deployments",
			},
		},
	}
	claims := ExtractClaims(services, envNames)
	if len(claims) != 2 {
		t.Fatalf("expected 2 claims, got %d", len(claims))
	}
	probs := Problems(claims, []string{"dev"}, "qits-deployments-goservice")
	if len(probs) != 0 {
		t.Fatalf("expected no problems for linked takes_host_from pair, got %v", probs)
	}

	// Unlinked collision -> refused!
	unlinked := []domain.LabelledService{
		services[0],
		{
			Service: "dev-other-app",
			Labels: map[string]string{
				domain.LabelEnvironment: "e1",
				domain.LabelAppName:     "other-app",
				domain.LabelExposure:    string(spec.ExposurePrivate),
				domain.LabelIngress:     string(spec.IngressDirect),
				domain.LabelHosts:       "deployments",
			},
		},
	}
	probs = Problems(ExtractClaims(unlinked, envNames), []string{"dev"}, "other-app")
	if len(probs) != 1 || probs[0] != "the dev host `deployments` is claimed by both other-app and qits-deployments" {
		t.Fatalf("unexpected collision message: %v", probs)
	}

	// Environment name collision + platform label collision
	bad := []domain.LabelledService{
		{
			Service: "dev-foo",
			Labels: map[string]string{
				domain.LabelEnvironment: "e1",
				domain.LabelAppName:     "foo",
				domain.LabelExposure:    string(spec.ExposurePublic),
				domain.LabelHosts:       "dev",
			},
		},
		{
			Service: "dev-bar",
			Labels: map[string]string{
				domain.LabelEnvironment: "e1",
				domain.LabelAppName:     "bar",
				domain.LabelExposure:    string(spec.ExposurePublic),
				domain.LabelHosts:       "registry",
			},
		},
	}
	p1 := Problems(ExtractClaims(bad, envNames), []string{"dev"}, "foo")
	if len(p1) != 1 || p1[0] != "the host `dev` of foo is an environment name, whose door it would hide" {
		t.Fatalf("unexpected env-name problem: %v", p1)
	}
	p2 := Problems(ExtractClaims(bad, envNames), []string{"dev"}, "bar")
	if len(p2) != 1 || p2[0] != "the host `registry` is qits-artifacts's platform name, and bar claims it" {
		t.Fatalf("unexpected platform-label problem: %v", p2)
	}
}
