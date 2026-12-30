package domain

import (
	"strings"
	"testing"
)

// Ported from Java IdpUrlTest and RegistryHostTest (qits-4310 item 8): the platform addresses a
// deployment builds, and the refusal a blank or dot-less QITS_DOMAIN takes.

func TestAnApplicationIsToldTheIdpsEdgeHost(t *testing.T) {
	got, err := IdpURL("wohlben.eu")
	if err != nil || got != "https://idp.qits.wohlben.eu/idp" {
		t.Fatalf("IdpURL = %q, %v", got, err)
	}
}

func TestSurroundingWhitespaceInTheDomainIsNotPartOfTheHost(t *testing.T) {
	if got, err := IdpURL("  wohlben.eu "); err != nil || got != "https://idp.qits.wohlben.eu/idp" {
		t.Fatalf("IdpURL = %q, %v", got, err)
	}
	if got, err := RegistryHost("  wohlben.eu  "); err != nil || got != "registry.qits.wohlben.eu" {
		t.Fatalf("RegistryHost = %q, %v", got, err)
	}
}

func TestTheRegistryHostIsDerivedFromTheDomain(t *testing.T) {
	if got, err := RegistryHost("wohlben.eu"); err != nil || got != "registry.qits.wohlben.eu" {
		t.Fatalf("RegistryHost = %q, %v", got, err)
	}
	if got, err := PostgresHost("wohlben.eu"); err != nil || got != "postgres.qits.wohlben.eu" {
		t.Fatalf("PostgresHost = %q, %v", got, err)
	}
}

func TestNoDomainRefusesNamingQitsDomain(t *testing.T) {
	for name, derive := range map[string]func(string) (string, error){"idp": IdpURL, "registry": RegistryHost, "postgres": PostgresHost} {
		_, err := derive("")
		if err == nil || !strings.Contains(err.Error(), "QITS_DOMAIN") {
			t.Fatalf("%s: want a refusal naming QITS_DOMAIN, got %v", name, err)
		}
	}
}

func TestABlankDomainRefusesLikeAnAbsentOne(t *testing.T) {
	for _, blank := range []string{"", "   ", "\t\n"} {
		for name, derive := range map[string]func(string) (string, error){"idp": IdpURL, "registry": RegistryHost} {
			got, err := derive(blank)
			if err == nil || !strings.Contains(err.Error(), "QITS_DOMAIN") || got != "" {
				t.Fatalf("%s(%q): want a refusal naming QITS_DOMAIN and no host, got %q, %v", name, blank, got, err)
			}
		}
	}
}

func TestADomainWithNoDotIsACloneAndRefuses(t *testing.T) {
	_, err := IdpURL("localhost")
	if err == nil || !strings.Contains(err.Error(), "QITS_DOMAIN") || !strings.Contains(err.Error(), "no dot") {
		t.Fatalf("want a refusal naming QITS_DOMAIN and the missing dot, got %v", err)
	}
	if _, err := RegistryHost("localhost"); err == nil || !strings.Contains(err.Error(), "no dot") {
		t.Fatalf("registry: want a refusal naming the missing dot, got %v", err)
	}
}
