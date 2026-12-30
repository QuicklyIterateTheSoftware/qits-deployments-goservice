package domain

import (
	"fmt"
	"strings"
)

// RequirePlatformDomain returns the platform domain (QITS_DOMAIN) with surrounding whitespace
// stripped, or a refusal naming QITS_DOMAIN when it is blank or has no dot (qits-4310, Java
// RegistryHost and ResourceProvisioning.idpUrl). Every platform address is
// https://<host>.qits.<domain>, so a deployment refuses rather than build `registry.qits./…` or
// `https://idp.qits./idp` on nothing. A dot-less name such as `localhost` is a clone's, never the
// platform's.
func RequirePlatformDomain(stated string) (string, error) {
	d := strings.TrimSpace(stated)
	if d == "" {
		return "", fmt.Errorf("QITS_DOMAIN is not set, so there is no platform address to build: every platform address is https://<host>.qits.<domain>")
	}
	if !strings.Contains(d, ".") {
		return "", fmt.Errorf("QITS_DOMAIN is '%s', which has no dot, so there is no platform address to build: every platform address is https://<host>.qits.<domain>", d)
	}
	return d, nil
}

// RegistryHost is registry.qits.<domain>, or the RequirePlatformDomain refusal.
func RegistryHost(stated string) (string, error) {
	d, err := RequirePlatformDomain(stated)
	if err != nil {
		return "", err
	}
	return "registry.qits." + d, nil
}

// PostgresLabel is the host label of the private Postgres service under the platform project.
const PostgresLabel = "postgres"

// PostgresHost is postgres.qits.<domain>, or the RequirePlatformDomain refusal.
func PostgresHost(stated string) (string, error) {
	d, err := RequirePlatformDomain(stated)
	if err != nil {
		return "", err
	}
	return PostgresLabel + ".qits." + d, nil
}

// IdpURL is the QITS_RESOURCE_IDP_URL every application with an idp client is told:
// https://idp.qits.<domain>/idp, the same for every tier, or the RequirePlatformDomain refusal.
func IdpURL(stated string) (string, error) {
	d, err := RequirePlatformDomain(stated)
	if err != nil {
		return "", err
	}
	return "https://idp.qits." + d + "/idp", nil
}
