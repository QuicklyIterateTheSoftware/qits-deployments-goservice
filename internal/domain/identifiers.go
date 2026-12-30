// Package domain holds identifier validation, naming conventions, typed HTTP errors, and event
// payloads matching qits-deployments-service byte-for-byte.
package domain

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

const (
	BundleNetworkPrefix = "qits-env-"
	TrustAnchorsKey     = "QITS_TRUST_ANCHORS"
)

var (
	namePattern       = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	branchPattern     = regexp.MustCompile(`^[A-Za-z0-9._][A-Za-z0-9._/-]{0,254}$`)
	healthPathPattern = regexp.MustCompile(`^/[A-Za-z0-9._/-]{0,254}$`)
	resourcePattern   = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)
	databasePattern   = regexp.MustCompile(`^qits_[a-z0-9_]{1,58}$`)
	settingKeyPattern = regexp.MustCompile(`^[A-Z_][A-Z0-9_]*$`)
)

// RequireName matches PdIdentifiers.requireName.
func RequireName(name, what string) (string, error) {
	if !namePattern.MatchString(name) || strings.HasSuffix(name, "-") {
		return "", BadRequestf("Invalid %s — lowercase letters, digits and inner dashes, max 63 chars", what)
	}
	return name, nil
}

// RequireBranch matches PdIdentifiers.requireBranch.
func RequireBranch(branch string) (string, error) {
	if !branchPattern.MatchString(branch) ||
		strings.Contains(branch, "..") ||
		strings.Contains(branch, "//") ||
		strings.HasSuffix(branch, "/") ||
		strings.HasSuffix(branch, ".lock") {
		return "", BadRequest("Invalid branch name")
	}
	return branch, nil
}

// RequireHealthPath matches PdIdentifiers.requireHealthPath.
func RequireHealthPath(healthPath string) (string, error) {
	if !healthPathPattern.MatchString(healthPath) {
		return "", BadRequest("Invalid health path — an absolute path of letters, digits, dots, dashes and slashes")
	}
	return healthPath, nil
}

// RequireResourceName matches PdIdentifiers.requireResourceName.
func RequireResourceName(name string) (string, error) {
	if !resourcePattern.MatchString(name) || strings.HasSuffix(name, "-") {
		return "", BadRequest("Invalid resource name — lowercase letters, digits and inner dashes, max 32 chars")
	}
	return name, nil
}

// RequireDatabaseName matches PdIdentifiers.requireDatabaseName.
func RequireDatabaseName(name string) (string, error) {
	if !databasePattern.MatchString(name) {
		return "", BadRequest("Invalid database name — `qits_` followed by lowercase letters, digits and underscores, max 63 chars")
	}
	return name, nil
}

// RequireSettingKey matches Settings.requireKey.
func RequireSettingKey(key string) (string, error) {
	if key == "" || len(key) > 255 || !settingKeyPattern.MatchString(key) {
		return "", BadRequestf("'%s' is not an environment variable name: it must match [A-Z_][A-Z0-9_]* and be at most 255 characters", key)
	}
	return key, nil
}

// RequireWritableSettingKey matches Settings.requireWritableKey.
func RequireWritableSettingKey(key string) (string, error) {
	if _, err := RequireSettingKey(key); err != nil {
		return "", err
	}
	if key == TrustAnchorsKey {
		return "", BadRequest("'QITS_TRUST_ANCHORS' is written by the deployer itself (the platform's CA bundle from qits-certificates) and cannot be a setting")
	}
	switch key {
	case EnvPublicEndpointTable, EnvPublicEndpointHost, EnvPublicEndpointPort, EnvPublicSessionHost:
		// The public ingress still reads the table, so one would grant paths that no release declares. That
		// one can go once the ingress reads none.
		return "", BadRequestf("'%s' is written by the deployer itself, from the public endpoints, and cannot be a setting", key)
	}
	if slices.Contains(IdpRegistrarKeys, key) {
		return "", BadRequestf("'%s' says who may state what a service is, and cannot be a setting: every service could name itself", key)
	}
	return key, nil
}

// BundleNetwork matches PdNetworks.bundle.
func BundleNetwork(envName string) string {
	return BundleNetworkPrefix + envName
}

// ApplicationNetwork matches PdNetworks.application.
func ApplicationNetwork(envName, appName string) string {
	return BundleNetworkPrefix + envName + "-" + appName
}

// WireAlias matches PdNetworks.alias.
func WireAlias(envName, appName string) string {
	return envName + "-" + appName
}

// ApplicationKeyOf matches ApplicationKeys.of.
func ApplicationKeyOf(envID *string, appName string) string {
	if envID == nil {
		return ":" + appName
	}
	return *envID + ":" + appName
}

// ParsedApplicationKey is the inverse of ApplicationKeyOf.
type ParsedApplicationKey struct {
	EnvironmentID   string
	ApplicationName string
}

// ParseApplicationKey matches ApplicationKeys.parse.
func ParseApplicationKey(applicationID string) (ParsedApplicationKey, error) {
	colon := strings.IndexByte(applicationID, ':')
	if colon <= 0 || colon >= len(applicationID)-1 {
		return ParsedApplicationKey{}, BadRequestf(
			"'%s' is not an application id: it reads <environmentId>:<name>, or platform:<name> for an application on no tier",
			applicationID,
		)
	}
	return ParsedApplicationKey{
		EnvironmentID:   applicationID[:colon],
		ApplicationName: applicationID[colon+1:],
	}, nil
}

// LooksSecret matches SettingsDiff.looksSecret.
func LooksSecret(key string) bool {
	u := strings.ToUpper(key)
	return strings.HasSuffix(u, "_AUTH") ||
		strings.HasSuffix(u, "_KEY") ||
		strings.Contains(u, "SECRET") ||
		strings.Contains(u, "TOKEN") ||
		strings.Contains(u, "PASSWORD") ||
		strings.Contains(u, "CREDENTIAL")
}

// KeptByDeployer matches SettingsDiff.keptByTheDeployer.
func KeptByDeployer(key string) bool {
	switch key {
	case "QITS_ENVIRONMENT",
		"QITS_APPLICATION",
		"QITS_VARIANT",
		"QITS_DOMAIN",
		"QITS_TRUST_ANCHORS",
		"QITS_PUBLIC_CLAIM_TABLE",
		"OTEL_RESOURCE_ATTRIBUTES",
		"QUARKUS_OTEL_RESOURCE_ATTRIBUTES",
		"OTEL_SERVICE_NAME",
		"QUARKUS_OTEL_SERVICE_NAME":
		return true
	}
	return strings.HasPrefix(key, "QITS_RESOURCE_") && !strings.HasSuffix(key, "_MOVE")
}

// LeavesWithItsResource is whether a resource key no binding states any more is removed by an
// update whose bindings are every resource the deployment declares (qits-5000): every
// QITS_RESOURCE_* key but the certificate's, whose retired PEM and KEY are removed regardless and
// whose serial stays.
func LeavesWithItsResource(key string) bool {
	return strings.HasPrefix(key, EnvResourcePrefix) && !strings.HasPrefix(key, EnvResourcePrefix+"CERTIFICATE_")
}

// RetiredCertificateKeys are removed by every update: the certificate is a swarm secret now.
var RetiredCertificateKeys = []string{"QITS_RESOURCE_CERTIFICATE_PEM", "QITS_RESOURCE_CERTIFICATE_KEY"}

// ImageTag matches PdDeployment.imageTag().
func ImageTag(version, commitSha *string) string {
	if version != nil && *version != "" {
		return *version
	}
	if commitSha != nil {
		return *commitSha
	}
	return ""
}

// FormatError ensures an error message is non-empty for the JSON envelope.
func FormatError(msg, fallback string) string {
	if strings.TrimSpace(msg) != "" {
		return msg
	}
	return fmt.Sprint(fallback)
}
