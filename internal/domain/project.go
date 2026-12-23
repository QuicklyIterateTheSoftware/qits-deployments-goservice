package domain

import "strings"

// PlatformProject is the slug of the platform's own project. Its names never carry an environment:
// every platform address is https://<host>.qits.<domain> (RequirePlatformDomain).
const PlatformProject = "qits"

// LandingHost is the host label of the service that sits at its project's own domain.
const LandingHost = "landing"

// Project is what the names of a project's services are composed from.
type Project struct {
	Slug string
	// Environments: the names carry the environment. True unless the project's project.yml states
	// `supports_environments: false`.
	Environments bool
}

// Host is the name of the service with host label in environment env under domain, composed as
// qits-dns does (internal/records): <label>.[<env>.]<project>.<domain>, and the project's own
// [<env>.]<project>.<domain> for the label `landing`. "" when any part is missing.
func (p Project) Host(env, label, domain string) string {
	env, label, domain = strings.TrimSpace(env), strings.TrimSpace(label), strings.TrimSpace(domain)
	if p.Slug == "" || label == "" || domain == "" || p.Environments && env == "" {
		return ""
	}
	name := p.Slug + "." + domain
	if p.Environments {
		name = env + "." + name
	}
	if label != LandingHost {
		name = label + "." + name
	}
	return name
}
