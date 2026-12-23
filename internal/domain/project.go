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
	name, domain := p.Name(env, label), strings.TrimSpace(domain)
	switch {
	case p.Slug == "" || name == "" || domain == "":
		return ""
	case name == OwnDomain:
		return p.Slug + "." + domain
	}
	return name + "." + p.Slug + "." + domain
}

// OwnDomain is the project's own domain as a name relative to the project.
const OwnDomain = "@"

// Name is Host relative to the project's domain: api, api.dev, or OwnDomain. "" when a part is
// missing.
func (p Project) Name(env, label string) string {
	env, label = strings.TrimSpace(env), strings.TrimSpace(label)
	var parts []string
	if label == "" || p.Environments && env == "" {
		return ""
	}
	if label != LandingHost {
		parts = append(parts, label)
	}
	if p.Environments {
		parts = append(parts, env)
	}
	if len(parts) == 0 {
		return OwnDomain
	}
	return strings.Join(parts, ".")
}
