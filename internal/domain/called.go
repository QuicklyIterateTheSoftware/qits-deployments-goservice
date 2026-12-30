package domain

import "fmt"

// Called is a service that this deployer itself calls, at Host. The zero value is none.
type Called struct {
	Service string // its name in the swarm
	Host    string
}

// Keep is nil unless service is the called one and, with label in environment env of project, has another name
// than Host. Whoever calls it there would get a 421 then, and what would mend that goes through it (qits-5916).
func (c Called) Keep(service string, project Project, env, label, domain string) error {
	if c.Service == "" || service != c.Service {
		return nil
	}
	host := project.Host(env, label, domain)
	if host == c.Host {
		return nil
	}
	if host == "" {
		host = "no host"
	}
	mend := fmt.Sprintf("correct `host` in its .config/qits/deployments.yml, which is %q, or the project that it is released in, which is %s", label, project.Slug)
	other := project
	other.Environments = !project.Environments
	if other.Host(env, label, domain) == c.Host {
		mend = fmt.Sprintf("set `supports_environments: %t` in .config/qits/project.yml of the wrapper repository of the project %s, and wait until qits-projects has announced it", other.Environments, project.Slug)
	}
	return fmt.Errorf("%s would serve %s, but qits-deployments and the agents call it at https://%s: %s", service, host, c.Host, mend)
}
