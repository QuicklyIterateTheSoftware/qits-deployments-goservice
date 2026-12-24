// Package names answers which DNS names a project has: the format every name source answers
// (docs/name-sources.md, qits-4981), and this deployer as one source of it.
package names

import "qits.wohlben.eu/qits-deployments-goservice/internal/apigen"

// Where the deployer answers. Neither takes a credential.
const (
	// Path is the source of the deployed services' names (Deployed).
	Path = "/deployments/api/names"
	// PublicPath is the source of the projects' public hosts (publicingress.Service).
	PublicPath = "/deployments/api/public-names"
)

// List is every name one source has for one project. It is always the whole list: what is not in it
// is removed.
type List struct {
	Project string
	Names   []Name
}

// Name is one name. Name is relative to the project's own domain, which is "@".
type Name struct {
	Name     string
	Exposure apigen.SourcedNameExposure
	Target   Target
}

// Target is what a name answers. Exactly one member is set.
type Target struct {
	// Addresses are IPv4 and IPv6 literals.
	Addresses []string
	// Service is the name of a deployed service on the private network, whose current address the
	// name answers.
	Service string
	// CNAME is a full name without the trailing dot. It may lie outside the project.
	CNAME string
}

// Error is an answer that is no list. It says nothing about the names.
type Error struct {
	Code    apigen.NameSourceErrorCode
	Message string
}

func (e *Error) Error() string { return e.Message }
