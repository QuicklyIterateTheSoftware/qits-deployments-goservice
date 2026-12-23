// Package names answers which DNS names a project has: the format every name source answers
// (docs/name-sources.md, qits-4981), and this deployer as one source of it.
package names

import (
	"encoding/json"
	"net/http"
	"strconv"
)

// Where the deployer answers. Neither takes a credential.
const (
	// Path is the source of the deployed services' names (Deployed).
	Path = "/deployments/api/names"
	// PublicPath is the source of the projects' public hosts (publicingress.Service).
	PublicPath = "/deployments/api/public-names"
)

// The exposures of a name.
const (
	Public  = "public"
	Private = "private"
)

// List is every name one source has for one project. It is always the whole list: what is not in it
// is removed.
type List struct {
	Project string `json:"project"`
	Names   []Name `json:"names"`
}

// Name is one name. Name is relative to the project's own domain, which is "@".
type Name struct {
	Name     string `json:"name"`
	Exposure string `json:"exposure"`
	Target   Target `json:"target"`
}

// Target is what a name answers. Exactly one member is set.
type Target struct {
	// Addresses are IPv4 and IPv6 literals.
	Addresses []string `json:"addresses,omitempty"`
	// Service is the name of a deployed service on the private network, whose current address the
	// name answers.
	Service string `json:"service,omitempty"`
	// CNAME is a full name without the trailing dot. It may lie outside the project.
	CNAME string `json:"cname,omitempty"`
}

// The codes of an answer that is no list.
const (
	CodeInvalidRequest = "invalid-request"
	CodeUnknownProject = "unknown-project"
	CodeUnavailable    = "unavailable"
)

// Error is an answer that is no list. It says nothing about the names.
type Error struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *Error) Error() string { return e.Message }

// WriteList answers l.
func WriteList(w http.ResponseWriter, l List) {
	if l.Names == nil {
		l.Names = []Name{}
	}
	write(w, http.StatusOK, l)
}

// WriteError answers e with the status of its code.
func WriteError(w http.ResponseWriter, e *Error) {
	status := http.StatusServiceUnavailable
	switch e.Code {
	case CodeInvalidRequest:
		status = http.StatusBadRequest
	case CodeUnknownProject:
		status = http.StatusNotFound
	}
	write(w, status, e)
}

// write states the length, so that an answer cut short is seen as one.
func write(w http.ResponseWriter, status int, body any) {
	raw, err := json.Marshal(body)
	if err != nil {
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}
