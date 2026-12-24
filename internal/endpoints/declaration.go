// Package endpoints reads the public endpoints that services declare in .config/qits/endpoints.yml
// and keeps which application has which (qits-5002). It exposes nothing. The path prefixes of
// public.yml, for the host public.qits.<domain>, are another table: package publicclaims.
package endpoints

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
)

const (
	maxEndpoints = 32
	maxPath      = 200
)

// Endpoint is one declared endpoint.
type Endpoint struct {
	// Kind is https, a path prefix on the public host of the application's project, or port, a
	// published port of the platform's host.
	Kind string `json:"kind"`
	// Target is the path prefix, /join, or the port with its protocol, 27812/udp.
	Target string `json:"target"`
	// Cookies are the cookies the endpoint may use, sorted. Other ones make it another endpoint.
	Cookies []string `json:"cookies,omitempty"`
	// ContainerPort is where a port leads, 0 while it is not known. Another one is the same
	// endpoint.
	ContainerPort int `json:"containerPort,omitempty"`
	// Refused is why this endpoint cannot be, whatever other applications declare.
	Refused string `json:"refused,omitempty"`
}

// PathOf is the file, or a variant's.
func PathOf(variant string) string {
	if variant != "" {
		return ".config/qits/endpoints." + variant + ".yml"
	}
	return ".config/qits/endpoints.yml"
}

type file struct {
	Version   *int     `yaml:"version"`
	Endpoints *[]entry `yaml:"endpoints"`
}

type entry struct {
	HTTPS   *string   `yaml:"https"`
	Port    *string   `yaml:"port"`
	Cookies *[]string `yaml:"cookies"`
}

var portForm = regexp.MustCompile(`^([1-9][0-9]{0,4})/(tcp|udp)$`)

// Parse reads a whole endpoints.yml. Anything it does not know refuses the file.
func Parse(raw, source string) ([]Endpoint, error) {
	fail := func(format string, args ...any) ([]Endpoint, error) {
		return nil, fmt.Errorf("%s: %s", source, fmt.Sprintf(format, args...))
	}
	dec := yaml.NewDecoder(bytes.NewReader([]byte(raw)))
	dec.KnownFields(true)
	var f file
	if err := dec.Decode(&f); err != nil && !errors.Is(err, io.EOF) {
		return fail("%s", strings.Join(strings.Fields(err.Error()), " "))
	}
	if err := dec.Decode(&yaml.Node{}); !errors.Is(err, io.EOF) {
		return fail("it has more than one document")
	}
	switch {
	case f.Version == nil:
		return fail("missing required `version: 1`")
	case *f.Version != 1:
		return fail("unsupported version %d", *f.Version)
	case f.Endpoints == nil:
		return fail("missing required `endpoints:`")
	case len(*f.Endpoints) > maxEndpoints:
		return fail("%d endpoints, at most %d", len(*f.Endpoints), maxEndpoints)
	}
	out := make([]Endpoint, 0, len(*f.Endpoints))
	var paths []publicclaims.DeclaredClaim
	ports, cookies := map[string]bool{}, map[string]bool{}
	for i, e := range *f.Endpoints {
		if (e.HTTPS == nil) == (e.Port == nil) {
			return fail("endpoint %d must have exactly one of `https` and `port`", i+1)
		}
		if e.Port != nil {
			if e.Cookies != nil {
				return fail("`cookies` on the port %s: only an https endpoint has cookies", *e.Port)
			}
			m := portForm.FindStringSubmatch(*e.Port)
			if m == nil {
				return fail("invalid port `%s`: it is <published port>/tcp or <published port>/udp", *e.Port)
			}
			if n, _ := strconv.Atoi(m[1]); n > 65535 {
				return fail("invalid port `%s`: at most 65535", *e.Port)
			}
			if ports[*e.Port] {
				return fail("duplicate port `%s`", *e.Port)
			}
			ports[*e.Port] = true
			out = append(out, Endpoint{Kind: apigen.DeclaredEndpointKindPort.String(), Target: *e.Port})
			continue
		}
		if len(*e.HTTPS) > maxPath {
			return fail("the path of endpoint %d is longer than %d characters", i+1, maxPath)
		}
		ep := Endpoint{Kind: apigen.DeclaredEndpointKindHttps.String(), Target: *e.HTTPS}
		if e.Cookies != nil {
			ep.Cookies = slices.Sorted(slices.Values(*e.Cookies))
		}
		for _, c := range ep.Cookies {
			cookies[c] = true
		}
		paths = append(paths, publicclaims.DeclaredClaim{Prefix: ep.Target, Cookies: ep.Cookies})
		out = append(out, ep)
	}
	// The rules of a path and of a cookie name are those of public.yml.
	if problem := publicclaims.ValidateClaims(paths); problem != "" {
		return fail("%s", problem)
	}
	if len(cookies) > publicclaims.MaxCookiesPerApplication {
		return fail("%d cookie names, at most %d per application", len(cookies), publicclaims.MaxCookiesPerApplication)
	}
	return out, nil
}

// matchPublishes refuses each port that the same release does not publish.
func matchPublishes(eps []Endpoint, publishes []spec.PublishSpec) {
	published := make([]string, 0, len(publishes))
	for _, p := range publishes {
		published = append(published, p.PortKey())
	}
	has := "it publishes nothing"
	if len(published) > 0 {
		has = "it publishes " + strings.Join(published, ", ")
	}
	for i := range eps {
		if eps[i].Kind == apigen.DeclaredEndpointKindPort.String() && !slices.Contains(published, eps[i].Target) {
			eps[i].Refused = fmt.Sprintf("%s matches no `publishes:` entry of the same release's deployments.yml: %s", eps[i].Target, has)
		}
	}
}

// overlaps reports whether two endpoints cannot both exist where they compete.
func (e Endpoint) overlaps(o Endpoint) bool {
	if e.Kind != o.Kind {
		return false
	}
	if e.Kind == apigen.DeclaredEndpointKindPort.String() {
		return e.Target == o.Target
	}
	return publicclaims.Overlaps(e.Target, o.Target)
}
