package endpoints

import (
	"fmt"
	"regexp"
	"strings"
)

const (
	MaxCookiesPerApplication = 4
)

// MaxCookiesTotal is the cookie-name budget across all public hosts in an environment.
var MaxCookiesTotal = 31

// The access of a path (qits-5197): open answers anybody, key only a request with a valid download
// key. A path that no claim covers is key on the entries.
const (
	AccessOpen = "open"
	AccessKey  = "key"
)

var (
	prefixRe = regexp.MustCompile(`^(/[a-z0-9][a-z0-9._-]*)+$`)
	cookieRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,31}$`)

	reservedPrefixes = []string{
		"/", "/q", "/.well-known", "/auth", "/idp",
		"/authorize", "/token", "/oauth", "/oauth2", "/oidc",
	}
	platformCookies = map[string]bool{
		"qits-session":       true,
		"qits-device":        true,
		"qits-sid":           true,
		"--host-qits-device": true,
		"__host-qits-device": true,
	}
)

// ValidAccess reports whether a is an access a file may declare.
func ValidAccess(a string) bool { return a == AccessOpen || a == AccessKey }

// NarrowerAccess is the narrower of two accesses: key when either is.
func NarrowerAccess(a, b string) string {
	if a == AccessKey || b == AccessKey {
		return AccessKey
	}
	return AccessOpen
}

// Overlaps reports whether two path prefixes collide on a public host.
func Overlaps(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

type pathRule struct {
	prefix  string
	cookies []string
}

// validatePaths validates prefixes, reserved paths, uniqueness, and cookie names. Nested prefixes
// of one file are fine, also with another access: the ingress takes the longest one.
func validatePaths(paths []pathRule) string {
	seenPrefixes := map[string]bool{}
	for _, c := range paths {
		if !prefixRe.MatchString(c.prefix) {
			return fmt.Sprintf("invalid public prefix %q", c.prefix)
		}
		if seenPrefixes[c.prefix] {
			return fmt.Sprintf("duplicate public prefix %q", c.prefix)
		}
		seenPrefixes[c.prefix] = true
		for _, res := range reservedPrefixes {
			if res == "/" {
				if c.prefix == "/" {
					return "prefix `/` is reserved"
				}
			} else if c.prefix == res || strings.HasPrefix(c.prefix, res+"/") {
				return fmt.Sprintf("prefix %q overlaps reserved prefix %q", c.prefix, res)
			}
		}
		seenCookies := map[string]bool{}
		for _, ck := range c.cookies {
			if !cookieRe.MatchString(ck) {
				return fmt.Sprintf("invalid cookie name %q on %q", ck, c.prefix)
			}
			if seenCookies[ck] {
				return fmt.Sprintf("duplicate cookie name %q on %q", ck, c.prefix)
			}
			seenCookies[ck] = true
			norm := strings.ReplaceAll(strings.ToLower(ck), "_", "-")
			if platformCookies[norm] || strings.EqualFold(ck, "__Host-qits-device") {
				return fmt.Sprintf("cookie name %q is reserved for platform login", ck)
			}
		}
	}
	return ""
}
