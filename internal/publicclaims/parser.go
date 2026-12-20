// Package publicclaims implements .config/qits/public.yml parsing, claim table derivation,
// cookie limit enforcement, PublicNameRollout, and PublishOwners matching qits-deployments-service.
package publicclaims

import (
	"fmt"
	"regexp"
	"strings"
)

var (
	prefixRe = regexp.MustCompile(`^(/[a-z0-9][a-z0-9._-]*)+$`)
	cookieRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,31}$`)

	reservedPrefixes = []string{
		"/", "/q", "/.well-known", "/auth", "/idp",
		"/authorize", "/token", "/oauth", "/oauth2", "/oidc",
	}
	platformCookies = map[string]bool{
		"qits-session":        true,
		"qits-device":         true,
		"qits-sid":            true,
		"--host-qits-device":  true,
		"__host-qits-device":  true,
	}
)

// DeclaredClaim is one parsed claim from .config/qits/public.yml.
type DeclaredClaim struct {
	Prefix  string   `json:"prefix"`
	Cookies []string `json:"cookies,omitempty"`
}

// Overlaps reports whether two path prefixes collide on qits-public.
func Overlaps(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

// Parse parses .config/qits/public[.variant].yml strictly matching PublicDeclarationParser.
func Parse(raw, source string) ([]DeclaredClaim, error) {
	lines := strings.Split(strings.ReplaceAll(raw, "\r\n", "\n"), "\n")
	seenVersion := false
	seenClaims := false
	inClaims := false
	var claims []DeclaredClaim
	var cur *DeclaredClaim
	seenCookiesOnCur := false

	for i, line := range lines {
		lineNo := i + 1
		if strings.ContainsRune(line, '\t') {
			return nil, fmt.Errorf("%s:%d: tabs are not allowed", source, lineNo)
		}
		stripped := stripComment(line)
		trimmed := strings.TrimSpace(stripped)
		if trimmed == "" || trimmed == "---" {
			continue
		}
		indent := len(stripped) - len(strings.TrimLeft(stripped, " "))
		if indent == 0 {
			inClaims = false
			cur = nil
			k, v, ok := strings.Cut(trimmed, ":")
			if !ok {
				return nil, fmt.Errorf("%s:%d: expected key: value", source, lineNo)
			}
			k = strings.TrimSpace(k)
			v = unquote(strings.TrimSpace(v))
			switch k {
			case "version":
				if seenVersion {
					return nil, fmt.Errorf("%s:%d: duplicate `version`", source, lineNo)
				}
				seenVersion = true
				if v != "1" {
					return nil, fmt.Errorf("%s:%d: unsupported public.yml version %q", source, lineNo, v)
				}
			case "claims":
				if seenClaims {
					return nil, fmt.Errorf("%s:%d: duplicate `claims`", source, lineNo)
				}
				seenClaims = true
				if v == "[]" {
					continue
				}
				if v != "" {
					return nil, fmt.Errorf("%s:%d: `claims` must be a block list or []", source, lineNo)
				}
				inClaims = true
			default:
				return nil, fmt.Errorf("%s:%d: unknown key %q", source, lineNo, k)
			}
			continue
		}

		if !inClaims {
			return nil, fmt.Errorf("%s:%d: unexpected indented line outside `claims:`", source, lineNo)
		}
		if strings.HasPrefix(trimmed, "- ") {
			rest := strings.TrimSpace(strings.TrimPrefix(trimmed, "- "))
			k, v, ok := strings.Cut(rest, ":")
			if !ok || strings.TrimSpace(k) != "prefix" {
				return nil, fmt.Errorf("%s:%d: each claim must start with `- prefix: <prefix>`", source, lineNo)
			}
			claims = append(claims, DeclaredClaim{Prefix: unquote(strings.TrimSpace(v))})
			cur = &claims[len(claims)-1]
			seenCookiesOnCur = false
			continue
		}
		if cur == nil {
			return nil, fmt.Errorf("%s:%d: expected `- prefix:` item", source, lineNo)
		}
		k, v, ok := strings.Cut(trimmed, ":")
		if !ok {
			return nil, fmt.Errorf("%s:%d: expected key: value", source, lineNo)
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if k != "cookies" {
			return nil, fmt.Errorf("%s:%d: unknown claim key %q (only `prefix` and `cookies` allowed)", source, lineNo, k)
		}
		if seenCookiesOnCur {
			return nil, fmt.Errorf("%s:%d: duplicate `cookies` on claim %q", source, lineNo, cur.Prefix)
		}
		seenCookiesOnCur = true
		if !strings.HasPrefix(v, "[") || !strings.HasSuffix(v, "]") {
			return nil, fmt.Errorf("%s:%d: `cookies` must be a flow list [a, b] or []", source, lineNo)
		}
		inner := strings.TrimSpace(v[1 : len(v)-1])
		if inner != "" {
			for _, part := range strings.Split(inner, ",") {
				cur.Cookies = append(cur.Cookies, unquote(strings.TrimSpace(part)))
			}
		}
	}

	if !seenVersion {
		return nil, fmt.Errorf("%s: missing required `version: 1`", source)
	}
	if !seenClaims {
		return nil, fmt.Errorf("%s: missing required `claims:`", source)
	}
	if prob := ValidateClaims(claims); prob != "" {
		return nil, fmt.Errorf("%s: %s", source, prob)
	}
	return claims, nil
}

// ValidateClaims validates prefixes, reserved paths, uniqueness, and cookie names.
func ValidateClaims(claims []DeclaredClaim) string {
	seenPrefixes := map[string]bool{}
	for _, c := range claims {
		if !prefixRe.MatchString(c.Prefix) {
			return fmt.Sprintf("invalid public prefix %q", c.Prefix)
		}
		if seenPrefixes[c.Prefix] {
			return fmt.Sprintf("duplicate public prefix %q", c.Prefix)
		}
		seenPrefixes[c.Prefix] = true
		for _, res := range reservedPrefixes {
			if res == "/" {
				if c.Prefix == "/" {
					return "prefix `/` is reserved"
				}
			} else if c.Prefix == res || strings.HasPrefix(c.Prefix, res+"/") {
				return fmt.Sprintf("prefix %q overlaps reserved prefix %q", c.Prefix, res)
			}
		}
		seenCookies := map[string]bool{}
		for _, ck := range c.Cookies {
			if !cookieRe.MatchString(ck) {
				return fmt.Sprintf("invalid cookie name %q on %q", ck, c.Prefix)
			}
			if seenCookies[ck] {
				return fmt.Sprintf("duplicate cookie name %q on %q", ck, c.Prefix)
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

func stripComment(line string) string {
	trimmed := strings.TrimLeft(line, " ")
	if strings.HasPrefix(trimmed, "#") {
		return ""
	}
	if idx := strings.Index(line, " #"); idx >= 0 {
		return line[:idx]
	}
	return line
}

func unquote(s string) string {
	if len(s) >= 2 && ((s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'')) {
		return s[1 : len(s)-1]
	}
	return s
}
