// Package egress implements .config/qits/egress.yml parsing, grant table derivation,
// pushing to qits-egress, and secret-change redeploys matching qits-deployments-service.
package egress

import (
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

var (
	egressNameRe   = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)
	platformLblRe  = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)
	secretNameRe   = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,63}$`)
	headerNameRe   = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9-]{0,63}$`)
	cookieNameRe   = regexp.MustCompile("^[A-Za-z0-9!#$%&'*+.^_`|~-]{1,64}$")
	basicUserRe    = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
	projectSlugRe  = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	tokenOwnerRe   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	tokenExpiresRe = regexp.MustCompile(`^[1-9][0-9]{0,2}$`)
	tokenPermRe    = regexp.MustCompile(`^[a-z][a-z0-9_]*:(read|write|admin)$`)
	allowedMethods = map[string]bool{
		"GET": true, "HEAD": true, "POST": true, "PUT": true,
		"PATCH": true, "DELETE": true, "OPTIONS": true, "CONNECT": true,
	}
	allowedTokenProviders = map[string]bool{
		"github": true, "hetzner": true, "other": true,
	}
)

// TokenMetadata is optional token-creation metadata declared alongside an external HTTPS route (qits-5777).
type TokenMetadata struct {
	Provider    *string  `json:"provider,omitempty"`
	Owner       *string  `json:"owner,omitempty"`
	Name        *string  `json:"name,omitempty"`
	Description *string  `json:"description,omitempty"`
	ExpiresIn   *int32   `json:"expiresIn,omitempty"`
	Permissions []string `json:"permissions,omitempty"`
	URL         *string  `json:"url,omitempty"`
	Note        *string  `json:"note,omitempty"`
}

// Route is one parsed route from .config/qits/egress.yml.
type Route struct {
	Name           string         `json:"name"`
	Target         string         `json:"target"`
	Secret         *string        `json:"secret"`
	Inject         *string        `json:"inject"`
	Methods        []string       `json:"methods"`
	ForApplication *string        `json:"forApplication,omitempty"`
	Probe          *string        `json:"probe,omitempty"`
	Token          *TokenMetadata `json:"token,omitempty"`
}

// ParseApplication parses an application's .config/qits/egress[.variant].yml.
func ParseApplication(raw, source string) ([]Route, error) {
	return parseEgress(raw, source, false, "")
}

// ParseProject parses a project wrapper's .config/qits/egress.yml, rewriting secret names
// to PROJECT_<UPPER_SNAKE_SLUG>_<secret>.
func ParseProject(raw, source, projectSlug string) ([]Route, error) {
	if !projectSlugRe.MatchString(projectSlug) {
		return nil, fmt.Errorf("%s: invalid project slug %q", source, projectSlug)
	}
	return parseEgress(raw, source, true, projectSlug)
}

type rawRoute struct {
	lineNo        int
	keyCol        int // the column of its first key; its other keys line up under it
	fields        map[string]string
	methods       []string
	hasMethods    bool
	hasToken      bool
	tokenLineNo   int
	tokenCol      int // the column of the first key under token:; -1 until seen
	tokenFields   map[string]string
	tokenPerms    []string
	hasTokenPerms bool
}

func parseEgress(raw, source string, isProject bool, projectSlug string) ([]Route, error) {
	lines := strings.Split(strings.ReplaceAll(raw, "\r\n", "\n"), "\n")
	seenDoc := false
	seenVersion := false
	seenRoutes := false
	inRoutes := false
	inMethods := false
	inToken := false
	inTokenPerms := false
	itemCol := -1 // the column of the first route's dash; every other lines up with it

	var rawRoutes []*rawRoute
	var cur *rawRoute

	for i, line := range lines {
		lineNo := i + 1
		// Check tabs in indentation.
		indent := 0
		for indent < len(line) && (line[indent] == ' ' || line[indent] == '\t') {
			if line[indent] == '\t' {
				return nil, fmt.Errorf("%s:%d: a tab in the indentation — indent with spaces", source, lineNo)
			}
			indent++
		}
		stripped := stripYAMLComment(line)
		trimmed := strings.TrimSpace(stripped)
		if trimmed == "" {
			continue
		}
		if !seenDoc && trimmed == "---" {
			seenDoc = true
			continue
		}
		seenDoc = true

		if strings.HasPrefix(trimmed, "&") || strings.HasPrefix(trimmed, "*") || trimmed == "|" || trimmed == ">" || strings.HasPrefix(trimmed, "{") {
			return nil, fmt.Errorf("%s:%d: unsupported YAML construct %q", source, lineNo, trimmed)
		}

		if indent == 0 {
			inMethods = false
			inToken = false
			inTokenPerms = false
			inRoutes = false
			k, v, ok := strings.Cut(trimmed, ":")
			if !ok {
				return nil, fmt.Errorf("%s:%d: expected key: value", source, lineNo)
			}
			k = strings.TrimSpace(k)
			v = unquoteYAML(strings.TrimSpace(v))
			switch k {
			case "version":
				if seenVersion {
					return nil, fmt.Errorf("%s:%d: duplicate key `version`", source, lineNo)
				}
				seenVersion = true
				if v != "1" {
					return nil, fmt.Errorf("%s:%d: unsupported egress.yml version %q (expected 1)", source, lineNo, v)
				}
			case "routes":
				if seenRoutes {
					return nil, fmt.Errorf("%s:%d: duplicate key `routes`", source, lineNo)
				}
				seenRoutes = true
				if v == "[]" {
					continue
				}
				if v != "" {
					return nil, fmt.Errorf("%s:%d: `routes` must be a block list or []", source, lineNo)
				}
				inRoutes = true
			default:
				return nil, fmt.Errorf("%s:%d: unknown top-level key %q", source, lineNo, k)
			}
			continue
		}

		if !inRoutes {
			return nil, fmt.Errorf("%s:%d: unexpected indented line outside `routes:`", source, lineNo)
		}

		if inTokenPerms && cur != nil && cur.tokenCol >= 0 && indent > cur.tokenCol {
			if !strings.HasPrefix(trimmed, "- ") {
				return nil, fmt.Errorf("%s:%d: expected `- ` list item under `token.permissions`", source, lineNo)
			}
			p := unquoteYAML(strings.TrimSpace(strings.TrimPrefix(trimmed, "- ")))
			cur.tokenPerms = append(cur.tokenPerms, p)
			continue
		}
		inTokenPerms = false

		if inToken && cur != nil && indent > cur.keyCol {
			if cur.tokenCol < 0 {
				if strings.HasPrefix(trimmed, "- ") || trimmed == "-" {
					return nil, fmt.Errorf("%s:%d: expected key: value under `token:`", source, lineNo)
				}
				cur.tokenCol = indent
			}
			if indent != cur.tokenCol {
				return nil, fmt.Errorf("%s:%d: unexpected indentation: `token` keys must line up under its first key", source, lineNo)
			}
			if err := addTokenKV(cur, trimmed, source, lineNo, &inTokenPerms); err != nil {
				return nil, err
			}
			continue
		}
		inToken = false

		if inMethods && cur != nil && indent > cur.keyCol && strings.HasPrefix(trimmed, "- ") {
			m := unquoteYAML(strings.TrimSpace(strings.TrimPrefix(trimmed, "- ")))
			cur.methods = append(cur.methods, m)
			continue
		}
		inMethods = false

		if strings.HasPrefix(trimmed, "- ") || trimmed == "-" {
			if itemCol < 0 {
				itemCol = indent
			}
			if indent != itemCol {
				return nil, fmt.Errorf("%s:%d: a route entry must line up with the first one", source, lineNo)
			}
			rest := strings.TrimSpace(trimmed[1:])
			if rest == "" {
				return nil, fmt.Errorf("%s:%d: a route entry starts with its first key: `- name: ...`", source, lineNo)
			}
			cur = &rawRoute{
				lineNo:      lineNo,
				keyCol:      indent + strings.Index(trimmed, rest),
				fields:      map[string]string{},
				tokenCol:    -1,
				tokenFields: map[string]string{},
			}
			rawRoutes = append(rawRoutes, cur)
			if err := addRouteKV(cur, rest, source, lineNo, &inMethods, &inToken); err != nil {
				return nil, err
			}
			continue
		}
		if cur == nil {
			return nil, fmt.Errorf("%s:%d: expected `- ` list item under `routes:`", source, lineNo)
		}
		if indent != cur.keyCol {
			return nil, fmt.Errorf("%s:%d: unexpected indentation: a route's keys line up under its first key", source, lineNo)
		}
		if err := addRouteKV(cur, trimmed, source, lineNo, &inMethods, &inToken); err != nil {
			return nil, err
		}
	}

	if !seenVersion {
		return nil, fmt.Errorf("%s: missing required `version: 1`", source)
	}

	seenRouteNames := map[string]bool{}
	out := make([]Route, 0, len(rawRoutes))
	for _, rr := range rawRoutes {
		name := rr.fields["name"]
		if !egressNameRe.MatchString(name) {
			return nil, fmt.Errorf("%s:%d: invalid route name %q", source, rr.lineNo, name)
		}
		if seenRouteNames[name] {
			return nil, fmt.Errorf("%s:%d: duplicate route name %q", source, rr.lineNo, name)
		}
		seenRouteNames[name] = true

		target := rr.fields["target"]
		if target == "" {
			return nil, fmt.Errorf("%s:%d: route %q missing `target`", source, rr.lineNo, name)
		}
		secretVal, hasSecret := rr.fields["secret"]
		injectVal, hasInject := rr.fields["inject"]
		probeVal, hasProbe := rr.fields["probe"]

		var secretPtr, injectPtr, probePtr *string
		var tokenPtr *TokenMetadata
		if strings.HasPrefix(target, "platform:") {
			if isProject {
				return nil, fmt.Errorf("%s:%d: platform target %q is not allowed in project egress.yml", source, rr.lineNo, target)
			}
			lbl := strings.TrimPrefix(target, "platform:")
			if !platformLblRe.MatchString(lbl) {
				return nil, fmt.Errorf("%s:%d: invalid platform target label %q", source, rr.lineNo, lbl)
			}
			if hasSecret || hasInject {
				return nil, fmt.Errorf("%s:%d: platform target %q must not declare secret or inject", source, rr.lineNo, target)
			}
			if hasProbe || rr.hasToken {
				return nil, fmt.Errorf("%s:%d: platform target %q must not declare probe or token", source, rr.lineNo, target)
			}
		} else {
			u, err := url.Parse(target)
			if err != nil || u.Scheme != "https" || u.Hostname() == "" || !validPort(u.Port()) || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
				return nil, fmt.Errorf("%s:%d: target %q must be https://<host>[:port][/path] with no userinfo/query/fragment", source, rr.lineNo, target)
			}
			if !hasSecret || !hasInject {
				return nil, fmt.Errorf("%s:%d: https target %q requires both `secret` and `inject`", source, rr.lineNo, target)
			}
			if !secretNameRe.MatchString(secretVal) {
				return nil, fmt.Errorf("%s:%d: invalid secret name %q", source, rr.lineNo, secretVal)
			}
			if isProject {
				prefix := "PROJECT_" + strings.ToUpper(strings.ReplaceAll(projectSlug, "-", "_")) + "_"
				secretVal = prefix + secretVal
			} else if strings.HasPrefix(secretVal, "PROJECT_") {
				return nil, fmt.Errorf("%s:%d: application secret %q cannot start with PROJECT_", source, rr.lineNo, secretVal)
			}
			if err := validateInject(injectVal); err != nil {
				return nil, fmt.Errorf("%s:%d: %w", source, rr.lineNo, err)
			}
			sCopy := secretVal
			iCopy := injectVal
			secretPtr = &sCopy
			injectPtr = &iCopy

			if hasProbe {
				if err := validateProbe(probeVal); err != nil {
					return nil, fmt.Errorf("%s:%d: %w", source, rr.lineNo, err)
				}
				pCopy := probeVal
				probePtr = &pCopy
			}
			if rr.hasToken {
				tok, err := validateToken(rr)
				if err != nil {
					return nil, fmt.Errorf("%s:%d: %w", source, rr.tokenLineNo, err)
				}
				tokenPtr = tok
			}
		}

		if len(rr.methods) == 0 {
			return nil, fmt.Errorf("%s:%d: route %q requires at least one method", source, rr.lineNo, name)
		}
		seenM := map[string]bool{}
		methods := make([]string, 0, len(rr.methods))
		for _, m := range rr.methods {
			if !allowedMethods[m] {
				return nil, fmt.Errorf("%s:%d: unsupported HTTP method %q", source, rr.lineNo, m)
			}
			if seenM[m] {
				return nil, fmt.Errorf("%s:%d: duplicate HTTP method %q", source, rr.lineNo, m)
			}
			seenM[m] = true
			methods = append(methods, m)
		}
		slices.Sort(methods)

		var forAppPtr *string
		if forVal, hasFor := rr.fields["for"]; hasFor {
			if !isProject {
				return nil, fmt.Errorf("%s:%d: `for` is only allowed in project egress.yml", source, rr.lineNo)
			}
			if !strings.HasPrefix(forVal, "application:") {
				return nil, fmt.Errorf("%s:%d: `for` must be application:<app>", source, rr.lineNo)
			}
			app := strings.TrimPrefix(forVal, "application:")
			if !egressNameRe.MatchString(app) {
				return nil, fmt.Errorf("%s:%d: invalid `for` application %q", source, rr.lineNo, app)
			}
			forAppPtr = &app
		}

		out = append(out, Route{
			Name:           name,
			Target:         target,
			Secret:         secretPtr,
			Inject:         injectPtr,
			Methods:        methods,
			ForApplication: forAppPtr,
			Probe:          probePtr,
			Token:          tokenPtr,
		})
	}
	return out, nil
}

func addRouteKV(cur *rawRoute, text, source string, lineNo int, inMethods, inToken *bool) error {
	k, v, ok := strings.Cut(text, ":")
	if !ok {
		return fmt.Errorf("%s:%d: expected key: value in route", source, lineNo)
	}
	k = strings.TrimSpace(k)
	v = strings.TrimSpace(v)
	switch k {
	case "name", "target", "secret", "inject", "for", "probe":
		if _, dup := cur.fields[k]; dup {
			return fmt.Errorf("%s:%d: duplicate route key %q", source, lineNo, k)
		}
		cur.fields[k] = unquoteYAML(v)
	case "methods":
		if cur.hasMethods {
			return fmt.Errorf("%s:%d: duplicate route key `methods`", source, lineNo)
		}
		cur.hasMethods = true
		if v == "" {
			*inMethods = true
			return nil
		}
		if strings.HasPrefix(v, "[") && strings.HasSuffix(v, "]") {
			inner := strings.TrimSpace(v[1 : len(v)-1])
			if inner != "" {
				for _, part := range strings.Split(inner, ",") {
					cur.methods = append(cur.methods, unquoteYAML(strings.TrimSpace(part)))
				}
			}
			return nil
		}
		return fmt.Errorf("%s:%d: invalid methods list %q", source, lineNo, v)
	case "token":
		if cur.hasToken {
			return fmt.Errorf("%s:%d: duplicate route key `token`", source, lineNo)
		}
		if v != "" {
			return fmt.Errorf("%s:%d: `token` must be a nested mapping", source, lineNo)
		}
		cur.hasToken = true
		cur.tokenLineNo = lineNo
		*inToken = true
	default:
		return fmt.Errorf("%s:%d: unknown route key %q", source, lineNo, k)
	}
	return nil
}

func addTokenKV(cur *rawRoute, text, source string, lineNo int, inTokenPerms *bool) error {
	k, v, ok := strings.Cut(text, ":")
	if !ok {
		return fmt.Errorf("%s:%d: expected key: value under `token:`", source, lineNo)
	}
	k = strings.TrimSpace(k)
	v = strings.TrimSpace(v)
	switch k {
	case "provider", "owner", "name", "description", "expires_in", "url", "note":
		if _, dup := cur.tokenFields[k]; dup {
			return fmt.Errorf("%s:%d: duplicate token key %q", source, lineNo, k)
		}
		cur.tokenFields[k] = unquoteYAML(v)
	case "permissions":
		if cur.hasTokenPerms {
			return fmt.Errorf("%s:%d: duplicate token key `permissions`", source, lineNo)
		}
		cur.hasTokenPerms = true
		if v == "" {
			*inTokenPerms = true
			return nil
		}
		if strings.HasPrefix(v, "[") && strings.HasSuffix(v, "]") {
			inner := strings.TrimSpace(v[1 : len(v)-1])
			if inner != "" {
				for _, part := range strings.Split(inner, ",") {
					cur.tokenPerms = append(cur.tokenPerms, unquoteYAML(strings.TrimSpace(part)))
				}
			}
			return nil
		}
		return fmt.Errorf("%s:%d: invalid token permissions list %q", source, lineNo, v)
	default:
		return fmt.Errorf("%s:%d: unknown token key %q", source, lineNo, k)
	}
	return nil
}

func validateProbe(p string) error {
	if p == "" || len(p) > 512 {
		return fmt.Errorf("invalid probe path %q: must be a non-empty relative path starting with /", p)
	}
	if !strings.HasPrefix(p, "/") || strings.HasPrefix(p, "//") {
		return fmt.Errorf("invalid probe path %q: must start with a single /", p)
	}
	if hasControlChar(p) || strings.ContainsAny(p, " \t\\#") {
		return fmt.Errorf("invalid probe path %q: must not contain whitespace, control characters, backslashes, or fragments", p)
	}
	u, err := url.Parse(p)
	if err != nil || u.Scheme != "" || u.Host != "" || u.User != nil || u.Fragment != "" {
		return fmt.Errorf("invalid probe path %q: must be a relative path with no scheme, host, userinfo, or fragment", p)
	}
	rawPath, _, _ := strings.Cut(p, "?")
	if strings.Contains(rawPath, "..") || !safeProbePath(rawPath) || !safeProbePath(u.Path) {
		return fmt.Errorf("invalid probe path %q: must not contain `..` or dot segments", p)
	}
	return nil
}

func safeProbePath(p string) bool {
	for _, seg := range strings.Split(p, "/") {
		norm := strings.ReplaceAll(strings.ReplaceAll(seg, "%2e", "."), "%2E", ".")
		if norm == "." || norm == ".." {
			return false
		}
	}
	return true
}

func validateToken(rr *rawRoute) (*TokenMetadata, error) {
	if len(rr.tokenFields) == 0 && !rr.hasTokenPerms {
		return nil, fmt.Errorf("`token` must declare at least one field")
	}
	tok := &TokenMetadata{}
	if v, ok := rr.tokenFields["provider"]; ok {
		if !allowedTokenProviders[v] {
			return nil, fmt.Errorf("invalid token provider %q (expected github, hetzner, or other)", v)
		}
		cp := v
		tok.Provider = &cp
	}
	if v, ok := rr.tokenFields["owner"]; ok {
		if !tokenOwnerRe.MatchString(v) {
			return nil, fmt.Errorf("invalid token owner %q", v)
		}
		cp := v
		tok.Owner = &cp
	}
	if v, ok := rr.tokenFields["name"]; ok {
		if v == "" || len(v) > 128 || hasControlChar(v) {
			return nil, fmt.Errorf("invalid token name %q", v)
		}
		cp := v
		tok.Name = &cp
	}
	if v, ok := rr.tokenFields["description"]; ok {
		if v == "" || len(v) > 256 || hasControlChar(v) {
			return nil, fmt.Errorf("invalid token description %q", v)
		}
		cp := v
		tok.Description = &cp
	}
	if v, ok := rr.tokenFields["expires_in"]; ok {
		if !tokenExpiresRe.MatchString(v) {
			return nil, fmt.Errorf("invalid token expires_in %q (expected integer 1..366)", v)
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 366 {
			return nil, fmt.Errorf("invalid token expires_in %q (expected integer 1..366)", v)
		}
		val := int32(n)
		tok.ExpiresIn = &val
	}
	if rr.hasTokenPerms {
		if len(rr.tokenPerms) == 0 {
			return nil, fmt.Errorf("token `permissions` requires at least one permission")
		}
		seenKey := map[string]bool{}
		perms := make([]string, 0, len(rr.tokenPerms))
		for _, p := range rr.tokenPerms {
			if !tokenPermRe.MatchString(p) {
				return nil, fmt.Errorf("invalid token permission %q (expected <scope>:<read|write|admin>)", p)
			}
			permKey, _, _ := strings.Cut(p, ":")
			if seenKey[permKey] {
				return nil, fmt.Errorf("duplicate token permission %q", permKey)
			}
			seenKey[permKey] = true
			perms = append(perms, p)
		}
		slices.Sort(perms)
		tok.Permissions = perms
	}
	if v, ok := rr.tokenFields["url"]; ok {
		if v == "" || len(v) > 1024 || hasControlChar(v) || strings.ContainsAny(v, " \t") {
			return nil, fmt.Errorf("invalid token url %q: must be https://<host>[:port][/path] with no userinfo", v)
		}
		u, err := url.Parse(v)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || !validPort(u.Port()) || u.User != nil {
			return nil, fmt.Errorf("invalid token url %q: must be https://<host>[:port][/path] with no userinfo", v)
		}
		cp := v
		tok.URL = &cp
	}
	if v, ok := rr.tokenFields["note"]; ok {
		if v == "" || len(v) > 256 || hasControlChar(v) {
			return nil, fmt.Errorf("invalid token note %q", v)
		}
		cp := v
		tok.Note = &cp
	}
	return tok, nil
}

func hasControlChar(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

// validPort reports whether a target's port, "" for none, is one a connection can name.
func validPort(p string) bool {
	if p == "" {
		return true
	}
	n, err := strconv.Atoi(p)
	return err == nil && n >= 1 && n <= 65535
}

func validateInject(v string) error {
	if v == "bearer" {
		return nil
	}
	if h, ok := strings.CutPrefix(v, "header:"); ok && headerNameRe.MatchString(h) {
		return nil
	}
	if c, ok := strings.CutPrefix(v, "cookie:"); ok && cookieNameRe.MatchString(c) {
		return nil
	}
	if u, ok := strings.CutPrefix(v, "basic:"); ok && basicUserRe.MatchString(u) {
		return nil
	}
	return fmt.Errorf("invalid inject specification %q", v)
}

func stripYAMLComment(line string) string {
	inSingle, inDouble := false, false
	for i := 0; i < len(line); i++ {
		ch := line[i]
		if ch == '\'' && !inDouble {
			inSingle = !inSingle
		} else if ch == '"' && !inSingle {
			inDouble = !inDouble
		} else if ch == '#' && !inSingle && !inDouble {
			if i == 0 || line[i-1] == ' ' || line[i-1] == '\t' {
				return line[:i]
			}
		}
	}
	return line
}

func unquoteYAML(s string) string {
	if len(s) >= 2 && ((s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'')) {
		return s[1 : len(s)-1]
	}
	return s
}
