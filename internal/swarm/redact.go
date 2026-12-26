package swarm

// What a deployment row and its event may say. Docker's own text and a container's log can repeat
// a credential, so both pass through a redactor. In doubt it blanks too much.

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

const (
	redacted = "***"
	// A secret shorter than this is blanked only where it stands alone.
	shortSecret = 4
	// maxApplyError bounds docker's text in an Apply error.
	maxApplyError = 4 << 10
)

// secretShapes are credentials recognised by their form, for the ones the deployer never handed out.
var secretShapes = []struct {
	re   *regexp.Regexp
	with string
}{
	{regexp.MustCompile(`(?s)-----BEGIN [A-Z ]*PRIVATE KEY(?: BLOCK)?-----.*?(?:-----END [A-Z ]*PRIVATE KEY(?: BLOCK)?-----|\z)`), redacted},
	// A log cut inside a key starts with its body: everything before a lone END line is the key.
	{regexp.MustCompile(`(?s)\A.*-----END [A-Z ]*PRIVATE KEY(?: BLOCK)?-----`), redacted},
	{regexp.MustCompile(`eyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]*)?`), redacted},
	{regexp.MustCompile(`qits_tok_[A-Za-z0-9_-]+`), redacted},
	{regexp.MustCompile(`(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{8,}`), "$1 " + redacted},
	// A URL's password runs to the last @ before a space or a quote: it may hold a / or an @.
	{regexp.MustCompile("(://[^/\\s:@\"'`]*:)[^\\s\"'`]+@"), "${1}" + redacted + "@"},
	{regexp.MustCompile("(://)[^/\\s:@\"'`]+@"), "${1}" + redacted + "@"},
	{regexp.MustCompile(`(?i)(--[\w-]*(?:password|passwd|secret|token|key|credentials?)[\w-]*[ \t]+)\S+`), "${1}" + redacted},
}

var (
	// secretField is the name of a credential and its separator, in any of `password=`,
	// `password : `, `X-Api-Key: `, `"clientSecret":` and `\"clientSecret\":`.
	secretField = regexp.MustCompile("(?i)[\\w.-]*(?:password|passwd|passphrase|pwd|secret|token|credential|api[_-]?key|access[_-]?key|private[_-]?key|[_-]key\\b|[_-]auth\\b|authorization|cookie)" +
		"[\\w.-]*\\\\*[\"'`]?[ \\t]*(?::=|=>|[:=])[ \\t]*")
	// A PEM body line without its BEGIN or END, or a wrapped base64 blob.
	base64Run = regexp.MustCompile(`[A-Za-z0-9+/]{60,}={0,2}`)
	hexOnly   = regexp.MustCompile(`^[0-9a-fA-F]+$`)
	percent   = regexp.MustCompile(`%[0-9A-F]{2}`)
	wordChar  = regexp.MustCompile(`[\pL\pN]`)
)

// redactor blanks every secret the service was handed (resource credentials, the certificate key,
// settings flagged secret or named like one, the postgres administrator's password), in the spec
// just applied and in the one live now, which after a rollback is the predecessor's; then
// whatever has the shape of a credential.
func (d *Driver) redactor(ctx context.Context, s ServiceSpec) func(string) string {
	seen := map[string]bool{}
	add := func(value string) {
		value = strings.TrimSpace(value)
		if value == "" {
			return
		}
		for _, form := range secretForms(value) {
			seen[form] = true
		}
		if !strings.Contains(value, "\n") {
			return
		}
		for _, line := range strings.Split(value, "\n") {
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "-----") || !wordChar.MatchString(line) {
				continue
			}
			for _, form := range secretForms(line) {
				seen[form] = true
			}
		}
	}
	named := func(env map[string]string) {
		for k, v := range env {
			// `…_TOKEN_REQUIRED=true` names no secret, and would blank every "true".
			if slices.Contains(s.SecretEnvKeys, k) || (domain.LooksSecret(k) && !isSwitch(v)) {
				add(v)
			}
		}
	}
	add(d.Cfg.PostgresAdminPass)
	for _, b := range s.Resources {
		add(b.CertKey)
		for k, v := range b.Values {
			if domain.LooksSecret("_" + k) {
				add(v)
			}
		}
	}
	named(s.ExtraEnv)
	named(s.WithheldEnv)
	if live, ok := d.InspectEnv(ctx, s.ServiceName); ok {
		named(live)
	}
	values := make([]string, 0, len(seen))
	for v := range seen {
		values = append(values, v)
	}
	// Longest first: a secret that contains another is blanked whole.
	slices.SortFunc(values, func(a, b string) int {
		if len(a) != len(b) {
			return len(b) - len(a)
		}
		return strings.Compare(a, b)
	})
	var short []*regexp.Regexp
	for _, v := range values {
		if len(v) < shortSecret {
			short = append(short, standingAlone(v))
		}
	}
	return func(text string) string {
		for _, v := range values {
			if len(v) >= shortSecret {
				text = strings.ReplaceAll(text, v, redacted)
			}
		}
		for _, re := range short {
			text = re.ReplaceAllLiteralString(text, redacted)
		}
		for _, shape := range secretShapes {
			text = shape.re.ReplaceAllString(text, shape.with)
		}
		text = base64Run.ReplaceAllStringFunc(text, func(run string) string {
			if hexOnly.MatchString(run) { // an image digest or a commit
				return run
			}
			return redacted
		})
		return strings.TrimSpace(redactFields(text))
	}
}

func isSwitch(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "true", "false", "yes", "no", "on", "off", "none":
		return true
	}
	return false
}

func standingAlone(v string) *regexp.Regexp {
	pattern := regexp.QuoteMeta(v)
	if regexp.MustCompile(`^\w`).MatchString(v) {
		pattern = `\b` + pattern
	}
	if regexp.MustCompile(`\w$`).MatchString(v) {
		pattern += `\b`
	}
	return regexp.MustCompile(pattern)
}

// secretForms are the spellings a secret can appear in: itself, escaped for JSON or a Go string,
// percent-encoded, in hex, and in base64, alone or inside a longer encoded text such as a
// `user:password` pair.
func secretForms(v string) []string {
	forms := []string{v}
	for _, html := range []bool{true, false} {
		escaped := jsonBody(v, html)
		// Some writers escape a slash, and a JSON text inside a JSON text escapes the escapes.
		forms = append(forms, escaped, strings.ReplaceAll(escaped, "/", `\/`), jsonBody(escaped, html))
	}
	forms = append(forms, strings.TrimSuffix(strings.TrimPrefix(strconv.Quote(v), `"`), `"`))
	var strict strings.Builder
	for i := 0; i < len(v); i++ {
		if c := v[i]; c < 0x80 && (c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexByte("-._~", c) >= 0) {
			strict.WriteByte(c)
		} else {
			strict.WriteString("%" + strings.ToUpper(hex.EncodeToString([]byte{c})))
		}
	}
	for _, esc := range []string{url.QueryEscape(v), url.PathEscape(v), url.UserPassword("", v).String()[1:], strict.String()} {
		forms = append(forms, esc, percent.ReplaceAllStringFunc(esc, strings.ToLower))
	}
	if len(v) >= shortSecret {
		forms = append(forms, hex.EncodeToString([]byte(v)), strings.ToUpper(hex.EncodeToString([]byte(v))))
		for _, b64 := range []*base64.Encoding{base64.RawStdEncoding, base64.RawURLEncoding} {
			forms = append(forms, b64.EncodeToString([]byte(v)))
			// Inside a longer text the secret starts at any of three offsets, and only the
			// characters made of its own bits are the same every time.
			for before := 0; before < 3; before++ {
				text := b64.EncodeToString(append(make([]byte, before), v...))
				from, to := (before*8+5)/6, (before+len(v))*8/6
				if to-from >= 5 {
					forms = append(forms, text[from:to])
				}
			}
		}
	}
	return slices.DeleteFunc(forms, func(f string) bool { return f == "" })
}

// jsonBody is v as it stands between the quotes of a JSON string; html escapes <, > and & too,
// which is Go's default.
func jsonBody(v string, html bool) string {
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(html)
	_ = enc.Encode(v) // a string always encodes
	return strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(b.String()), `"`), `"`)
}

// redactFields blanks the value after every credential's name: up to the closing quote when it is
// quoted, else to the end of the line, since a value may hold spaces, commas and semicolons.
func redactFields(text string) string {
	var b strings.Builder
	for {
		at := secretField.FindStringIndex(text)
		if at == nil {
			b.WriteString(text)
			return b.String()
		}
		b.WriteString(text[:at[1]])
		text = text[at[1]:]
		line := text
		if i := strings.IndexByte(text, '\n'); i >= 0 {
			line = text[:i]
		}
		open := line[:len(line)-len(strings.TrimLeft(line, `\`))]
		if rest := line[len(open):]; rest != "" && strings.IndexByte("\"'`", rest[0]) >= 0 {
			quote := open + rest[:1]
			b.WriteString(quote)
			if end := closingQuote(line[len(quote):], quote); end >= 0 {
				if end > 0 {
					b.WriteString(redacted)
				}
				text = text[len(quote)+end:]
				continue
			}
		}
		if strings.TrimSpace(line) != "" {
			b.WriteString(redacted)
		}
		text = text[len(line):]
	}
}

// closingQuote is where quote, with exactly its own number of backslashes, ends value, or -1.
func closingQuote(value, quote string) int {
	slashes, mark := len(quote)-1, quote[len(quote)-1]
	run := 0
	for i := 0; i < len(value); i++ {
		switch value[i] {
		case '\\':
			run++
			continue
		case mark:
			if run == slashes {
				return i - run
			}
		}
		run = 0
	}
	return -1
}

// redactedErr is an error whose text was redacted; the cause stays reachable for errors.Is.
type redactedErr struct {
	text  string
	cause error
}

func (e redactedErr) Error() string { return e.text }
func (e redactedErr) Unwrap() error { return e.cause }

func (d *Driver) redactedError(ctx context.Context, s ServiceSpec, err error) error {
	return redactedErr{text: head(d.redactor(ctx, s)(err.Error()), maxApplyError), cause: err}
}
