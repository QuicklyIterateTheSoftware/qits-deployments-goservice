package swarm

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// scriptRunner is a fake swarm.Runner. Each call's argv (without the binary) is recorded, and the
// first rule whose prefix matches the space-joined argv answers it. A rule with several results
// answers them in turn, repeating the last one. Unmatched calls answer exit 0 with no output.
type scriptRunner struct {
	mu    sync.Mutex
	calls []recordedCall
	env   [][]string
	rules []*scriptRule
}

type scriptRule struct {
	prefix  string
	results []scriptResult
	n       int
}

type scriptResult struct {
	res CmdResult
	err error
	fn  func(args []string) // side effect (e.g. write the file `docker cp` names)
}

func newScript() *scriptRunner { return &scriptRunner{} }

func ok(stdout string) scriptResult { return scriptResult{res: CmdResult{Stdout: stdout}} }
func fail(stderr string) scriptResult {
	return scriptResult{res: CmdResult{ExitCode: 1, Stderr: stderr}}
}
func runErr(msg string) scriptResult                       { return scriptResult{err: errors.New(msg)} }
func (r scriptResult) then(fn func([]string)) scriptResult { r.fn = fn; return r }

// on adds a rule; earlier rules win, so register specific prefixes before general ones.
func (s *scriptRunner) on(prefix string, results ...scriptResult) *scriptRunner {
	s.rules = append(s.rules, &scriptRule{prefix: prefix, results: results})
	return s
}

func (s *scriptRunner) Run(_ context.Context, env []string, stdin string, _ string, args ...string) (CmdResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if strings.Join(args, " ") == selfInspect+noService {
		return CmdResult{}, nil // see noSelf
	}
	s.calls = append(s.calls, recordedCall{args: slices.Clone(args), stdin: stdin})
	s.env = append(s.env, env)
	joined := strings.Join(args, " ")
	for _, r := range s.rules {
		if !strings.HasPrefix(joined, r.prefix) {
			continue
		}
		i := r.n
		if i >= len(r.results) {
			i = len(r.results) - 1
		}
		r.n++
		out := r.results[i]
		if out.fn != nil {
			out.fn(args)
		}
		return out.res, out.err
	}
	if strings.HasPrefix(joined, "service inspect --format "+portsFormat+" ") {
		return CmdResult{Stdout: "null\n"}, nil // no published ports
	}
	return CmdResult{}, nil
}

// joined returns every recorded call as its space-joined argv.
func (s *scriptRunner) joined() []string {
	out := make([]string, 0, len(s.calls))
	for _, c := range s.calls {
		out = append(out, strings.Join(c.args, " "))
	}
	return out
}

// matching returns the argvs of the calls whose joined argv starts with prefix.
func (s *scriptRunner) matching(prefix string) [][]string {
	var out [][]string
	for _, c := range s.calls {
		if strings.HasPrefix(strings.Join(c.args, " "), prefix) {
			out = append(out, c.args)
		}
	}
	return out
}

func (s *scriptRunner) count(prefix string) int { return len(s.matching(prefix)) }

// only returns the single call matching prefix, failing the test otherwise.
func (s *scriptRunner) only(t *testing.T, prefix string) []string {
	t.Helper()
	m := s.matching(prefix)
	if len(m) != 1 {
		t.Fatalf("expected exactly one %q call, got %d:\n%s", prefix, len(m), strings.Join(s.joined(), "\n"))
	}
	return m[0]
}

// newTestDriver builds a driver around runner with fast waits and no self service, restoring the
// package seams when the test ends.
func newTestDriver(t *testing.T, runner Runner, mutate ...func(*Config)) *Driver {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Credentials = CredentialFile{Dir: filepath.Join(t.TempDir(), "docker")}
	cfg.ResolvConfPath = filepath.Join(t.TempDir(), "absent-resolv.conf")
	cfg.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, m := range mutate {
		m(&cfg)
	}
	withSeams(t)
	noSelf(t)
	return NewDriver(cfg, runner)
}

func withSeams(t *testing.T) {
	t.Helper()
	oldMargin, oldConv, oldDrain, oldSock, oldHost, oldNet :=
		recreateDrainMargin, convergePollInterval, drainPollInterval, socketStatPath, hostnamePath, networkRemoveRetryDelay
	recreateDrainMargin = 0
	convergePollInterval = time.Millisecond
	drainPollInterval = time.Millisecond
	networkRemoveRetryDelay = time.Millisecond
	socketStatPath = filepath.Join(t.TempDir(), "no-docker.sock")
	t.Cleanup(func() {
		recreateDrainMargin, convergePollInterval, drainPollInterval, socketStatPath, hostnamePath, networkRemoveRetryDelay =
			oldMargin, oldConv, oldDrain, oldSock, oldHost, oldNet
	})
}

// noService is the hostname of a container that docker knows and that belongs to no service.
const noService = "no-service"

// noSelf makes this process that container. The script answers for it without recording the call.
func noSelf(t *testing.T) {
	t.Helper()
	asSelf(t, noService)
}

// asSelf makes this process the container `host`, whose service the script must name.
func asSelf(t *testing.T, host string) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "hostname")
	if err := os.WriteFile(p, []byte(host+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	hostnamePath = p
}

const selfInspect = `inspect --format {{index .Config.Labels "com.docker.swarm.service.name"}} `

func contains(argv []string, seq ...string) bool {
	for i := 0; i+len(seq) <= len(argv); i++ {
		if slices.Equal(argv[i:i+len(seq)], seq) {
			return true
		}
	}
	return false
}

func mustContain(t *testing.T, argv []string, seq ...string) {
	t.Helper()
	if !contains(argv, seq...) {
		t.Errorf("argv lacks %q:\n%s", seq, strings.Join(argv, " "))
	}
}

func mustNotContain(t *testing.T, argv []string, seq ...string) {
	t.Helper()
	if contains(argv, seq...) {
		t.Errorf("argv must not carry %q:\n%s", seq, strings.Join(argv, " "))
	}
}

// valuesOf returns every value following flag in argv.
func valuesOf(argv []string, flag string) []string {
	var out []string
	for i := 0; i+1 < len(argv); i++ {
		if argv[i] == flag {
			out = append(out, argv[i+1])
		}
	}
	return out
}
