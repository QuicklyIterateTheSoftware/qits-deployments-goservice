package peers

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// The peer clients are tested against real sockets (httptest) because what is under test IS the
// request: a fake at the seam would assert this suite's own model of a client.

const bearer = "a-machine-token"

type tokens struct {
	tok string
	err error
}

func (t tokens) Token(context.Context) (string, error) { return t.tok, t.err }

var goodTokens = tokens{tok: bearer}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type recorded struct {
	Method  string
	RawPath string // escaped, exactly as sent
	Query   string
	Header  http.Header
	Body    string
}

type stub struct {
	mu      sync.Mutex
	reqs    []recorded
	handler http.HandlerFunc
	srv     *httptest.Server
}

// newStub starts a recording server; handler answers every request (nil answers 200 {}).
func newStub(t *testing.T, handler http.HandlerFunc) *stub {
	t.Helper()
	s := &stub{handler: handler}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		path, query, _ := strings.Cut(r.RequestURI, "?")
		s.mu.Lock()
		s.reqs = append(s.reqs, recorded{Method: r.Method, RawPath: path, Query: query, Header: r.Header.Clone(), Body: string(raw)})
		h := s.handler
		s.mu.Unlock()
		if h == nil {
			_, _ = io.WriteString(w, "{}")
			return
		}
		h(w, r)
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *stub) URL() string { return s.srv.URL }

func (s *stub) requests() []recorded {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]recorded(nil), s.reqs...)
}

func (s *stub) only(t *testing.T) recorded {
	t.Helper()
	reqs := s.requests()
	if len(reqs) != 1 {
		t.Fatalf("requests made = %d, want 1: %+v", len(reqs), reqs)
	}
	return reqs[0]
}

func (s *stub) answer(h http.HandlerFunc) {
	s.mu.Lock()
	s.handler = h
	s.mu.Unlock()
}

func (s *stub) host() string { return strings.TrimPrefix(s.srv.URL, "http://") }

// reply answers status with body.
func reply(status int, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

// truncated promises more body than it sends, so reading the response fails.
func truncated(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Length", "100")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "{")
	if hj, ok := w.(http.Hijacker); ok {
		conn, _, _ := hj.Hijack()
		_ = conn.Close()
	}
}

// deadURL is an address nothing listens on: a server started and closed again.
func deadURL(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.NotFoundHandler())
	u := srv.URL
	srv.Close()
	return u
}

// badURL fails http.NewRequest: a space in the host.
const badURL = "http://a b"

// redirecting is a client whose dialer sends each named host:port to another address — how a
// test reaches the internal wire alias (http://<env>-<app>:8080) without DNS.
func redirecting(routes map[string]string) *http.Client {
	dialer := &net.Dialer{}
	return &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if to, ok := routes[addr]; ok {
				addr = to
			}
			return dialer.DialContext(ctx, network, addr)
		},
	}}
}

func requireErrContains(t *testing.T, err error, parts ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("want an error containing %q, got nil", parts)
	}
	for _, p := range parts {
		if !strings.Contains(err.Error(), p) {
			t.Fatalf("error %q lacks %q", err.Error(), p)
		}
	}
}

func asBlobError(t *testing.T, err error) *BlobError {
	t.Helper()
	var be *BlobError
	if !errors.As(err, &be) {
		t.Fatalf("want a *BlobError, got %T %v", err, err)
	}
	return be
}
