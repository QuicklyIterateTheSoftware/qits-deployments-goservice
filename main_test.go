package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/config"
	"qits.wohlben.eu/qits-deployments-goservice/internal/pgservertest"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/health"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

// quiet blanks every variable the service reads, so a test sets exactly what it needs.
func quiet(t *testing.T) {
	t.Helper()
	// Start the package's Postgres before QITS_DOMAIN is blanked: on a cold cache pgtest fetches
	// the binaries through the mirror QITS_DOMAIN names.
	pgtest.DSN(t)
	for _, k := range []string{
		"QITS_DOMAIN", "QITS_ENVIRONMENT", "QITS_HTTP_ADDR", "QITS_HTTPS_ADDR",
		"QITS_INGRESS_TLS_ENABLED", "QITS_INGRESS_AUTH_ENABLED", "QITS_INGRESS_CORS_ENABLED",
		"QITS_RESOURCE_IDP_URL", "QITS_RESOURCE_IDP_CLIENT_ID", "QITS_RESOURCE_IDP_CLIENT_SECRET",
		"QITS_RESOURCE_DB_URL", "QITS_RESOURCE_DB_USERNAME", "QITS_RESOURCE_DB_PASSWORD",
		"QITS_RESOURCE_EVENTSTREAM_URL", "QITS_RESOURCE_EVENTSTREAM_USERNAME", "QITS_RESOURCE_EVENTSTREAM_PASSWORD",
		"QITS_TLS_CERT_FILE", "QITS_TLS_KEY_FILE", "QITS_SERVED_HOSTS", "QITS_EVENTS_URL",
		"QITS_DEPLOYMENTS_CONTAINER_RUNTIME", "QITS_DEPLOYMENTS_CERTIFICATES_APPLICATION",
		"QITS_DEPLOYMENTS_POSTGRES_ADMIN_PASSWORD", "QITS_PLATFORM_DEPLOYMENTS_POSTGRES_ADMIN_PASSWORD",
		"QITS_DEPLOYMENTS_POSTGRES_ADMIN_USERNAME", "QITS_PLATFORM_DEPLOYMENTS_POSTGRES_ADMIN_USERNAME",
		"QITS_CERTIFICATES_CLIENT_URL", "QITS_CERTIFICATES_CLIENT_ALLOWED_HOSTS",
		"OTEL_EXPORTER_OTLP_ENDPOINT", "QITS_OTLP_ENDPOINT",
	} {
		t.Setenv(k, "")
	}
}

type fakeTokens struct{}

func (fakeTokens) Token(context.Context) (string, error) { return "t", nil }

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// Port of ProvisionerPairEnvTest, the parts Go has: QITS_RESOURCE_IDP_URL outranks the platform
// domain's idp, and the pair is read from QITS_RESOURCE_IDP_CLIENT_*. (Java's fallback to the
// QUARKUS_OIDC_CLIENT_CONFIGURATION_* names does not exist in Go: auth.FromEnv needs the new names.)
func TestIdpPair(t *testing.T) {
	quiet(t)
	cfg := config.Config{Domain: "example.test"}
	base, id, secret := idpPair(cfg)
	if base != "https://idp.qits.example.test/idp" || id != "" || secret != "" {
		t.Errorf("domain fallback: %q %q %q", base, id, secret)
	}
	t.Setenv("QITS_RESOURCE_IDP_URL", " http://dev-qits-idp:8080/idp/ ")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_ID", " resource-client-id ")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_SECRET", " resource-secret ")
	base, id, secret = idpPair(cfg)
	if base != "http://dev-qits-idp:8080/idp" || id != "resource-client-id" || secret != "resource-secret" {
		t.Errorf("explicit pair: %q %q %q", base, id, secret)
	}
	t.Setenv("QITS_RESOURCE_IDP_URL", "")
	if base, _, _ := idpPair(config.Config{}); base != "" {
		t.Errorf("no url and no domain: %q", base)
	}
}

func selfSigned(t *testing.T, names ...string) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(7), Subject: pkix.Name{CommonName: names[0]}, DNSNames: names,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(48 * time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, _ := x509.MarshalPKCS8PrivateKey(key)
	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

// Go half of NativeConfigResolutionTest / EdgeModeIngressTest: without `tls: wildcard` nothing is held.
func TestCertificateFromEnv(t *testing.T) {
	quiet(t)
	t.Setenv("QITS_CERTIFICATES_CLIENT_URL", "https://certificates.qits.example.test/certificates/api/public-certificate")
	t.Setenv("QITS_SERVED_HOSTS", "deployments.qits.example.test")
	on := config.Config{Ingress: config.Ingress{TLS: true}}

	certFile, keyFile := selfSigned(t, "*.qits.example.test")
	t.Setenv("QITS_TLS_CERT_FILE", certFile)
	t.Setenv("QITS_TLS_KEY_FILE", keyFile)
	if h, err := certificateFromEnv(config.Config{}, fakeTokens{}); h != nil || err != nil {
		t.Fatalf("ingress TLS off must hold nothing even with files: %v %v", h, err)
	}
	h, err := certificateFromEnv(on, fakeTokens{})
	if err != nil || h == nil || !h.Ready() {
		t.Fatalf("files named: %v %v", h, err)
	}

	t.Setenv("QITS_TLS_CERT_FILE", "")
	t.Setenv("QITS_TLS_KEY_FILE", "")
	if h, err := certificateFromEnv(on, fakeTokens{}); h != nil || err != nil {
		t.Fatalf("edge mode, no files: %v %v", h, err)
	}

	t.Setenv("QITS_TLS_CERT_FILE", filepath.Join(t.TempDir(), "gone.crt"))
	if _, err := certificateFromEnv(on, fakeTokens{}); err == nil {
		t.Fatal("a named file that cannot be read must stop the service")
	}
}

func TestIngressOptions(t *testing.T) {
	quiet(t)
	t.Setenv("QITS_CERTIFICATES_CLIENT_URL", "https://certificates.qits.example.test/certificates/api/public-certificate")
	t.Setenv("QITS_SERVED_HOSTS", "deployments.qits.example.test")
	certFile, keyFile := selfSigned(t, "*.qits.example.test")
	t.Setenv("QITS_TLS_CERT_FILE", certFile)
	t.Setenv("QITS_TLS_KEY_FILE", keyFile)
	holder, err := tlscert.New(tlscert.Options{Tokens: fakeTokens{}})
	if err != nil {
		t.Fatal(err)
	}
	validator := &auth.Validator{}
	tokens := &auth.ClientCredentials{ClientID: "c", ClientSecret: "s"}

	cfg := config.Config{Domain: "example.test", Ingress: config.Ingress{TLS: true, Gate: true, CORS: true}}
	if o := ingressOptions(cfg, nil, validator, tokens, discard()); o.Gate != nil || o.Sessions != nil || o.CORS || o.Domain != "" {
		t.Errorf("edge mode (no holder) is empty: %+v", o)
	}
	o := ingressOptions(cfg, holder, validator, tokens, discard())
	if o.Gate == nil || o.Sessions == nil || !o.CORS || o.Domain != "example.test" {
		t.Errorf("gate on: %+v", o)
	}
	if o.Gate.Validator != validator || o.Gate.Client != tokens || o.Gate.Domain != "example.test" || o.Sessions.Client != tokens {
		t.Errorf("the gate is built on the service's own validator and client: %+v", o.Gate)
	}
	cfg.Ingress.Gate, cfg.Ingress.CORS = false, false
	if o := ingressOptions(cfg, holder, validator, tokens, discard()); o.Gate != nil || o.Sessions != nil || o.CORS || o.Domain != "example.test" {
		t.Errorf("gate off: %+v", o)
	}
}

func get(h http.Handler, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

// The names answer without a token because only the private network reaches this service.
func TestTheServiceIsPrivate(t *testing.T) {
	raw, err := os.ReadFile(".config/qits/deployments.yml")
	if err != nil {
		t.Fatal(err)
	}
	s, err := spec.Parse(string(raw), "deployments.yml")
	if err != nil {
		t.Fatal(err)
	}
	if s.Exposure != spec.ExposurePrivate || s.PublicName || len(s.Publishes) != 0 {
		t.Fatalf("exposure %s, public name %v, published ports %v", s.Exposure, s.PublicName, s.Publishes)
	}
	if len(s.Binds) != 0 {
		t.Fatalf("it mounts %v of its machine", s.Binds)
	}
}

func TestMux(t *testing.T) {
	var probes health.Registry
	probes.AddReadiness("up", func(context.Context) error { return nil })
	native := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/deployments/api/") {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("X-Native", "yes")
	})
	mux := newMux(&probes, native)

	for _, p := range []string{"/deployments/q/health", "/deployments/q/health/ready", "/deployments/q/health/live"} {
		if rec := get(mux, p); rec.Code != 200 || rec.Header().Get("X-Native") != "" {
			t.Errorf("%s: %d %s", p, rec.Code, rec.Body.String())
		}
	}
	// Bare and retired prefixes are not the probes.
	for _, p := range []string{"/q/health", "/q/health/ready", "/health", "/deployments/health", "/deployments/q/healthz", "/api/q/health"} {
		if rec := get(mux, p); rec.Code != 404 || rec.Header().Get("X-Native") != "" {
			t.Errorf("%s: %d, want 404 from the native API", p, rec.Code)
		}
	}
	if rec := get(mux, "/deployments/api/environments"); rec.Header().Get("X-Native") != "yes" {
		t.Errorf("the API is not reached: %d", rec.Code)
	}
	if rec := get(mux, "/deployments/q/openapi"); rec.Code != 200 || !strings.Contains(rec.Body.String(), "openapi") {
		t.Errorf("openapi: %d", rec.Code)
	}
	if rec := get(mux, "/deployments/q/swagger-ui/"); rec.Code != 200 {
		t.Errorf("swagger-ui: %d", rec.Code)
	}
	if rec := get(mux, "/deployments/q/swagger-ui"); rec.Code != http.StatusFound || rec.Header().Get("Location") != "/deployments/q/swagger-ui/" {
		t.Errorf("swagger-ui redirect: %d %q", rec.Code, rec.Header().Get("Location"))
	}
}

func TestIgnoreHangups(t *testing.T) {
	var out syncBuffer
	stop := ignoreHangups(slog.New(slog.NewTextHandler(&out, nil)))
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the hangup to be logged", func() bool { return strings.Contains(out.String(), "ignored a SIGHUP") })
	stop()
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}
func (s *syncBuffer) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("never: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// database creates a database on the package's Postgres and returns its URL.
func database(t *testing.T) string {
	t.Helper()
	return pgtest.Database(t, nil)
}

// environment points the service at two fresh databases and a bound pair of idp credentials.
func environment(t *testing.T) {
	t.Helper()
	quiet(t)
	t.Setenv("QITS_RESOURCE_DB_URL", database(t))
	t.Setenv("QITS_RESOURCE_EVENTSTREAM_URL", database(t))
	t.Setenv("QITS_RESOURCE_IDP_URL", "http://127.0.0.1:1/idp")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_ID", "self")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_SECRET", "secret")
	t.Setenv("QITS_EVENTS_URL", "http://127.0.0.1:1")
	t.Setenv("QITS_HTTP_ADDR", "127.0.0.1:0")
	t.Setenv("QITS_INGRESS_TLS_ENABLED", "false")
}

type started struct {
	plain, secure net.Addr
	done          chan error
	cancel        context.CancelFunc
}

func launch(t *testing.T) *started {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	s := &started{done: make(chan error, 1), cancel: cancel}
	up := make(chan struct{})
	go func() {
		s.done <- run(ctx, func(plain, secure net.Addr) { s.plain, s.secure = plain, secure; close(up) })
	}()
	select {
	case <-up:
	case err := <-s.done:
		cancel()
		t.Fatalf("run stopped before listening: %v", err)
	case <-time.After(60 * time.Second):
		cancel()
		t.Fatal("run never listened")
	}
	t.Cleanup(func() { cancel(); <-s.done })
	return s
}

func (s *started) stop(t *testing.T) {
	t.Helper()
	s.cancel()
	select {
	case err := <-s.done:
		if err != nil {
			t.Errorf("a clean stop returned %v", err)
		}
		s.done <- nil // for the cleanup
	case <-time.After(30 * time.Second):
		t.Fatal("run did not stop")
	}
}

func status(t *testing.T, c *http.Client, url string) (int, string) {
	t.Helper()
	return statusAs(t, c, url, "")
}

// statusAs asks for url naming host in the Host header ("" keeps the address).
func statusAs(t *testing.T, c *http.Client, url, host string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = host
	res, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(body)
}

func TestRunServesOnThePlainPort(t *testing.T) {
	environment(t)
	s := launch(t)
	if s.secure != nil {
		t.Fatalf("no TLS requested, a secure listener opened on %v", s.secure)
	}
	base := "http://" + s.plain.String()
	c := &http.Client{Timeout: 10 * time.Second}
	if code, body := status(t, c, base+"/deployments/q/health/ready"); code != 200 || !strings.Contains(body, "database") {
		t.Errorf("ready: %d %s", code, body)
	}
	if code, _ := status(t, c, base+"/deployments/q/health/live"); code != 200 {
		t.Errorf("live: %d", code)
	}
	if code, _ := status(t, c, base+"/q/health/ready"); code != 404 {
		t.Errorf("a bare prefix: %d", code)
	}
	if code, _ := status(t, c, base+"/deployments/q/openapi"); code != 200 {
		t.Errorf("openapi: %d", code)
	}
	// The native API is behind the validator: no bearer, no answer.
	if code, _ := status(t, c, base+"/deployments/api/environments"); code != 401 {
		t.Errorf("api without a bearer: %d", code)
	}
	s.stop(t)
}

// qits-5766: a version that cannot sign in as the admin ends before it is ready, and before it changes
// anything, so Swarm rolls it back.
func TestAVersionThatCannotSignInAsTheAdminDoesNotStart(t *testing.T) {
	const password = "the-admin-password"
	for name, c := range map[string]struct {
		password string
		down     bool
		words    string // of the refusal; "" starts
	}{
		"signed in":        {password: password},
		"no password":      {password: ""},
		"a wrong password": {password: "wrong-password", words: "password authentication failed"},
		"no server":        {password: password, down: true, words: "connection refused"},
	} {
		t.Run(name, func(t *testing.T) {
			environment(t)
			server := pgservertest.New(t, password)
			databaseServer = server.Address
			t.Cleanup(func() { databaseServer = nil })
			t.Setenv("QITS_PLATFORM_DEPLOYMENTS_POSTGRES_ADMIN_PASSWORD", c.password)
			t.Setenv("QITS_DEPLOYMENTS_DB_RETRY_DEADLINE", "2s")
			if c.down {
				server.Stop()
			}
			if c.words == "" {
				s := launch(t)
				if code, body := status(t, &http.Client{Timeout: 10 * time.Second}, "http://"+s.plain.String()+"/deployments/q/health/ready"); code != 200 {
					t.Errorf("ready: %d %s", code, body)
				}
				s.stop(t)
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			err := run(ctx, func(net.Addr, net.Addr) { t.Error("it listens"); cancel() })
			if err == nil || !strings.Contains(err.Error(), "cannot sign in to the database server as its admin") || !strings.Contains(err.Error(), c.words) {
				t.Fatalf("%v", err)
			}
			if strings.Contains(err.Error(), password) || strings.Contains(err.Error(), "wrong-password") {
				t.Fatalf("a password: %v", err)
			}
			own, err := pgx.Connect(ctx, os.Getenv("QITS_RESOURCE_DB_URL"))
			if err != nil {
				t.Fatal(err)
			}
			defer own.Close(ctx)
			var tables int
			if err := own.QueryRow(ctx, "SELECT count(*) FROM pg_tables WHERE schemaname = 'public'").Scan(&tables); err != nil || tables != 0 {
				t.Fatalf("%d tables, %v", tables, err)
			}
		})
	}
}

// qits-5872: signInAsAdmin retries while the database server is unreachable and succeeds when it returns within patience.
func TestSignInAsAdminWaitsForAReturningServer(t *testing.T) {
	const password = "the-admin-password"
	server := pgservertest.New(t, password)
	proxy := pgservertest.NewProxy(t, fmt.Sprintf("127.0.0.1:%d", server.Port))
	var attempts atomic.Int32
	proxy.On(func(string) pgservertest.What {
		if attempts.Add(1) <= 2 {
			return pgservertest.Lose
		}
		return pgservertest.Pass
	})
	pg := &resources.PgServer{Password: password, Address: proxy.Address}
	if err := signInAsAdmin(context.Background(), pg, "dev", 10*time.Second); err != nil {
		t.Fatalf("signInAsAdmin did not wait for the returning server: %v", err)
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("attempts = %d, want 3", got)
	}
}

func TestRunWithTheGateOnTheTLSPort(t *testing.T) {
	environment(t)
	certFile, keyFile := selfSigned(t, "deployments.qits.example.test", "*.qits.example.test")
	t.Setenv("QITS_INGRESS_TLS_ENABLED", "true")
	t.Setenv("QITS_HTTPS_ADDR", "127.0.0.1:0")
	t.Setenv("QITS_DOMAIN", "example.test")
	t.Setenv("QITS_TLS_CERT_FILE", certFile)
	t.Setenv("QITS_TLS_KEY_FILE", keyFile)
	t.Setenv("QITS_SERVED_HOSTS", "deployments.qits.example.test")
	t.Setenv("QITS_CERTIFICATES_CLIENT_URL", "https://127.0.0.1:1/certificates/api/public-certificate")

	s := launch(t)
	if s.secure == nil {
		t.Fatal("no secure listener")
	}
	c := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{
			InsecureSkipVerify: true, ServerName: "deployments.qits.example.test",
		}},
	}
	secure := "https://" + s.secure.String()
	const servedHost = "deployments.qits.example.test"
	if code, _ := statusAs(t, c, secure+"/deployments/q/health/ready", "other.qits.example.test"); code != 421 {
		t.Errorf("a request for another name: %d, want 421", code)
	}
	if code, body := statusAs(t, c, secure+"/deployments/q/health/ready", servedHost); code != 200 || !strings.Contains(body, "public-certificate") {
		t.Errorf("ready on TLS: %d %s", code, body)
	}
	// The gate is on: anything but health needs a credential.
	if code, _ := statusAs(t, c, secure+"/deployments/api/environments", servedHost); code != 401 {
		t.Errorf("api through the gate: %d", code)
	}
	plain := &http.Client{Timeout: 10 * time.Second}
	if code, _ := status(t, plain, "http://"+s.plain.String()+"/deployments/api/environments"); code != 401 {
		t.Errorf("api on the plain port through the gate: %d", code)
	}
	s.stop(t)
}

func TestRunRefusals(t *testing.T) {
	ctx := context.Background()

	quiet(t)
	t.Setenv("QITS_DEPLOYMENTS_DB_RETRY_DEADLINE", "soon")
	if err := run(ctx, nil); err == nil || !strings.Contains(err.Error(), "invalid duration") {
		t.Errorf("an unusable setting: %v", err)
	}
	t.Setenv("QITS_DEPLOYMENTS_DB_RETRY_DEADLINE", "")

	if err := run(ctx, nil); err == nil || !strings.Contains(err.Error(), "no idp client") {
		t.Errorf("no idp client: %v", err)
	}

	t.Setenv("QITS_RESOURCE_IDP_URL", "http://127.0.0.1:1/idp")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_ID", "self")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_SECRET", "secret")
	t.Setenv("QITS_INGRESS_TLS_ENABLED", "true")
	t.Setenv("QITS_TLS_CERT_FILE", filepath.Join(t.TempDir(), "gone.crt"))
	t.Setenv("QITS_TLS_KEY_FILE", filepath.Join(t.TempDir(), "gone.key"))
	if err := run(ctx, nil); err == nil || !strings.Contains(err.Error(), "refusing to start") {
		t.Errorf("a certificate that cannot be read: %v", err)
	}
	t.Setenv("QITS_TLS_CERT_FILE", "")
	t.Setenv("QITS_TLS_KEY_FILE", "")

	t.Setenv("QITS_INGRESS_TLS_ENABLED", "false")
	if err := run(ctx, nil); err == nil || !strings.Contains(err.Error(), "QITS_RESOURCE_DB_URL") {
		t.Errorf("no database: %v", err)
	}

	t.Setenv("QITS_RESOURCE_DB_URL", database(t))
	if err := run(ctx, nil); err == nil || !strings.Contains(err.Error(), "QITS_RESOURCE_EVENTSTREAM_URL") {
		t.Errorf("no eventstream database: %v", err)
	}

	t.Setenv("QITS_RESOURCE_EVENTSTREAM_URL", database(t))
	t.Setenv("QITS_HTTP_ADDR", "256.256.256.256:1")
	if err := run(ctx, nil); err == nil {
		t.Error("an address that cannot be bound")
	}
}

func TestRunFailsWhenTheSecurePortIsTaken(t *testing.T) {
	environment(t)
	certFile, keyFile := selfSigned(t, "deployments.qits.example.test")
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	t.Setenv("QITS_INGRESS_TLS_ENABLED", "true")
	t.Setenv("QITS_DOMAIN", "example.test")
	t.Setenv("QITS_HTTPS_ADDR", taken.Addr().String())
	t.Setenv("QITS_TLS_CERT_FILE", certFile)
	t.Setenv("QITS_TLS_KEY_FILE", keyFile)
	t.Setenv("QITS_SERVED_HOSTS", "deployments.qits.example.test")
	t.Setenv("QITS_CERTIFICATES_CLIENT_URL", "https://127.0.0.1:1/certificates/api/public-certificate")
	if err := run(context.Background(), nil); err == nil {
		t.Fatal("the secure port was taken, run must fail")
	}
}

func TestStartExitCodes(t *testing.T) {
	quiet(t)
	if code := start(nil); code != 1 {
		t.Fatalf("start without an idp client = %d, want 1", code)
	}

	environment(t)
	listening := make(chan string, 1)
	exit := make(chan int, 1)
	go func() { exit <- start(func(plain, _ net.Addr) { listening <- plain.String() }) }()
	var addr string
	select {
	case addr = <-listening:
	case code := <-exit:
		t.Fatalf("start returned %d before it listened", code)
	case <-time.After(20 * time.Second):
		t.Fatal("start never listened")
	}
	res, err := http.Get("http://" + addr + "/deployments/q/health/ready")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("the health path answered %d, want 200", res.StatusCode)
	}
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case code := <-exit:
		if code != 0 {
			t.Fatalf("a SIGTERM stop = %d, want 0", code)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("start did not stop on SIGTERM")
	}
}
