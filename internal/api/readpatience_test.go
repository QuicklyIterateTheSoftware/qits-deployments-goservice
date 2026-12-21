package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

// Ported from PdReadPatienceTest (qits-4310 item 7): the read seam holds through a lost
// connection, and still fails when the database stays gone. Both are driven through the REST
// surface, because the wrap sits at the handler. The failure is the real one: the read's backend
// is terminated (57P01, what a database restart or cutover does), not a stand-in error.

// countingTracer counts the statements whose text names the sqlc query.
type countingTracer struct {
	query string
	n     atomic.Int32
}

func (c *countingTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "-- name: "+c.query+" ") {
		c.n.Add(1)
	}
	return ctx
}

func (c *countingTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestAReadThatLosesItsConnectionOnceIsAnsweredOnTheSecondAttempt(t *testing.T) {
	ctx := context.Background()
	setup, _ := newTestAPI(t)
	rec := doJSON(t, setup, http.MethodPut, "/deployments/api/services/read-patience-recovers",
		map[string]any{"availableOnEnv": false}, "qits:system")
	if rec.Code != http.StatusCreated {
		t.Fatalf("register = %d %s", rec.Code, rec.Body.String())
	}

	// A pool of one connection that is never pinged on acquire, so the read is handed the
	// connection whose backend is about to be terminated.
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns, cfg.MinConns = 1, 0
	cfg.ShouldPing = func(context.Context, pgxpool.ShouldPingParams) bool { return false }
	tracer := &countingTracer{query: "ListServices"}
	cfg.ConnConfig.Tracer = tracer
	flaky, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(flaky.Close)
	var pid int32
	if err := flaky.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatal(err)
	}

	admin, err := pgx.Connect(ctx, pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	var terminated bool
	if err := admin.QueryRow(ctx, "SELECT pg_terminate_backend($1)", pid).Scan(&terminated); err != nil || !terminated {
		t.Fatalf("terminate %d: %v %v", pid, terminated, err)
	}
	for deadline := time.Now().Add(5 * time.Second); ; {
		var alive bool
		if err := admin.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)", pid).Scan(&alive); err != nil {
			t.Fatal(err)
		}
		if !alive {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("backend %d outlived its termination", pid)
		}
		time.Sleep(20 * time.Millisecond)
	}

	h := &Handlers{
		DisableAuth:  true,
		Topology:     &topology.Service{Pool: flaky},
		ReadPatience: ReadPatience{Deadline: 5 * time.Second, Pause: 20 * time.Millisecond},
	}
	mux, _ := h.RouteSet()
	rec = doJSON(t, mux, http.MethodGet, "/deployments/api/services", nil, "qits:admin")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET services = %d %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"read-patience-recovers"`) {
		t.Fatalf("this test's own row is missing: %s", rec.Body.String())
	}
	if got := tracer.n.Load(); got != 2 {
		t.Fatalf("the read should have been retried exactly once, ran %d times", got)
	}
}

func TestADatabaseThatStaysGoneIsStillAnError(t *testing.T) {
	// A port nothing listens on: every connection attempt is refused.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()

	cfg, err := pgxpool.ParseConfig(fmt.Sprintf("postgres://nobody:nothing@127.0.0.1:%d/gone?connect_timeout=1", port))
	if err != nil {
		t.Fatal(err)
	}
	var connects atomic.Int32
	cfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
		connects.Add(1)
		return nil
	}
	inner, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(inner.Close)
	// A pool that tries each connection once, so every connection attempt is one read attempt.
	gone := &db.Pool{Pool: inner, Patience: time.Millisecond, Pause: time.Millisecond}

	h := &Handlers{
		DisableAuth:  true,
		Topology:     &topology.Service{Pool: gone},
		ReadPatience: ReadPatience{Deadline: 400 * time.Millisecond, Pause: 20 * time.Millisecond},
	}
	mux, _ := h.RouteSet()
	rec := doJSON(t, mux, http.MethodGet, "/deployments/api/services", nil, "qits:admin")
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("GET services = %d %s, want 500", rec.Code, rec.Body.String())
	}
	if got := connects.Load(); got <= 1 {
		t.Fatalf("the deadline should have been spent retrying, not skipped: %d attempts", got)
	}
}

func TestOnlyALostDatabaseConnectionIsRetried(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"admin shutdown", &pgconn.PgError{Code: "57P01"}, true},
		{"crash shutdown", fmt.Errorf("list: %w", &pgconn.PgError{Code: "57P02"}), true},
		{"cannot connect now", &pgconn.PgError{Code: "57P03"}, true},
		{"connection failure", &pgconn.PgError{Code: "08006"}, true},
		{"a connection that ended mid-answer", fmt.Errorf("read: %w", io.ErrUnexpectedEOF), true},
		{"a business failure", &pgconn.PgError{Code: "23505"}, false},
		{"a wrong password", &pgconn.PgError{Code: "28P01"}, false},
		{"a peer that could not be reached", fmt.Errorf("projects: %w", &url.Error{Op: "Get", URL: "https://projects.qits.wohlben.eu", Err: io.ErrUnexpectedEOF}), false},
		{"a cancelled request", context.Canceled, false},
		{"nothing", nil, false},
		{"a plain error", errors.New("not found"), false},
	}
	for _, c := range cases {
		if got := RetryableRead(c.err); got != c.want {
			t.Errorf("%s: RetryableRead = %v, want %v", c.name, got, c.want)
		}
	}
}
