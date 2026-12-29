package deploy

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"qits.wohlben.eu/qits-deployments-goservice/internal/pgservertest"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// qits-5766: deployments of applications with a database, on a real Postgres and without a container.

const testAdminPassword = "the-admin-password"

// onPostgres has the deployments work on a server of the test's own.
func (h *harness) onPostgres() (*pgservertest.Server, *pgservertest.Proxy) {
	h.t.Helper()
	server := pgservertest.New(h.t, testAdminPassword)
	proxy := pgservertest.NewProxy(h.t, fmt.Sprintf("127.0.0.1:%d", server.Port))
	h.e.Resources.AdminPassword = testAdminPassword
	h.e.Resources.Pg = &resources.PgServer{Password: testAdminPassword, Address: proxy.Address, Log: slog.New(slog.DiscardHandler)}
	return server, proxy
}

func (h *harness) databasePassword(app string) string {
	h.t.Helper()
	r, err := h.q.GetResourceOne(h.ctx, store.GetResourceOneParams{ApplicationName: app, EnvironmentName: &h.env.Name, ResourceName: "db"})
	if errors.Is(err, pgx.ErrNoRows) {
		return ""
	}
	if err != nil {
		h.t.Fatal(err)
	}
	return r.Password
}

// inDatabase runs sql as the application does, with the password that is stored for it.
func (h *harness) inDatabase(server *pgservertest.Server, app, database, sql string) {
	h.t.Helper()
	c, err := server.Open(database, h.databasePassword(app), database)
	if err != nil {
		h.t.Fatal(err)
	}
	defer c.Close(context.Background())
	if _, err := c.Exec(context.Background(), sql); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) isState(app, want string) {
	h.t.Helper()
	if got := h.state(app); got != want {
		h.t.Fatalf("%s is %q, want %q: %s", app, got, want, deref(h.deployments(app)[0].Detail))
	}
}

func TestAnApplicationKeepsItsDatabaseOverDeploymentsAndARestartOfPostgres(t *testing.T) {
	h := newHarness(t)
	server, _ := h.onPostgres()
	h.completeAll()
	h.spec("1.0.0", withDatabase)
	h.takeRelease("qits-new", "1.0.0")
	h.drain()
	h.isState("qits-new", "1.0.0 ACTIVE")
	first := h.databasePassword("qits-new")
	h.inDatabase(server, "qits-new", "qits_new", "CREATE TABLE kept AS SELECT 1 AS id")

	h.spec("2.0.0", withDatabase)
	server.Stop()
	h.takeRelease("qits-new", "2.0.0")
	h.drain()
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	h.isState("qits-new", "2.0.0 QUEUED")
	server.Start()
	h.e.RetryRedeploys(h.ctx)
	h.drain()
	h.isState("qits-new", "2.0.0 ACTIVE")
	h.wantEvents("DeploymentFailed", 0)
	if h.databasePassword("qits-new") != first {
		t.Fatal("another password")
	}
	h.inDatabase(server, "qits-new", "qits_new", "SELECT id FROM kept")
	if runs := h.docker.CallsLike("run"); len(runs) != 0 {
		t.Fatalf("containers: %v", runs)
	}
}

func TestADeploymentThatIsInterruptedWhileItsDatabaseIsMadeEndsWithOneThatWorks(t *testing.T) {
	for _, at := range []string{"CREATE ROLE", "CREATE DATABASE", "REVOKE", "GRANT USAGE"} {
		t.Run(at, func(t *testing.T) {
			h := newHarness(t)
			server, proxy := h.onPostgres()
			h.completeAll()
			proxy.On(func(st string) pgservertest.What {
				if strings.HasPrefix(st, at) {
					return pgservertest.PassLose
				}
				return pgservertest.Pass
			})
			h.spec("1.0.0", withDatabase)
			h.takeRelease("qits-new", "1.0.0")
			h.drain()
			h.isState("qits-new", "1.0.0 QUEUED")
			if h.databasePassword("qits-new") != "" {
				t.Fatal("a password is stored that may not be the role's")
			}
			proxy.On(nil)
			h.newProcess()
			h.completeAll()
			h.e.ObserveEvery = 50 * time.Millisecond
			h.works()
			h.becomes("qits-new", "1.0.0 ACTIVE")
			h.inDatabase(server, "qits-new", "qits_new", "CREATE TABLE works (id int)")
			server.Exec("postgres", "CREATE ROLE stranger LOGIN PASSWORD 'stranger'")
			_, err := server.Open("stranger", "stranger", "qits_new")
			var refused *pgconn.PgError
			if !errors.As(err, &refused) || refused.Code != "42501" {
				t.Fatalf("every role may connect: %v", err)
			}
		})
	}
}

func TestARefusalOfPostgresIsInTheDetailOfTheDeployment(t *testing.T) {
	h := newHarness(t)
	server, _ := h.onPostgres()
	server.Exec("postgres", "CREATE ROLE weak LOGIN PASSWORD 'weak-password'")
	h.e.Resources.Pg = &resources.PgServer{User: "weak", Password: "weak-password", Address: server.Address}
	h.completeAll()
	h.spec("1.0.0", withDatabase)
	h.takeRelease("qits-new", "1.0.0")
	h.drain()
	h.isState("qits-new", "1.0.0 FAILED")
	detail := deref(h.deployments("qits-new")[0].Detail)
	mustContain(t, detail, "permission denied to create role (SQLSTATE 42501)")
	if strings.Contains(detail, "weak-password") || strings.Contains(detail, "SCRAM") {
		t.Fatal(detail)
	}
}
