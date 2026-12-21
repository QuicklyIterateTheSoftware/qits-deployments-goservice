package resources

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

// openPool opens and migrates the package's shared test database.
func openPool(t *testing.T) *db.Pool {
	t.Helper()
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := db.Migrate(ctx, pool, migrations.FS, db.MigrateOptions{}); err != nil {
		t.Fatal(err)
	}
	return pool
}

// closedPool is a pool whose every query fails, for the error arms.
func closedPool(t *testing.T) *db.Pool {
	t.Helper()
	p := openPool(t)
	p.Close()
	return p
}

// tok is a short unique lowercase token, so tests sharing one database never collide.
func tok() string {
	s := strings.ReplaceAll(ids.New().String(), "-", "")
	return s[len(s)-10:]
}

// pgRequest is what the PgAdmin seam was asked.
type pgRequest struct {
	Kind     string // "database" | "monitor"
	Server   string
	Env      string
	Database string
	Role     string
	Fresh    string
	Stored   *string
}

// scriptedPg records every request and answers with the stored password, the fresh one, or the
// scripted answer/error.
type scriptedPg struct {
	mu       sync.Mutex
	requests []pgRequest
	answer   string // non-empty: the password the server ends up with
	err      error
	onEnsure func() // runs on every request, before it answers
}

func (p *scriptedPg) record(r pgRequest) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.requests = append(p.requests, r)
	if p.onEnsure != nil {
		p.onEnsure()
	}
	if p.err != nil {
		return "", p.err
	}
	if p.answer != "" {
		return p.answer, nil
	}
	if r.Stored != nil {
		return *r.Stored, nil
	}
	return r.Fresh, nil
}

func (p *scriptedPg) EnsureDatabase(_ context.Context, server, envName, dbName, roleName, fresh string, stored *string) (string, error) {
	return p.record(pgRequest{Kind: "database", Server: server, Env: envName, Database: dbName, Role: roleName, Fresh: fresh, Stored: stored})
}

func (p *scriptedPg) EnsureMonitorRole(_ context.Context, server, envName, roleName, fresh string, stored *string) (string, error) {
	return p.record(pgRequest{Kind: "monitor", Server: server, Env: envName, Role: roleName, Fresh: fresh, Stored: stored})
}

// row reads the one pd_resource row of (app, env, name), or nil.
func row(t *testing.T, pool *db.Pool, app string, env *string, name string) *store.PdResource {
	t.Helper()
	r, err := store.New(pool).GetResourceOne(context.Background(), store.GetResourceOneParams{ApplicationName: app, EnvironmentName: env, ResourceName: name})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return &r
}

type seed struct {
	App, Env, Name, Type, Database, Role, Password, Server, ClientID string
	NullEnv                                                          bool
	LastProvisionedAt                                                *time.Time
}

// existing writes a pd_resource row the way an earlier deployment would have left it.
func existing(t *testing.T, pool *db.Pool, s seed) string {
	t.Helper()
	if s.Type == "" {
		s.Type = TypePostgres
	}
	if s.Server == "" {
		s.Server = ServerPublic
	}
	if s.Role == "" && s.Type == TypePostgres {
		s.Role = s.Database
	}
	var env, dbName, role, cid *string
	if !s.NullEnv {
		env = &s.Env
	}
	if s.Database != "" {
		dbName = &s.Database
	}
	if s.Role != "" {
		role = &s.Role
	}
	if s.ClientID != "" {
		cid = &s.ClientID
	}
	id := ids.New().String()
	if _, err := store.New(pool).InsertResource(context.Background(), store.InsertResourceParams{
		ID: id, ApplicationName: s.App, EnvironmentName: env, ResourceName: s.Name, ResourceType: s.Type,
		DatabaseName: dbName, RoleName: role, Password: s.Password, CreatedAt: time.Now().UTC(),
		LastProvisionedAt: s.LastProvisionedAt, ClientID: cid, Server: s.Server,
	}); err != nil {
		t.Fatal(err)
	}
	return id
}

func strp(s string) *string { return &s }

func mustContain(t *testing.T, err error, parts ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected an error containing %q, got none", parts)
	}
	for _, p := range parts {
		if !strings.Contains(err.Error(), p) {
			t.Fatalf("error %q does not contain %q", err.Error(), p)
		}
	}
}
