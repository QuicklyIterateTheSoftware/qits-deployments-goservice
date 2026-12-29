// Package pgservertest gives a test a Postgres server of its own, of the binaries that pgtest runs. pgtest's
// server is shared by all packages, so a test cannot stop it, fill it, read its log or change all of its
// databases.
package pgservertest

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

// MaxConnections is how many connections the server takes.
const MaxConnections = 12

// Server is a Postgres server. Its superuser is postgres.
type Server struct {
	Password string
	Port     uint16
	t        testing.TB
	bin, dir string
}

// New makes a server and starts it. It is gone when t ends.
func New(t testing.TB, password string) *Server {
	t.Helper()
	ctx := context.Background()
	shared, err := pgx.Connect(ctx, pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer shared.Close(ctx)
	s := &Server{Password: password, t: t, dir: t.TempDir()}
	if err := shared.QueryRow(ctx, "SELECT setting FROM pg_config WHERE name = 'BINDIR'").Scan(&s.bin); err != nil {
		t.Fatal(err)
	}
	secret := filepath.Join(s.dir, "password")
	if err := os.WriteFile(secret, []byte(password), 0o600); err != nil {
		t.Fatal(err)
	}
	s.run("initdb", "-D", s.data(), "-U", "postgres", "--pwfile", secret, "-A", "scram-sha-256", "-E", "UTF8", "--locale", "C", "--no-sync")
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s.Port = uint16(l.Addr().(*net.TCPAddr).Port)
	l.Close()
	s.Start()
	t.Cleanup(func() {
		_ = exec.Command(filepath.Join(s.bin, "pg_ctl"), "stop", "-D", s.data(), "-m", "immediate", "-w").Run()
	})
	return s
}

func (s *Server) data() string { return filepath.Join(s.dir, "data") }

func (s *Server) run(program string, args ...string) {
	s.t.Helper()
	// Into a file: the server keeps the output of pg_ctl open.
	out, err := os.Create(filepath.Join(s.dir, "output"))
	if err != nil {
		s.t.Fatal(err)
	}
	defer out.Close()
	cmd := exec.Command(filepath.Join(s.bin, program), args...)
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Run(); err != nil {
		said, _ := os.ReadFile(out.Name())
		s.t.Fatalf("%s: %v\n%s\n%s", program, err, said, s.logged())
	}
}

// Start starts the server and waits until it answers.
func (s *Server) Start() {
	s.t.Helper()
	s.run("pg_ctl", "start", "-w", "-t", "60", "-D", s.data(), "-l", filepath.Join(s.dir, "log"), "-o", fmt.Sprintf(
		"-p %d -c listen_addresses=127.0.0.1 -c unix_socket_directories='' -c fsync=off -c shared_buffers=16MB -c max_wal_size=32MB -c min_wal_size=32MB"+
			" -c dynamic_shared_memory_type=mmap -c max_connections=%d", s.Port, MaxConnections))
}

// Stop stops the server and ends its connections.
func (s *Server) Stop() {
	s.t.Helper()
	s.run("pg_ctl", "stop", "-w", "-t", "60", "-D", s.data(), "-m", "fast")
}

func (s *Server) logged() string {
	b, _ := os.ReadFile(filepath.Join(s.dir, "log"))
	return string(b)
}

// Log is what the server has logged. Its settings for that are the defaults, as on the platform.
func (s *Server) Log() string { return s.logged() }

// Address is the server's address, whatever the environment.
func (s *Server) Address(string) (string, uint16) { return "127.0.0.1", s.Port }

// Open signs in to a database.
func (s *Server) Open(user, password, database string) (*pgx.Conn, error) {
	cfg, err := pgx.ParseConfig(fmt.Sprintf("host=127.0.0.1 port=%d sslmode=disable", s.Port))
	if err != nil {
		return nil, err
	}
	cfg.User, cfg.Password, cfg.Database = user, password, database
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	return pgx.ConnectConfig(ctx, cfg)
}

// Exec runs statements as the superuser, each on its own.
func (s *Server) Exec(database string, statements ...string) {
	s.t.Helper()
	c := s.admin(database)
	defer c.Close(context.Background())
	for _, st := range statements {
		if _, err := c.Exec(context.Background(), st, pgx.QueryExecModeSimpleProtocol); err != nil {
			s.t.Fatalf("%s: %v", st, err)
		}
	}
}

// Rows are the rows of a query of one text column.
func (s *Server) Rows(database, sql string) []string {
	s.t.Helper()
	c := s.admin(database)
	defer c.Close(context.Background())
	rows, err := c.Query(context.Background(), sql)
	if err != nil {
		s.t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		s.t.Fatalf("%s: %v", sql, err)
	}
	return out
}

func (s *Server) admin(database string) *pgx.Conn {
	s.t.Helper()
	c, err := s.Open("postgres", s.Password, database)
	if err != nil {
		s.t.Fatal(err)
	}
	return c
}
