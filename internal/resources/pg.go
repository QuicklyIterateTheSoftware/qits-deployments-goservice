package resources

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// ContainerPgAdmin converges roles and databases using a one-shot psql container on the target
// Postgres server's network (matching ContainerResourceProvisioner in qits-deployments-service).
// Secrets are passed via child process env (-e PGPASSWORD -e QITS_ROLE_PASSWORD), never in argv.
type ContainerPgAdmin struct {
	Driver         *swarm.Driver
	AdminUser      string
	AdminPassword  string
	FlatNetwork    string
	PrivateNetwork string
	Timeout        time.Duration
}

func (a *ContainerPgAdmin) adminUser() string {
	if strings.TrimSpace(a.AdminUser) != "" {
		return a.AdminUser
	}
	return "postgres"
}

func (a *ContainerPgAdmin) networkFor(server string) string {
	if server == ServerPrivate {
		if a.PrivateNetwork != "" {
			return a.PrivateNetwork
		}
		return "qits-private"
	}
	if a.FlatNetwork != "" {
		return a.FlatNetwork
	}
	return "qits-net"
}

func (a *ContainerPgAdmin) postgresImage(ctx context.Context, server, envName string) (string, error) {
	host := ServerHost(server, envName)
	info, ok := a.Driver.RunningImage(ctx, host)
	if !ok || strings.TrimSpace(info.Image) == "" {
		return "", fmt.Errorf("postgres service %s is not running; cannot provision resources", host)
	}
	return info.Image, nil
}

// EnsureDatabase converges role + database + grants using the 4-arm idempotency matrix.
func (a *ContainerPgAdmin) EnsureDatabase(ctx context.Context, server, envName, dbName, roleName, freshPassword string, storedPassword *string) (string, error) {
	image, err := a.postgresImage(ctx, server, envName)
	if err != nil {
		return "", err
	}
	inEffect := freshPassword
	rotateIfExists := true
	if storedPassword != nil {
		inEffect = *storedPassword
		rotateIfExists = false
	}

	host := ServerHost(server, envName)
	roleAction := fmt.Sprintf(`
SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '%s') AS role_exists \gset
\if :role_exists
%s
\else
CREATE ROLE %s LOGIN PASSWORD :'role_password';
\endif
SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = '%s') AS db_exists \gset
\if :db_exists
ALTER DATABASE %s OWNER TO %s;
\else
CREATE DATABASE %s OWNER %s;
REVOKE ALL ON DATABASE %s FROM public;
\endif
GRANT CONNECT ON DATABASE %s TO pg_monitor;
\c %s
GRANT USAGE ON SCHEMA pg_toast TO %s;
`,
		roleName,
		conditionalAlterRole(roleName, rotateIfExists),
		roleName,
		dbName,
		dbName, roleName,
		dbName, roleName,
		dbName,
		dbName,
		dbName,
		roleName,
	)

	script := fmt.Sprintf(`set -eu
psql -v ON_ERROR_STOP=1 -h "$PGHOST" -p %d -U "$PGUSER" -d postgres <<'EOSQL'
\getenv role_password QITS_ROLE_PASSWORD
%s
EOSQL
`, PostgresPort, roleAction)

	if err := a.runOneShot(ctx, server, host, image, script, inEffect); err != nil {
		return "", fmt.Errorf("provisioning database %s on %s/%s failed: %w", dbName, server, envName, err)
	}
	return inEffect, nil
}

// EnsureMonitorRole converges a postgresql-monitor role, pg_monitor grant, connect sweep, and pg_stat_statements.
func (a *ContainerPgAdmin) EnsureMonitorRole(ctx context.Context, server, envName, roleName, freshPassword string, storedPassword *string) (string, error) {
	image, err := a.postgresImage(ctx, server, envName)
	if err != nil {
		return "", err
	}
	inEffect := freshPassword
	rotateIfExists := true
	if storedPassword != nil {
		inEffect = *storedPassword
		rotateIfExists = false
	}

	host := ServerHost(server, envName)
	sql := fmt.Sprintf(`
SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '%s') AS role_exists \gset
\if :role_exists
%s
\else
CREATE ROLE %s LOGIN PASSWORD :'role_password';
\endif
GRANT pg_monitor TO %s;
DO $$
DECLARE d name;
BEGIN
  FOR d IN SELECT datname FROM pg_database WHERE datallowconn AND NOT datistemplate LOOP
    EXECUTE format('GRANT CONNECT ON DATABASE %%I TO pg_monitor', d);
  END LOOP;
END
$$;
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
`, roleName, conditionalAlterRole(roleName, rotateIfExists), roleName, roleName)

	script := fmt.Sprintf(`set -eu
psql -v ON_ERROR_STOP=1 -h "$PGHOST" -p %d -U "$PGUSER" -d postgres <<'EOSQL'
\getenv role_password QITS_ROLE_PASSWORD
%s
EOSQL
`, PostgresPort, sql)

	if err := a.runOneShot(ctx, server, host, image, script, inEffect); err != nil {
		return "", fmt.Errorf("provisioning monitor role %s on %s/%s failed: %w", roleName, server, envName, err)
	}
	return inEffect, nil
}

func conditionalAlterRole(roleName string, rotate bool) string {
	if !rotate {
		return "-- role exists and password is stored: no-op"
	}
	return fmt.Sprintf("ALTER ROLE %s WITH LOGIN PASSWORD :'role_password';", roleName)
}

func (a *ContainerPgAdmin) runOneShot(ctx context.Context, server, pgHost, image, script, rolePassword string) error {
	timeout := a.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var randBytes [6]byte
	_, _ = rand.Read(randBytes[:])
	cname := "qits-pgprov-" + hex.EncodeToString(randBytes[:])

	env := append(a.Driver.Cfg.Credentials.ChildEnv(),
		"PGPASSWORD="+a.AdminPassword,
		"QITS_ROLE_PASSWORD="+rolePassword,
	)
	args := []string{
		"run", "-d",
		"--name", cname,
		"--pull", "never",
		"--network", a.networkFor(server),
		"-e", "PGHOST=" + pgHost,
		"-e", "PGUSER=" + a.adminUser(),
		"-e", "PGPASSWORD",
		"-e", "QITS_ROLE_PASSWORD",
		"--entrypoint", "sh",
		image, "-c", script,
	}
	runRes, err := a.Driver.Runner.Run(ctx, env, "", a.Driver.Cfg.Binary, args...)
	if err != nil {
		return err
	}
	if runRes.ExitCode != 0 {
		return fmt.Errorf("docker run failed: %s", redact(runRes.Combined(), a.AdminPassword, rolePassword))
	}
	defer func() {
		rmCtx, rmCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer rmCancel()
		_, _ = a.Driver.Runner.Run(rmCtx, a.Driver.Cfg.Credentials.ChildEnv(), "", a.Driver.Cfg.Binary, "rm", "-f", cname)
	}()

	waitRes, err := a.Driver.Runner.Run(ctx, a.Driver.Cfg.Credentials.ChildEnv(), "", a.Driver.Cfg.Binary, "wait", cname)
	if err != nil {
		return err
	}
	exitText := strings.TrimSpace(waitRes.Stdout)
	if waitRes.ExitCode != 0 || exitText != "0" {
		logRes, _ := a.Driver.Runner.Run(ctx, a.Driver.Cfg.Credentials.ChildEnv(), "", a.Driver.Cfg.Binary, "logs", "--tail", "200", cname)
		return fmt.Errorf("psql container exited %s: %s", exitText, redact(logRes.Combined(), a.AdminPassword, rolePassword))
	}
	return nil
}

func redact(text string, secrets ...string) string {
	out := text
	for _, s := range secrets {
		if s != "" {
			out = strings.ReplaceAll(out, s, "***")
		}
	}
	return out
}
