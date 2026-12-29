package resources

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// ContainerPgAdmin converges roles and databases using a one-shot psql container on the target
// Postgres server's network (matching ContainerResourceProvisioner in qits-deployments-service).
// Secrets are passed via child process env (-e PGPASSWORD -e QITS_ROLE_PASSWORD), never in argv.
type ContainerPgAdmin struct {
	Driver         *swarm.Driver
	AdminUser      string
	AdminPassword  string
	PrivateNetwork string
	Timeout        time.Duration
}

func (a *ContainerPgAdmin) adminUser() string {
	if strings.TrimSpace(a.AdminUser) != "" {
		return a.AdminUser
	}
	return "postgres"
}

func (a *ContainerPgAdmin) network() string {
	if a.PrivateNetwork != "" {
		return a.PrivateNetwork
	}
	return "qits-private"
}

func (a *ContainerPgAdmin) postgresImage(ctx context.Context, envName string) (string, error) {
	host := ServerHost(envName)
	info, ok := a.Driver.RunningImage(ctx, host)
	if !ok || strings.TrimSpace(info.Image) == "" {
		return "", domain.NotReached(fmt.Errorf("postgres service %s is not running; cannot provision resources", host))
	}
	return info.Image, nil
}

// EnsureDatabase converges role + database + grants using the 4-arm idempotency matrix.
func (a *ContainerPgAdmin) EnsureDatabase(ctx context.Context, envName, dbName, roleName, freshPassword string, storedPassword *string) (string, error) {
	image, err := a.postgresImage(ctx, envName)
	if err != nil {
		return "", err
	}
	inEffect := freshPassword
	rotateIfExists := true
	if storedPassword != nil {
		inEffect = *storedPassword
		rotateIfExists = false
	}

	host := ServerHost(envName)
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

	if err := a.runOneShot(ctx, host, image, script, inEffect); err != nil {
		return "", fmt.Errorf("provisioning database %s in %s failed: %w", dbName, envName, err)
	}
	return inEffect, nil
}

// EnsureMonitorRole converges a postgresql-monitor role, pg_monitor grant, connect sweep, and pg_stat_statements.
func (a *ContainerPgAdmin) EnsureMonitorRole(ctx context.Context, envName, roleName, freshPassword string, storedPassword *string) (string, error) {
	image, err := a.postgresImage(ctx, envName)
	if err != nil {
		return "", err
	}
	inEffect := freshPassword
	rotateIfExists := true
	if storedPassword != nil {
		inEffect = *storedPassword
		rotateIfExists = false
	}

	host := ServerHost(envName)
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

	if err := a.runOneShot(ctx, host, image, script, inEffect); err != nil {
		return "", fmt.Errorf("provisioning monitor role %s in %s failed: %w", roleName, envName, err)
	}
	return inEffect, nil
}

func conditionalAlterRole(roleName string, rotate bool) string {
	if !rotate {
		return "-- role exists and password is stored: no-op"
	}
	return fmt.Sprintf("ALTER ROLE %s WITH LOGIN PASSWORD :'role_password';", roleName)
}

// runOneShot runs a script of psql. Its error is domain.NotReached unless the server refused the script:
// a container that docker does not run says nothing about what was to be provisioned.
func (a *ContainerPgAdmin) runOneShot(ctx context.Context, pgHost, image, script, rolePassword string) error {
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
		"--network", a.network(),
		"-e", "PGHOST=" + pgHost,
		"-e", "PGUSER=" + a.adminUser(),
		"-e", "PGPASSWORD",
		"-e", "QITS_ROLE_PASSWORD",
		"--entrypoint", "sh",
		image, "-c", script,
	}
	runRes, err := a.Driver.Runner.Run(ctx, env, "", a.Driver.Cfg.Binary, args...)
	if err != nil {
		return domain.NotReached(err)
	}
	if runRes.ExitCode != 0 {
		return domain.NotReached(fmt.Errorf("docker run failed: %s", redact(runRes.Combined(), a.AdminPassword, rolePassword)))
	}
	defer func() {
		rmCtx, rmCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer rmCancel()
		// -v: the image declares a volume, and docker makes an unnamed one for each container (qits-5496).
		// Docker never removes a named volume with it.
		_, _ = a.Driver.Runner.Run(rmCtx, a.Driver.Cfg.Credentials.ChildEnv(), "", a.Driver.Cfg.Binary, "rm", "-f", "-v", cname)
	}()

	waitRes, err := a.Driver.Runner.Run(ctx, a.Driver.Cfg.Credentials.ChildEnv(), "", a.Driver.Cfg.Binary, "wait", cname)
	if err != nil {
		return domain.NotReached(err)
	}
	exitText := strings.TrimSpace(waitRes.Stdout)
	if waitRes.ExitCode != 0 || exitText != "0" {
		logRes, _ := a.Driver.Runner.Run(ctx, a.Driver.Cfg.Credentials.ChildEnv(), "", a.Driver.Cfg.Binary, "logs", "--tail", "200", cname)
		output := redact(logRes.Combined(), a.AdminPassword, rolePassword)
		err := fmt.Errorf("psql container exited %s: %s", exitText, output)
		// psql exits with 2 when it has no connection.
		if waitRes.ExitCode != 0 || exitText == "2" && !strings.Contains(output, "authentication failed") {
			return domain.NotReached(err)
		}
		return err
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
