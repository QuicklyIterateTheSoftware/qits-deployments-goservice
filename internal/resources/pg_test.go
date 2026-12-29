package resources

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// Ported from pghost/PgResourceProvisionerTest. The Java test ran the statements against an
// embedded postgres; ContainerPgAdmin hands them to a one-shot psql container, so what is asserted
// here is the container it starts (argv, network, env, secrets kept out of argv) and the script each
// arm of the idempotency matrix sends.

type dockerCall struct {
	Env  []string
	Args []string
}

type fakeDocker struct {
	mu        sync.Mutex
	calls     []dockerCall
	image     string // "" = no postgres service running
	runResult swarm.CmdResult
	runErr    error
	waitOut   string
	waitErr   error
	logs      string
}

func (d *fakeDocker) Run(_ context.Context, env []string, _ string, _ string, args ...string) (swarm.CmdResult, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, dockerCall{Env: append([]string(nil), env...), Args: append([]string(nil), args...)})
	switch args[0] {
	case "service":
		if d.image == "" {
			return swarm.CmdResult{ExitCode: 1, Stderr: "no such service"}, nil
		}
		return swarm.CmdResult{Stdout: d.image + "|||"}, nil
	case "run":
		return d.runResult, d.runErr
	case "wait":
		out := d.waitOut
		if out == "" {
			out = "0"
		}
		return swarm.CmdResult{Stdout: out + "\n"}, d.waitErr
	case "logs":
		return swarm.CmdResult{Stdout: d.logs}, nil
	case "rm":
		return swarm.CmdResult{}, nil
	}
	return swarm.CmdResult{ExitCode: 1}, errors.New("unexpected docker call")
}

func (d *fakeDocker) find(verb string) *dockerCall {
	for i := range d.calls {
		if d.calls[i].Args[0] == verb {
			return &d.calls[i]
		}
	}
	return nil
}

func newPgAdmin(d *fakeDocker) *ContainerPgAdmin {
	return &ContainerPgAdmin{Driver: swarm.NewDriver(swarm.Config{}, d), AdminPassword: "the-admin-password"}
}

func hasEnv(env []string, kv string) bool {
	for _, e := range env {
		if e == kv {
			return true
		}
	}
	return false
}

func scriptOf(t *testing.T, run *dockerCall) string {
	t.Helper()
	if run == nil {
		t.Fatal("no docker run")
	}
	n := len(run.Args)
	if run.Args[n-2] != "-c" {
		t.Fatalf("argv %v", run.Args)
	}
	return run.Args[n-1]
}

func TestNothingExistsSoBothAreCreatedAndTheFreshPasswordIsInEffect(t *testing.T) {
	d := &fakeDocker{image: "registry.example/qits/pg:18"}
	a := newPgAdmin(d)
	got, err := a.EnsureDatabase(context.Background(), "dev", "qits_prov_new", "qits_prov_new", "fresh-password", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got != "fresh-password" {
		t.Fatalf("in effect %q", got)
	}
	run := d.find("run")
	args := strings.Join(run.Args, " ")
	for _, want := range []string{
		"run -d --name qits-pgprov-", "--pull never", "--network qits-private",
		"-e PGHOST=dev-qits-oci-postgresql-private ", "-e PGUSER=postgres", "-e PGPASSWORD -e QITS_ROLE_PASSWORD",
		"--entrypoint sh registry.example/qits/pg:18 -c",
	} {
		if !strings.Contains(args, want) {
			t.Errorf("argv lacks %q: %s", want, args)
		}
	}
	// Secrets travel in the child env, never in argv.
	if strings.Contains(args, "fresh-password") || strings.Contains(args, "the-admin-password") {
		t.Fatalf("a secret leaked into argv: %s", args)
	}
	if !hasEnv(run.Env, "PGPASSWORD=the-admin-password") || !hasEnv(run.Env, "QITS_ROLE_PASSWORD=fresh-password") {
		t.Fatal("the passwords are handed through the env")
	}
	script := scriptOf(t, run)
	for _, want := range []string{
		`\getenv role_password QITS_ROLE_PASSWORD`,
		"SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'qits_prov_new') AS role_exists",
		// No password is recorded, so an existing role is rotated to the fresh one (reconcile).
		"ALTER ROLE qits_prov_new WITH LOGIN PASSWORD :'role_password';",
		"CREATE ROLE qits_prov_new LOGIN PASSWORD :'role_password';",
		// A database somebody else owns is handed back to its role.
		"ALTER DATABASE qits_prov_new OWNER TO qits_prov_new;",
		"CREATE DATABASE qits_prov_new OWNER qits_prov_new;",
		// The database is closed to every role but its own.
		"REVOKE ALL ON DATABASE qits_prov_new FROM public;",
		"GRANT CONNECT ON DATABASE qits_prov_new TO pg_monitor;",
		// qits-2248: the role may name its own toast, in its own database, on every ensure.
		`\c qits_prov_new`,
		"GRANT USAGE ON SCHEMA pg_toast TO qits_prov_new;",
		"-p 5432", "ON_ERROR_STOP=1",
	} {
		if !strings.Contains(script, want) {
			t.Errorf("script lacks %q:\n%s", want, script)
		}
	}
	// The container is waited for and removed.
	if w := d.find("wait"); w == nil || !strings.HasPrefix(w.Args[1], "qits-pgprov-") {
		t.Fatalf("calls %+v", d.calls)
	}
	if rm := d.find("rm"); rm == nil || rm.Args[1] != "-f" {
		t.Fatalf("calls %+v", d.calls)
	}
}

func TestASecondRunKeepsTheRecordedPassword(t *testing.T) {
	// The ordinary redeployment, and the arm that must never rotate.
	d := &fakeDocker{image: "pg:18"}
	stored := "the-stored-password"
	got, err := newPgAdmin(d).EnsureDatabase(context.Background(), "dev", "qits_a", "qits_a", "fresh-password", &stored)
	if err != nil || got != stored {
		t.Fatalf("in effect %q err %v", got, err)
	}
	run := d.find("run")
	script := scriptOf(t, run)
	if strings.Contains(script, "ALTER ROLE") {
		t.Fatalf("a recorded password must never be rotated:\n%s", script)
	}
	// ...yet a role that vanished is recreated with that recorded password (self-heal).
	if !strings.Contains(script, "CREATE ROLE qits_a LOGIN PASSWORD :'role_password';") || !hasEnv(run.Env, "QITS_ROLE_PASSWORD=the-stored-password") {
		t.Fatal("the role is recreated with the recorded password")
	}
}

func TestTheServerIsReachedOnTheConfiguredNetworkAsTheConfiguredAdmin(t *testing.T) {
	d := &fakeDocker{image: "pg:18"}
	a := newPgAdmin(d)
	a.AdminUser, a.PrivateNetwork, a.Timeout = "root", "custom-private", time.Second
	if _, err := a.EnsureDatabase(context.Background(), "prod", "qits_a", "qits_a", "f", nil); err != nil {
		t.Fatal(err)
	}
	args := strings.Join(d.find("run").Args, " ")
	if !strings.Contains(args, "--network custom-private") || !strings.Contains(args, "-e PGHOST=prod-qits-oci-postgresql-private") || !strings.Contains(args, "-e PGUSER=root") {
		t.Fatalf("argv %s", args)
	}
	// The image is the one the target server runs.
	if inspect := d.find("service"); inspect == nil || inspect.Args[len(inspect.Args)-1] != "prod-qits-oci-postgresql-private" {
		t.Fatalf("calls %+v", d.calls)
	}
}

func TestNetwork(t *testing.T) {
	if (&ContainerPgAdmin{}).network() != "qits-private" {
		t.Fatal("default")
	}
	if (&ContainerPgAdmin{PrivateNetwork: "priv"}).network() != "priv" {
		t.Fatal("configured network")
	}
	if (&ContainerPgAdmin{AdminUser: " "}).adminUser() != "postgres" {
		t.Fatal("blank admin user falls back to postgres")
	}
}

func TestAMonitorRoleHoldsPgMonitorAndConnectsToEveryDatabase(t *testing.T) {
	d := &fakeDocker{image: "pg:18"}
	got, err := newPgAdmin(d).EnsureMonitorRole(context.Background(), "dev", "qits_ci_monitor", "fresh", nil)
	if err != nil || got != "fresh" {
		t.Fatalf("in effect %q err %v", got, err)
	}
	script := scriptOf(t, d.find("run"))
	for _, want := range []string{
		"ALTER ROLE qits_ci_monitor WITH LOGIN PASSWORD :'role_password';",
		"CREATE ROLE qits_ci_monitor LOGIN PASSWORD :'role_password';",
		"GRANT pg_monitor TO qits_ci_monitor;",
		// The sweep reaches databases made before the grant to pg_monitor existed.
		"EXECUTE format('GRANT CONNECT ON DATABASE %I TO pg_monitor', d);",
		"WHERE datallowconn AND NOT datistemplate",
		"CREATE EXTENSION IF NOT EXISTS pg_stat_statements;",
	} {
		if !strings.Contains(script, want) {
			t.Errorf("script lacks %q:\n%s", want, script)
		}
	}
	if strings.Contains(script, "CREATE DATABASE") {
		t.Fatal("a monitor role owns no database")
	}

	d2 := &fakeDocker{image: "pg:18"}
	stored := "kept"
	got, err = newPgAdmin(d2).EnsureMonitorRole(context.Background(), "dev", "qits_ci_monitor", "fresh", &stored)
	if err != nil || got != "kept" || strings.Contains(scriptOf(t, d2.find("run")), "ALTER ROLE") {
		t.Fatalf("a recorded monitor password is never rotated: %q %v", got, err)
	}
}

func TestAPostgresThatIsNotRunningIsRefusedNamingIt(t *testing.T) {
	a := newPgAdmin(&fakeDocker{})
	_, err := a.EnsureDatabase(context.Background(), "dev", "qits_a", "qits_a", "f", nil)
	mustContain(t, err, "dev-qits-oci-postgresql-private is not running")
	_, err = a.EnsureMonitorRole(context.Background(), "dev", "qits_a_monitor", "f", nil)
	mustContain(t, err, "dev-qits-oci-postgresql-private is not running")
}

func TestARefusedProvisioningCarriesPostgresOwnWordsAndNoPassword(t *testing.T) {
	// The container ran and psql failed: its log tail is the detail, with every secret redacted.
	d := &fakeDocker{image: "pg:18", waitOut: "3", logs: "ERROR: permission denied for fresh-password and the-admin-password"}
	_, err := newPgAdmin(d).EnsureDatabase(context.Background(), "dev", "qits_prov_refused", "qits_prov_refused", "fresh-password", nil)
	mustContain(t, err, "qits_prov_refused", "psql container exited 3", "permission denied")
	if strings.Contains(err.Error(), "fresh-password") || strings.Contains(err.Error(), "the-admin-password") {
		t.Fatalf("a secret leaked: %v", err)
	}
	if logs := d.find("logs"); logs == nil || strings.Join(logs.Args[:3], " ") != "logs --tail 200" {
		t.Fatalf("calls %+v", d.calls)
	}
	if d.find("rm") == nil {
		t.Fatal("the container is removed even when it failed")
	}

	// docker run itself refusing.
	d = &fakeDocker{image: "pg:18", runResult: swarm.CmdResult{ExitCode: 125, Stderr: "network qits-net not found the-admin-password"}}
	_, err = newPgAdmin(d).EnsureMonitorRole(context.Background(), "dev", "qits_a_monitor", "a-role-password", nil)
	mustContain(t, err, "qits_a_monitor", "docker run failed", "network qits-net not found")
	if strings.Contains(err.Error(), "the-admin-password") {
		t.Fatalf("a secret leaked: %v", err)
	}
	if d.find("wait") != nil {
		t.Fatal("nothing to wait for")
	}

	// The docker binary failing to start, and the wait failing.
	d = &fakeDocker{image: "pg:18", runErr: errors.New("exec: docker not found")}
	_, err = newPgAdmin(d).EnsureDatabase(context.Background(), "dev", "qits_a", "qits_a", "f", nil)
	mustContain(t, err, "docker not found")
	d = &fakeDocker{image: "pg:18", waitErr: errors.New("wait interrupted")}
	_, err = newPgAdmin(d).EnsureDatabase(context.Background(), "dev", "qits_a", "qits_a", "f", nil)
	mustContain(t, err, "wait interrupted")
}

// qits-5570: only the server's answer is a refusal. Anything else may work a little later.
func TestAServerThatCannotBeReachedIsNoRefusal(t *testing.T) {
	for name, c := range map[string]struct {
		docker  *fakeDocker
		reached bool
	}{
		"no service":           {&fakeDocker{}, false},
		"docker is silent":     {&fakeDocker{image: "pg:18", runErr: errors.New("timeout")}, false},
		"docker does not run":  {&fakeDocker{image: "pg:18", runResult: swarm.CmdResult{ExitCode: 125, Stderr: "Cannot connect to the Docker daemon"}}, false},
		"docker stops waiting": {&fakeDocker{image: "pg:18", waitErr: errors.New("timeout")}, false},
		"no connection":        {&fakeDocker{image: "pg:18", waitOut: "2", logs: "psql: error: connection refused"}, false},
		"a wrong password":     {&fakeDocker{image: "pg:18", waitOut: "2", logs: "FATAL: password authentication failed for user"}, true},
		"a refused statement":  {&fakeDocker{image: "pg:18", waitOut: "3", logs: "ERROR: permission denied"}, true},
	} {
		_, err := newPgAdmin(c.docker).EnsureDatabase(context.Background(), "dev", "d", "r", "p", nil)
		if err == nil || domain.IsNotReached(err) == c.reached {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// qits-5496: the image declares a volume, so each container has an unnamed one, which goes with it.
func TestThePsqlContainerIsRemovedWithItsUnnamedVolume(t *testing.T) {
	for name, d := range map[string]*fakeDocker{
		"psql succeeds":        {image: "pg:18"},
		"psql fails":           {image: "pg:18", waitOut: "3"},
		"docker stops waiting": {image: "pg:18", waitErr: errors.New("timeout")},
	} {
		_, _ = newPgAdmin(d).EnsureDatabase(context.Background(), "dev", "qits_a", "qits_a", "f", nil)
		run, rm := d.find("run"), d.find("rm")
		if run == nil || rm == nil || !slices.Equal(rm.Args, []string{"rm", "-f", "-v", run.Args[3]}) {
			t.Fatalf("%s: calls %+v", name, d.calls)
		}
		// It mounts no volume of anybody else.
		for _, arg := range run.Args {
			if arg == "-v" || strings.HasPrefix(arg, "--volume") || strings.HasPrefix(arg, "--mount") {
				t.Fatalf("%s: argv %v", name, run.Args)
			}
		}
	}
}
