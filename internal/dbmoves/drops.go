package dbmoves

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// The retired-database sweep (qits-4313). Retiring an application keeps its Postgres
// databases. Seven days later this sweep drops each database and its role and deletes the
// resource row. It also finds applications retired earlier and gives them a drop date.

// DefaultDropDelay is how long a retired application's database is kept before it is dropped.
const DefaultDropDelay = 7 * 24 * time.Hour

// Reasons stored with a drop date.
const (
	DropReasonRetired = "retired"
	DropReasonFound   = "found-retired"
)

// ServerSQL runs admin SQL on the database server `server` of environment envName.
type ServerSQL interface {
	// Exec runs each statement in order, outside a transaction, and stops at the first error.
	Exec(ctx context.Context, server, envName string, statements []string) error
	// Databases lists every database on the server.
	Databases(ctx context.Context, server, envName string) ([]string, error)
}

// safeName is the set of names the sweep puts into SQL. Platform names are lower case with
// underscores or dashes; anything else is left alone and logged.
var safeName = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,62}$`)

// systemDatabases are never dropped or reported.
var systemDatabases = map[string]bool{"postgres": true, "template0": true, "template1": true}

func (s *Service) dropDelay() time.Duration {
	if s.DropDelay > 0 {
		return s.DropDelay
	}
	return DefaultDropDelay
}

func (s *Service) serverSQL() ServerSQL {
	if s.ServerSQL != nil {
		return s.ServerSQL
	}
	if s.Driver == nil || strings.TrimSpace(s.AdminPassword) == "" {
		return nil
	}
	return containerSQL{s: s}
}

func (s *Service) dropHeld(database string) bool {
	return slices.Contains(s.DropHold, database)
}

// ownDatabase is the database this deployer runs on. The sweep never drops it.
func (s *Service) ownDatabase() string {
	if s.Pool == nil || s.Pool.Pool == nil {
		return ""
	}
	return s.Pool.Config().ConnConfig.Database
}

// MarkRetired gives every Postgres resource of appName in envName a drop date DropDelay from
// now. A resource that already has a drop date keeps it. Retire calls it.
func (s *Service) MarkRetired(ctx context.Context, appName, envName string) error {
	now := time.Now().UTC()
	rows, err := store.New(s.Pool).MarkResourcesForDrop(ctx, store.MarkResourcesForDropParams{
		DropAfter: now.Add(s.dropDelay()), MarkedAt: now, Reason: DropReasonRetired,
		ApplicationName: appName, EnvironmentName: &envName,
	})
	if err != nil {
		s.log().Warn("could not give the retired application's databases a drop date",
			"application", appName, "environment", envName, "error", err)
		return err
	}
	for _, r := range rows {
		s.log().Info("retired application's database resource gets a drop date",
			"application", appName, "environment", envName, "resourceId", r.ResourceID,
			"dropAfter", r.DropAfter.UTC(), "reason", DropReasonRetired)
	}
	return nil
}

// SweepRetiredDatabases runs one pass of the retired-database sweep. It runs at boot and on a
// timer, on the deploy worker, so it never runs beside a deployment.
func (s *Service) SweepRetiredDatabases(ctx context.Context) {
	exec := s.serverSQL()
	if exec == nil {
		return
	}
	q := store.New(s.Pool)
	now := time.Now().UTC()
	log := s.log()

	if _, err := q.DeleteOrphanResourceDrops(ctx); err != nil {
		log.Warn("retired-database sweep: could not clear drop dates of gone resources", "error", err)
		return
	}
	cancelled, err := q.UnmarkLiveResourceDrops(ctx)
	if err != nil {
		log.Warn("retired-database sweep: could not cancel drop dates of live applications", "error", err)
		return
	}
	for _, c := range cancelled {
		log.Info("retired-database sweep: drop cancelled, the application is no longer retired",
			"application", c.ApplicationName, "environment", deref(c.EnvironmentName), "server", c.Server,
			"database", deref(c.DatabaseName), "resourceId", c.ID)
	}
	marked, err := q.MarkRetiredResourcesForDrop(ctx, store.MarkRetiredResourcesForDropParams{
		DropAfter: now.Add(s.dropDelay()), MarkedAt: now, Reason: DropReasonFound,
	})
	if err != nil {
		log.Warn("retired-database sweep: could not give retired applications' databases a drop date", "error", err)
		return
	}
	for _, m := range marked {
		log.Info("retired-database sweep: retired application's database resource gets a drop date",
			"resourceId", m.ResourceID, "dropAfter", m.DropAfter.UTC(), "reason", DropReasonFound)
	}

	due, err := q.ListDueResourceDrops(ctx, now)
	if err != nil {
		log.Warn("retired-database sweep: could not list due drops", "error", err)
		return
	}
	listings := map[serverKey]map[string]bool{}
	for _, d := range due {
		s.dropOne(ctx, exec, q, d, listings)
	}
	s.reportUnclaimed(ctx, exec, q, listings)
}

type serverKey struct{ env, server string }

// databasesOn lists the databases of one server once per sweep. nil means the list is unknown.
func (s *Service) databasesOn(ctx context.Context, exec ServerSQL, key serverKey, listings map[serverKey]map[string]bool) map[string]bool {
	if got, ok := listings[key]; ok {
		return got
	}
	names, err := exec.Databases(ctx, key.server, key.env)
	if err != nil {
		s.log().Warn("retired-database sweep: could not list the databases of a server",
			"environment", key.env, "server", key.server, "error", err)
		listings[key] = nil
		return nil
	}
	set := map[string]bool{}
	for _, n := range names {
		set[n] = true
	}
	listings[key] = set
	return set
}

func (s *Service) dropOne(ctx context.Context, exec ServerSQL, q *store.Queries, d store.ListDueResourceDropsRow, listings map[serverKey]map[string]bool) {
	envName, database, role := deref(d.EnvironmentName), deref(d.DatabaseName), deref(d.RoleName)
	log := s.log().With("application", d.ApplicationName, "environment", envName, "server", d.Server,
		"database", database, "role", role, "resourceId", d.ID, "dropAfter", d.DropAfter.UTC(), "dropReason", d.Reason)

	if database != "" && s.dropHeld(database) {
		log.Info("retired-database sweep: database is held by QITS_DEPLOYMENTS_DATABASE_DROP_HOLD, kept with its row")
		return
	}
	if database != "" && database == s.ownDatabase() {
		log.Warn("retired-database sweep: this is the deployer's own database, kept with its row")
		return
	}
	others, err := q.ListResourcesOnServer(ctx, store.ListResourcesOnServerParams{EnvironmentName: d.EnvironmentName, Server: d.Server})
	if err != nil {
		log.Warn("retired-database sweep: could not read the server's other resources, tried again next sweep", "error", err)
		return
	}
	var sharedWith, roleSharedWith []string
	for _, o := range others {
		if o.ID == d.ID {
			continue
		}
		if database != "" && deref(o.DatabaseName) == database {
			sharedWith = append(sharedWith, o.ApplicationName)
		}
		if role != "" && deref(o.RoleName) == role {
			roleSharedWith = append(roleSharedWith, o.ApplicationName)
		}
	}

	if len(sharedWith) > 0 {
		s.deleteRow(ctx, q, log, d.ID, "the database is also claimed by "+strings.Join(sharedWith, ", ")+" on this server: kept, only this row goes")
		return
	}

	var stmts []string
	reason := "the application is retired and its drop date has passed"
	if database != "" && !systemDatabases[database] {
		if !safeName.MatchString(database) {
			log.Warn("retired-database sweep: database name is not safe to put into SQL, left alone")
			return
		}
		listed := s.databasesOn(ctx, exec, serverKey{envName, d.Server}, listings)
		if listed != nil && !listed[database] {
			reason = "stale: the database no longer exists on its server"
		} else {
			stmts = append(stmts, fmt.Sprintf("DROP DATABASE IF EXISTS %s;", pgx.Identifier{database}.Sanitize()))
		}
	}
	keepRole := role == "" || role == s.adminUser() || systemDatabases[role] || s.dropHeld(role) || len(roleSharedWith) > 0
	if !keepRole {
		if !safeName.MatchString(role) {
			log.Warn("retired-database sweep: role name is not safe to put into SQL, left alone")
			return
		}
		stmts = append(stmts, fmt.Sprintf("DROP ROLE IF EXISTS %s;", pgx.Identifier{role}.Sanitize()))
	} else if len(roleSharedWith) > 0 {
		log = log.With("roleKeptFor", strings.Join(roleSharedWith, ", "))
	}

	if len(stmts) > 0 {
		if err := exec.Exec(ctx, d.Server, envName, stmts); err != nil {
			log.Warn("retired-database sweep: drop failed, tried again next sweep", "error", err)
			return
		}
		log.Info("retired-database sweep: dropped", "statements", strings.Join(stmts, " "), "reason", reason)
	}
	s.deleteRow(ctx, q, log, d.ID, reason)
}

func (s *Service) deleteRow(ctx context.Context, q *store.Queries, log *slog.Logger, id, reason string) {
	if err := q.DeleteResourceByID(ctx, id); err != nil {
		log.Warn("retired-database sweep: could not delete the resource row, tried again next sweep", "error", err)
		return
	}
	if _, err := q.ClearResourceDrop(ctx, id); err != nil {
		log.Warn("retired-database sweep: could not clear the drop date of the deleted row", "error", err)
	}
	log.Info("retired-database sweep: resource row deleted", "reason", reason)
}

// reportUnclaimed logs databases that no resource row names. The deployer did not create them,
// so it never drops them. Every environment's two servers are listed.
func (s *Service) reportUnclaimed(ctx context.Context, exec ServerSQL, q *store.Queries, listings map[serverKey]map[string]bool) {
	envs, err := q.ListEnvironments(ctx)
	if err != nil {
		s.log().Warn("retired-database sweep: could not list environments for the unclaimed-database report", "error", err)
		return
	}
	kept, err := q.ListUndroppedKeptDatabases(ctx)
	if err != nil {
		s.log().Warn("retired-database sweep: could not list kept database copies", "error", err)
		return
	}
	for _, env := range envs {
		for _, server := range []string{resources.ServerPublic, resources.ServerPrivate} {
			key := serverKey{env.Name, server}
			listed := s.databasesOn(ctx, exec, key, listings)
			if listed == nil {
				continue
			}
			envName := env.Name
			rows, err := q.ListResourcesOnServer(ctx, store.ListResourcesOnServerParams{EnvironmentName: &envName, Server: server})
			if err != nil {
				s.log().Warn("retired-database sweep: could not read the server's resources", "environment", env.Name, "server", server, "error", err)
				continue
			}
			claimed := map[string]bool{}
			for _, r := range rows {
				claimed[deref(r.DatabaseName)] = true
			}
			names := make([]string, 0, len(listed))
			for n := range listed {
				names = append(names, n)
			}
			slices.Sort(names)
			for _, n := range names {
				if systemDatabases[n] || claimed[n] || slices.Contains(kept, n) {
					continue
				}
				s.log().Warn("retired-database sweep: database has no resource row; reported, never dropped",
					"environment", env.Name, "server", server, "database", n)
			}
		}
	}
}

// containerSQL runs psql in a one-shot container of the server's own image, the same way the
// kept-database drop of a move does.
type containerSQL struct{ s *Service }

var errServerNotRunning = errors.New("the database server is not running")

func (c containerSQL) image(ctx context.Context, server, envName string) (string, string, error) {
	host := resources.ServerHost(server, envName)
	info, ok := c.s.Driver.RunningImage(ctx, host)
	if !ok || info.Image == "" {
		return "", "", fmt.Errorf("%w: %s", errServerNotRunning, host)
	}
	return host, info.Image, nil
}

func (c containerSQL) Exec(ctx context.Context, server, envName string, statements []string) error {
	host, image, err := c.image(ctx, server, envName)
	if err != nil {
		return err
	}
	var b strings.Builder
	b.WriteString("set -eu\n")
	for _, st := range statements {
		// Names passed safeName, so the statement holds no single quote.
		fmt.Fprintf(&b, "psql -v ON_ERROR_STOP=1 -h \"$PGHOST\" -p 5432 -U \"$PGUSER\" -d postgres -c '%s'\n", st)
	}
	return c.s.runScript(ctx, server, host, image, "drop-retired", "retired-"+server, b.String())
}

func (c containerSQL) Databases(ctx context.Context, server, envName string) ([]string, error) {
	host, image, err := c.image(ctx, server, envName)
	if err != nil {
		return nil, err
	}
	script := "set -eu\npsql -v ON_ERROR_STOP=1 -h \"$PGHOST\" -p 5432 -U \"$PGUSER\" -d postgres -At -c 'SELECT datname FROM pg_database ORDER BY 1'\n"
	out, err := c.s.runScriptOutput(ctx, server, host, image, "list-databases", "retired-"+server, script, true)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, line := range strings.Split(out, "\n") {
		if line = strings.TrimSpace(line); line != "" {
			names = append(names, line)
		}
	}
	return names, nil
}

func deref(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
