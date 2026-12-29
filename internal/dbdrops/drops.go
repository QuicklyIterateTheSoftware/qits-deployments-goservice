// Package dbdrops is the retired-database sweep (qits-4313). Retiring an application keeps its
// Postgres databases. Seven days later this sweep drops each database and its role and deletes
// the resource row, unless the retirement asked to keep them (qits-5690). It also finds applications retired earlier and gives them a drop date.
package dbdrops

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// DefaultDropDelay is how long a retired application's database is kept before it is dropped.
const DefaultDropDelay = 7 * 24 * time.Hour

// Reasons stored with a drop date.
const (
	DropReasonRetired = "retired"
	DropReasonFound   = "found-retired"
	DropReasonHeld    = "held"
	// DropReasonDropping is a database that the sweep is deleting; it cannot be held any more.
	DropReasonDropping = "dropping"
)

// errNothingRan is a drop that failed before its first statement.
var errNothingRan = errors.New("no statement ran")

// ErrDropping refuses a hold or a deployment that comes too late.
var ErrDropping = errors.New("the database is being deleted right now")

// heldUntil is the drop date of a held database: one that never comes. A deployer from before
// qits-5690 honours it too, so a rollback of this service drops no held database.
var heldUntil = time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)

// Service runs the sweep.
type Service struct {
	Pool           *db.Pool
	Driver         *swarm.Driver
	AdminUser      string
	AdminPassword  string
	PrivateNetwork string
	Log            *slog.Logger

	// DropHold names databases the sweep never drops.
	DropHold []string
	// DropDelay is how long a retired application's database is kept; zero means DefaultDropDelay.
	DropDelay time.Duration
	// ServerSQL runs admin SQL on the database server; nil means a one-shot psql container.
	ServerSQL ServerSQL
}

// ServerSQL runs admin SQL on the database server of environment envName.
type ServerSQL interface {
	// Exec runs each statement in order, outside a transaction, and stops at the first error. The
	// error is an errNothingRan when it is certain that none ran.
	Exec(ctx context.Context, envName string, statements []string) error
	// Databases lists every database on the server.
	Databases(ctx context.Context, envName string) ([]string, error)
}

func (s *Service) log() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.Default()
}

func (s *Service) adminUser() string {
	if strings.TrimSpace(s.AdminUser) != "" {
		return s.AdminUser
	}
	return "postgres"
}

func (s *Service) network() string {
	if s.PrivateNetwork != "" {
		return s.PrivateNetwork
	}
	return "qits-private"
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
// now. A resource that already has a drop date keeps it. keep true holds them instead, and keep
// false ends such a hold with a new date; nil leaves a hold as it is. Retire calls it.
func (s *Service) MarkRetired(ctx context.Context, appName, envName string, keep *bool) error {
	now := time.Now().UTC()
	log := s.log().With("application", appName, "environment", envName)
	q := store.New(s.Pool)
	if keep != nil && *keep {
		if err := domain.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
			q := store.New(tx)
			if err := q.HoldResourceDrops(ctx, store.HoldResourceDropsParams{
				DropAfter: heldUntil, MarkedAt: now, Reason: DropReasonHeld,
				ApplicationName: appName, EnvironmentName: &envName,
			}); err != nil {
				return err
			}
			dropping, err := q.IsDroppingResourcesOf(ctx, store.IsDroppingResourcesOfParams{ApplicationName: appName, EnvironmentName: &envName})
			if err == nil && dropping {
				err = ErrDropping
			}
			return err
		}); err != nil {
			log.Warn("could not hold the retired application's databases", "error", err)
			return err
		}
		log.Info("retired application's databases are held")
		return nil
	}
	if keep != nil {
		if err := q.ReleaseResourceDropHolds(ctx, store.ReleaseResourceDropHoldsParams{
			Reason: DropReasonHeld, ApplicationName: appName, EnvironmentName: &envName,
		}); err != nil {
			log.Warn("could not end the hold of the retired application's databases", "error", err)
			return err
		}
	}
	rows, err := q.MarkResourcesForDrop(ctx, store.MarkResourcesForDropParams{
		DropAfter: now.Add(s.dropDelay()), MarkedAt: now, Reason: DropReasonRetired,
		ApplicationName: appName, EnvironmentName: &envName,
	})
	if err != nil {
		log.Warn("could not give the retired application's databases a drop date", "error", err)
		return err
	}
	for _, r := range rows {
		log.Info("retired application's database resource gets a drop date",
			"resourceId", r.ResourceID, "dropAfter", r.DropAfter.UTC(), "reason", DropReasonRetired)
	}
	return nil
}

// RenewHold makes a hold count from now, so that a deployment from before does not end it.
func (s *Service) RenewHold(ctx context.Context, appName, envName string) error {
	return store.New(s.Pool).RenewResourceDropHolds(ctx, store.RenewResourceDropHoldsParams{
		MarkedAt: time.Now().UTC(), ApplicationName: appName, EnvironmentName: &envName,
	})
}

// KeepForDeployment takes the drop dates of appName in envName away in the transaction that records a
// deployment, for one recorded beside the deploy worker, where the sweep may be running. It answers
// ErrDropping when the sweep has taken the database already: the application would start on an empty one.
func KeepForDeployment(ctx context.Context, q *store.Queries, appName, envName string) error {
	if err := q.ClearResourceDropDatesOf(ctx, store.ClearResourceDropDatesOfParams{ApplicationName: appName, EnvironmentName: &envName}); err != nil {
		return err
	}
	dropping, err := q.IsDroppingResourcesOf(ctx, store.IsDroppingResourcesOfParams{ApplicationName: appName, EnvironmentName: &envName})
	if err == nil && dropping {
		err = ErrDropping
	}
	return err
}

// PlannedDrop says what becomes of one database of a retired application: it is dropped after
// DropAfter, or, when that is nil, kept for the reason KeptBecause.
type PlannedDrop struct {
	Database    string
	DropAfter   *time.Time
	KeptBecause string
	// Held is a hold of this one application, which a retirement can end.
	Held bool
	// Dropping is a database that is being deleted now.
	Dropping bool
}

// Planned reads what the sweep will do with the databases of appName in envName.
func (s *Service) Planned(ctx context.Context, appName, envName string) ([]PlannedDrop, error) {
	q := store.New(s.Pool)
	drops, err := q.ListResourceDropsOfApplication(ctx, store.ListResourceDropsOfApplicationParams{ApplicationName: appName, EnvironmentName: &envName})
	if err != nil || len(drops) == 0 {
		return nil, err
	}
	others, err := q.ListResourcesInEnvironment(ctx, &envName)
	if err != nil {
		return nil, err
	}
	out := []PlannedDrop{}
	for _, d := range drops {
		p := PlannedDrop{Database: deref(d.DatabaseName)}
		// A database with several claimants goes with the last of them.
		var sharedWith []string
		at := d.DropAfter.UTC()
		for _, o := range others {
			switch {
			case o.ID == d.ID || deref(o.DatabaseName) != p.Database:
			case o.DropAfter == nil || deref(o.DropReason) == DropReasonHeld:
				sharedWith = append(sharedWith, o.ApplicationName)
			case o.DropAfter.After(at):
				at = o.DropAfter.UTC()
			}
		}
		switch {
		case d.Reason == DropReasonHeld:
			p.Held, p.KeptBecause = true, "it is held"
		case s.dropHeld(p.Database):
			p.KeptBecause = "QITS_DEPLOYMENTS_DATABASE_DROP_HOLD names it"
		case p.Database == s.ownDatabase():
			p.KeptBecause = "it is the deployer's own"
		case len(sharedWith) > 0:
			p.KeptBecause = "it is also claimed by " + strings.Join(sharedWith, ", ") + ", and kept only as long as that lasts"
		default:
			p.DropAfter, p.Dropping = &at, d.Reason == DropReasonDropping
		}
		out = append(out, p)
	}
	return out, nil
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
			"application", c.ApplicationName, "environment", deref(c.EnvironmentName),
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
	listings := map[string]map[string]bool{}
	for _, d := range due {
		s.dropOne(ctx, exec, q, d, listings)
	}
	s.reportUnclaimed(ctx, exec, q, listings)
}

// databasesOn lists the databases of an environment's server once per sweep. nil means the
// list is unknown.
func (s *Service) databasesOn(ctx context.Context, exec ServerSQL, envName string, listings map[string]map[string]bool) map[string]bool {
	if got, ok := listings[envName]; ok {
		return got
	}
	names, err := exec.Databases(ctx, envName)
	if err != nil {
		s.log().Warn("retired-database sweep: could not list the databases of a server",
			"environment", envName, "error", err)
		listings[envName] = nil
		return nil
	}
	set := map[string]bool{}
	for _, n := range names {
		set[n] = true
	}
	listings[envName] = set
	return set
}

func (s *Service) dropOne(ctx context.Context, exec ServerSQL, q *store.Queries, d store.ListDueResourceDropsRow, listings map[string]map[string]bool) {
	envName, database, role := deref(d.EnvironmentName), deref(d.DatabaseName), deref(d.RoleName)
	log := s.log().With("application", d.ApplicationName, "environment", envName,
		"database", database, "role", role, "resourceId", d.ID, "dropAfter", d.DropAfter.UTC(), "dropReason", d.Reason)

	if database != "" && s.dropHeld(database) {
		log.Info("retired-database sweep: database is held by QITS_DEPLOYMENTS_DATABASE_DROP_HOLD, kept with its row")
		return
	}
	if database != "" && database == s.ownDatabase() {
		log.Warn("retired-database sweep: this is the deployer's own database, kept with its row")
		return
	}
	others, err := q.ListResourcesInEnvironment(ctx, d.EnvironmentName)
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

	// A hold may have come since the due drops were listed; from here on none is accepted.
	claim := func() bool {
		n, err := q.ClaimResourceDrop(ctx, store.ClaimResourceDropParams{ResourceID: d.ID, Now: time.Now().UTC()})
		if err != nil || n == 0 {
			log.Info("retired-database sweep: the drop date changed meanwhile, kept", "error", err)
		}
		return err == nil && n > 0
	}

	if len(sharedWith) > 0 {
		if !claim() {
			return
		}
		s.deleteRow(ctx, q, log, d.ID, "the database is also claimed by "+strings.Join(sharedWith, ", ")+": kept, only this row goes")
		return
	}

	var stmts []string
	reason := "the application is retired and its drop date has passed"
	if database != "" && !systemDatabases[database] {
		if !safeName.MatchString(database) {
			log.Warn("retired-database sweep: database name is not safe to put into SQL, left alone")
			return
		}
		listed := s.databasesOn(ctx, exec, envName, listings)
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

	if !claim() {
		return
	}
	if len(stmts) > 0 {
		if err := exec.Exec(ctx, envName, stmts); err != nil {
			log.Warn("retired-database sweep: drop failed, tried again next sweep", "error", err)
			s.unclaim(ctx, exec, q, log, d, envName, database, errors.Is(err, errNothingRan))
			return
		}
		log.Info("retired-database sweep: dropped", "statements", strings.Join(stmts, " "), "reason", reason)
	}
	s.deleteRow(ctx, q, log, d.ID, reason)
}

// unclaim lets the database be held again after a failed drop, if it is known to be there still:
// nothing ran, or the server lists it.
// Otherwise the row stays claimed, and the next sweep finishes the drop.
func (s *Service) unclaim(ctx context.Context, exec ServerSQL, q *store.Queries, log *slog.Logger, d store.ListDueResourceDropsRow, envName, database string, nothingRan bool) {
	if !nothingRan {
		names, err := exec.Databases(ctx, envName)
		if err != nil || !slices.Contains(names, database) {
			return
		}
	}
	reason := d.Reason
	if reason == DropReasonDropping {
		reason = DropReasonRetired
	}
	if err := q.UnclaimResourceDrop(ctx, store.UnclaimResourceDropParams{ResourceID: d.ID, Reason: reason}); err != nil {
		log.Warn("retired-database sweep: could not give the row back, so its database cannot be held", "error", err)
	}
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
// so it never drops them. Every environment's server is listed.
func (s *Service) reportUnclaimed(ctx context.Context, exec ServerSQL, q *store.Queries, listings map[string]map[string]bool) {
	envs, err := q.ListEnvironments(ctx)
	if err != nil {
		s.log().Warn("retired-database sweep: could not list environments for the unclaimed-database report", "error", err)
		return
	}
	for _, env := range envs {
		listed := s.databasesOn(ctx, exec, env.Name, listings)
		if listed == nil {
			continue
		}
		envName := env.Name
		rows, err := q.ListResourcesInEnvironment(ctx, &envName)
		if err != nil {
			s.log().Warn("retired-database sweep: could not read the server's resources", "environment", env.Name, "error", err)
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
			if systemDatabases[n] || claimed[n] {
				continue
			}
			s.log().Warn("retired-database sweep: database has no resource row; reported, never dropped",
				"environment", env.Name, "database", n)
		}
	}
}

// containerSQL runs psql in a one-shot container of the server's own image.
type containerSQL struct{ s *Service }

// exitNoServer is the exit code of a drop script that reached no server.
const exitNoServer = "97"

var errServerNotRunning = errors.New("the database server is not running")

func (c containerSQL) image(ctx context.Context, envName string) (string, string, error) {
	host := resources.ServerHost(envName)
	info, ok := c.s.Driver.RunningImage(ctx, host)
	if !ok || info.Image == "" {
		return "", "", fmt.Errorf("%w: %s", errServerNotRunning, host)
	}
	return host, info.Image, nil
}

func (c containerSQL) Exec(ctx context.Context, envName string, statements []string) error {
	host, image, err := c.image(ctx, envName)
	if err != nil {
		return fmt.Errorf("%w: %w", errNothingRan, err)
	}
	var b strings.Builder
	b.WriteString("set -eu\n")
	// A server that cannot be reached is told apart from a statement that failed.
	fmt.Fprintf(&b, "psql -h \"$PGHOST\" -p 5432 -U \"$PGUSER\" -d postgres -c 'SELECT 1' >/dev/null || exit %s\n", exitNoServer)
	for _, st := range statements {
		// Names passed safeName, so the statement holds no single quote.
		fmt.Fprintf(&b, "psql -v ON_ERROR_STOP=1 -h \"$PGHOST\" -p 5432 -U \"$PGUSER\" -d postgres -c '%s'\n", st)
	}
	_, err = c.s.runScript(ctx, host, image, "drop-retired", b.String(), false)
	return err
}

func (c containerSQL) Databases(ctx context.Context, envName string) ([]string, error) {
	host, image, err := c.image(ctx, envName)
	if err != nil {
		return nil, err
	}
	script := "set -eu\npsql -v ON_ERROR_STOP=1 -h \"$PGHOST\" -p 5432 -U \"$PGUSER\" -d postgres -At -c 'SELECT datname FROM pg_database ORDER BY 1'\n"
	out, err := c.s.runScript(ctx, host, image, "list-databases", script, true)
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

// runScript runs script in a one-shot container on the server's network. With wantOutput it
// returns the container's standard output once the script succeeds.
func (s *Service) runScript(ctx context.Context, pgHost, image, purpose, script string, wantOutput bool) (string, error) {
	var b [6]byte
	_, _ = rand.Read(b[:])
	cname := fmt.Sprintf("qits-dbdrop-%s-%s", purpose, hex.EncodeToString(b[:]))
	env := append(s.Driver.Cfg.Credentials.ChildEnv(), "PGPASSWORD="+s.AdminPassword)
	args := []string{
		"run", "-d",
		"--name", cname,
		"--pull", "never",
		"--network", s.network(),
		"-e", "PGHOST=" + pgHost,
		"-e", "PGUSER=" + s.adminUser(),
		"-e", "PGPASSWORD",
		"--entrypoint", "sh",
		image, "-c", script,
	}
	res, err := s.Driver.Runner.Run(ctx, env, "", s.Driver.Cfg.Binary, args...)
	if err != nil {
		return "", err
	}
	if res.ExitCode != 0 {
		err := fmt.Errorf("docker run failed: %s", strings.ReplaceAll(res.Combined(), s.AdminPassword, "***"))
		// A container that was made may have been started all the same.
		if made, iErr := s.Driver.Runner.Run(ctx, s.Driver.Cfg.Credentials.ChildEnv(), "", s.Driver.Cfg.Binary, "container", "inspect", cname); iErr == nil && made.ExitCode != 0 &&
			strings.Contains(strings.ToLower(made.Combined()), "no such container") {
			return "", fmt.Errorf("%w: %w", errNothingRan, err)
		}
		return "", err
	}
	defer func() {
		rmCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		// -v: the image declares a volume, and docker makes an unnamed one for each container (qits-5496).
		// Docker never removes a named volume with it.
		_, _ = s.Driver.Runner.Run(rmCtx, s.Driver.Cfg.Credentials.ChildEnv(), "", s.Driver.Cfg.Binary, "rm", "-f", "-v", cname)
	}()
	wRes, err := s.Driver.Runner.Run(ctx, s.Driver.Cfg.Credentials.ChildEnv(), "", s.Driver.Cfg.Binary, "wait", cname)
	if err != nil {
		return "", err
	}
	if wRes.ExitCode != 0 || strings.TrimSpace(wRes.Stdout) != "0" {
		lRes, _ := s.Driver.Runner.Run(ctx, s.Driver.Cfg.Credentials.ChildEnv(), "", s.Driver.Cfg.Binary, "logs", "--tail", "500", cname)
		err := fmt.Errorf("psql container exited %s: %s", strings.TrimSpace(wRes.Stdout), strings.ReplaceAll(lRes.Combined(), s.AdminPassword, "***"))
		if wRes.ExitCode == 0 && strings.TrimSpace(wRes.Stdout) == exitNoServer {
			err = fmt.Errorf("%w: %w", errNothingRan, err)
		}
		return "", err
	}
	if !wantOutput {
		return "", nil
	}
	oRes, err := s.Driver.Runner.Run(ctx, s.Driver.Cfg.Credentials.ChildEnv(), "", s.Driver.Cfg.Binary, "logs", cname)
	if err != nil {
		return "", err
	}
	if oRes.ExitCode != 0 {
		return "", fmt.Errorf("reading the output of %s failed: %s", cname, strings.ReplaceAll(oRes.Combined(), s.AdminPassword, "***"))
	}
	return oRes.Stdout, nil
}

func deref(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
