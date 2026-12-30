// Package resources implements PostgreSQL, PostgreSQL-monitor, and IdP client provisioning
// plus BootResourceRegistration matching qits-deployments-service's ResourceProvisioning.
package resources

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

const (
	TypePostgres        = "postgresql"
	TypePostgresMonitor = "postgresql-monitor"
	TypeIdpClient       = "idp-client"

	// ServerPrivate is the only value of pd_resource.server: every database is on the
	// private server (qits-4323).
	ServerPrivate = "private"

	PrivatePostgresApp = "qits-oci-postgresql-private"
	PostgresPort       = 5432
	MaintenanceDB      = "postgres"
)

// ServerHost returns the wire alias of the database server in envName.
func ServerHost(envName string) string {
	return domain.WireAlias(envName, PrivatePostgresApp)
}

// JDBCURL constructs jdbc:postgresql://<host>:5432/<database> for the platform's own swarm.
func JDBCURL(envName, database string) string {
	return JDBCURLAt(ServerHost(envName), database)
}

// JDBCURLAt constructs jdbc:postgresql://<host>:5432/<database>.
func JDBCURLAt(host, database string) string {
	return fmt.Sprintf("jdbc:postgresql://%s:%d/%s", host, PostgresPort, database)
}

// ConventionDatabase derives qits_<app_without_qits_prefix> (dashes -> underscores).
func ConventionDatabase(appName string) string {
	s := strings.ToLower(strings.TrimPrefix(appName, "qits-"))
	return "qits_" + strings.ReplaceAll(s, "-", "_")
}

// MonitorRoleFor derives qits_<app_without_qits_prefix>_monitor.
func MonitorRoleFor(appName string) string {
	return ConventionDatabase(appName) + "_monitor"
}

// Resolved is a single validated resource declaration ready to provision.
type Resolved struct {
	Type     spec.ResourceType
	Name     string
	Database string // for postgresql
	Role     string // for postgresql & postgresql-monitor
	ClientID string // for idp-client
}

// Resolve validates and resolves declared resources for (appName, envName).
func Resolve(appName, envName string, declared []spec.ResourceSpec) ([]Resolved, error) {
	seenNames := map[string]bool{}
	seenDBs := map[string]bool{}
	out := make([]Resolved, 0, len(declared))
	for _, r := range declared {
		if seenNames[r.Name] {
			return nil, fmt.Errorf("duplicate resource name %q in %s", r.Name, appName)
		}
		seenNames[r.Name] = true
		switch r.Type {
		case spec.ResourcePostgres:
			dbName := r.Database
			if dbName == "" {
				dbName = ConventionDatabase(appName)
			}
			if _, err := domain.RequireDatabaseName(dbName); err != nil {
				return nil, err
			}
			if seenDBs[dbName] {
				return nil, fmt.Errorf("two resources of %s resolve to the database `%s` — name one of them explicitly", appName, dbName)
			}
			seenDBs[dbName] = true
			out = append(out, Resolved{Type: r.Type, Name: r.Name, Database: dbName, Role: dbName})
		case spec.ResourcePostgresMonitor:
			role := MonitorRoleFor(appName)
			if _, err := domain.RequireDatabaseName(role); err != nil {
				return nil, err
			}
			out = append(out, Resolved{Type: r.Type, Name: r.Name, Role: role})
		case spec.ResourceIdpClient:
			cid := domain.WireAlias(envName, appName)
			if _, err := domain.RequireName(cid, "idp client id"); err != nil {
				return nil, err
			}
			out = append(out, Resolved{Type: r.Type, Name: "idp", ClientID: cid})
		default:
			return nil, fmt.Errorf("unknown resource type %q", r.Type)
		}
	}
	return out, nil
}

// PgAdmin executes idempotent role/database convergence on a target Postgres server.
type PgAdmin interface {
	EnsureDatabase(ctx context.Context, envName, dbName, roleName, password string, storedPassword *string) (effectivePassword string, err error)
	EnsureMonitorRole(ctx context.Context, envName, roleName, password string, storedPassword *string) (effectivePassword string, err error)
}

// Provisioner manages pd_resource rows and provisions Postgres + IdP clients without unintended rotation.
type Provisioner struct {
	Pool           *db.Pool
	Pg             PgAdmin
	Idp            *peers.IdpServiceClient
	PlatformDomain string
	OwnClientID    string
	AdminPassword  string
	Log            *slog.Logger
}

func (p *Provisioner) log() *slog.Logger {
	if p.Log != nil {
		return p.Log
	}
	return slog.Default()
}

// RefuseAbandonedPredecessorClaims checks every Postgres claim renamedFrom holds in envName
// before anything is transferred, provisioned, pulled or stopped (qits-4310). It reads the
// database only. A claim the successor does not declare under the same resource name is
// refused, because a rename would leave that data behind. A claim the successor declares under
// a different database name is refused too: a rename keeps the database name, and there are no
// moves. When the predecessor is no longer deployed in the tier (predecessorDeployed false),
// a resource the successor already holds a claim of its own for is a rename completed earlier
// and is not refused for its name.
func (p *Provisioner) RefuseAbandonedPredecessorClaims(ctx context.Context, appName, envName, renamedFrom string, declared []Resolved, predecessorDeployed bool) error {
	if renamedFrom == "" || envName == "" || renamedFrom == appName {
		return nil
	}
	q := store.New(p.Pool)
	rows, err := q.ListResourcesForAppAndEnv(ctx, store.ListResourcesForAppAndEnvParams{
		ApplicationName: renamedFrom,
		EnvironmentName: &envName,
	})
	if err != nil {
		return err
	}
	declaredPG := map[string]string{}
	for _, r := range declared {
		if r.Type == spec.ResourcePostgres {
			declaredPG[r.Name] = r.Database
		}
	}
	slices.SortFunc(rows, func(a, b store.PdResource) int {
		return strings.Compare(a.ResourceName, b.ResourceName)
	})
	for _, row := range rows {
		if row.ResourceType != TypePostgres || row.DatabaseName == nil {
			continue
		}
		resolved, ok := declaredPG[row.ResourceName]
		if !ok {
			return fmt.Errorf("the predecessor `%s` holds the database `%s` as its resource `%s`, which this spec does not declare; a rename would leave that data behind, so %s",
				renamedFrom, *row.DatabaseName, row.ResourceName, declareDatabase(row.ResourceName, *row.DatabaseName))
		}
		if resolved == *row.DatabaseName {
			continue
		}
		if !predecessorDeployed {
			if _, err := q.GetResourceOne(ctx, store.GetResourceOneParams{
				ApplicationName: appName, EnvironmentName: &envName, ResourceName: row.ResourceName,
			}); err == nil {
				continue
			} else if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		return renameKeepsTheName(renamedFrom, *row.DatabaseName, row.ResourceName, resolved)
	}
	return nil
}

// renameKeepsTheName is the refusal of a rename that would change a database name.
func renameKeepsTheName(predecessor, database, resource, resolved string) error {
	return fmt.Errorf("the predecessor `%s` holds the database `%s` as its resource `%s`, and this spec resolves `%s` to `%s`; a rename keeps the database name, so %s",
		predecessor, database, resource, resource, resolved, declareDatabase(resource, database))
}

// declareDatabase says what to do so that resource stays on database. A database that was made by hand can have
// a name that deployments.yml does not take, and then no line in it helps.
func declareDatabase(resource, database string) string {
	if _, err := domain.RequireDatabaseName(database); err != nil {
		return fmt.Sprintf("the name has to stay, but `resources:` takes only names of `qits_` and lowercase letters, digits and underscores. No deployments.yml can name `%s`: rename the database and its role in Postgres, and in the deployer's record of it, first", database)
	}
	return fmt.Sprintf("declare `postgresql:%s:%s` in `resources:`", resource, database)
}

// EnsureAll provisions all resolved resources matching filter (nil filter = all).
// alongsideTransfer runs inside the same tx as the first renamed_from claim transfer (or at the end if none).
func (p *Provisioner) EnsureAll(
	ctx context.Context,
	appName, envName, renamedFrom string,
	declared []Resolved,
	filter func(Resolved) bool,
	alongsideTransfer func(pgx.Tx) error,
) ([]swarm.ResourceBinding, error) {
	if appName == PrivatePostgresApp && strings.TrimSpace(p.AdminPassword) == "" {
		return nil, fmt.Errorf("this deployment declares resources and nothing configured qits.deployments.postgres.admin-password")
	}
	var bindings []swarm.ResourceBinding
	transferRan := false

	for _, r := range declared {
		if filter != nil && !filter(r) {
			continue
		}
		switch r.Type {
		case spec.ResourcePostgres:
			if strings.TrimSpace(p.AdminPassword) == "" {
				return nil, fmt.Errorf("this deployment declares resources and nothing configured qits.deployments.postgres.admin-password")
			}
			var hook func(pgx.Tx) error
			if !transferRan && alongsideTransfer != nil {
				hook = func(tx pgx.Tx) error {
					transferRan = true
					return alongsideTransfer(tx)
				}
			}
			b, err := p.ensurePostgres(ctx, appName, envName, renamedFrom, r, hook)
			if err != nil {
				return nil, err
			}
			bindings = append(bindings, b)
		case spec.ResourcePostgresMonitor:
			if strings.TrimSpace(p.AdminPassword) == "" {
				return nil, fmt.Errorf("this deployment declares resources and nothing configured qits.deployments.postgres.admin-password")
			}
			b, err := p.ensureMonitor(ctx, appName, envName, r)
			if err != nil {
				return nil, err
			}
			bindings = append(bindings, b)
		case spec.ResourceIdpClient:
			b, err := p.ensureIdpClient(ctx, appName, envName, r)
			if err != nil {
				return nil, err
			}
			bindings = append(bindings, b)
		}
	}
	if !transferRan && alongsideTransfer != nil {
		if err := domain.InTx(ctx, p.Pool, alongsideTransfer); err != nil {
			return nil, err
		}
	}
	return bindings, nil
}

func (p *Provisioner) ensurePostgres(
	ctx context.Context,
	appName, envName, renamedFrom string,
	r Resolved,
	alongside func(pgx.Tx) error,
) (swarm.ResourceBinding, error) {
	var storedPass *string

	err := domain.InTx(ctx, p.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		// Check unmoved claim.
		ownRow, ownErr := q.GetResourceOne(ctx, store.GetResourceOneParams{
			ApplicationName: appName,
			EnvironmentName: &envName,
			ResourceName:    r.Name,
		})
		if ownErr == nil {
			if ownRow.DatabaseName != nil && *ownRow.DatabaseName != r.Database {
				return fmt.Errorf("the resource `%s` of %s is the database `%s`; a deployment cannot change a resource's database name, so %s", r.Name, appName, *ownRow.DatabaseName, declareDatabase(r.Name, *ownRow.DatabaseName))
			}
		} else if !errors.Is(ownErr, pgx.ErrNoRows) {
			return ownErr
		} else if renamedFrom != "" {
			if predRow, predErr := q.GetResourceOne(ctx, store.GetResourceOneParams{
				ApplicationName: renamedFrom,
				EnvironmentName: &envName,
				ResourceName:    r.Name,
			}); predErr == nil {
				if predRow.DatabaseName != nil && *predRow.DatabaseName != r.Database {
					return renameKeepsTheName(renamedFrom, *predRow.DatabaseName, r.Name, r.Database)
				}
			}
		}

		// Monitor role clash check.
		byRole, err := q.ListResourcesByRole(ctx, &r.Role)
		if err != nil {
			return err
		}
		for _, row := range byRole {
			if row.ResourceType == TypePostgresMonitor && row.ApplicationName != appName {
				return fmt.Errorf("role `%s` clashes with monitor role of %s", r.Role, row.ApplicationName)
			}
		}

		// Cross-app DB check & renamed_from transfer.
		byDB, err := q.ListResourcesByDatabase(ctx, &r.Database)
		if err != nil {
			return err
		}
		for _, claim := range byDB {
			if claim.ApplicationName == appName {
				continue
			}
			if claim.ApplicationName != renamedFrom {
				shares := claim.EnvironmentName == nil || *claim.EnvironmentName == envName
				if !shares {
					continue
				}
				return fmt.Errorf("the database `%s` is already provisioned for %s — two repositories cannot share one database, so name a different one in `resources:`", r.Database, claim.ApplicationName)
			}
			// Transfer claim from renamedFrom -> appName preserving the password.
			if _, existsErr := q.GetResourceOne(ctx, store.GetResourceOneParams{
				ApplicationName: appName,
				EnvironmentName: claim.EnvironmentName,
				ResourceName:    claim.ResourceName,
			}); existsErr == nil {
				return fmt.Errorf("cannot transfer `%s` to %s: claim already exists", r.Database, appName)
			}
			if err := q.TransferResourceApplication(ctx, store.TransferResourceApplicationParams{
				ID:              claim.ID,
				ApplicationName: appName,
			}); err != nil {
				return err
			}
		}

		if alongside != nil {
			if err := alongside(tx); err != nil {
				return err
			}
		}

		// Re-read after transfer so successor picks up predecessor's password.
		if cur, err := q.GetResourceOne(ctx, store.GetResourceOneParams{
			ApplicationName: appName,
			EnvironmentName: &envName,
			ResourceName:    r.Name,
		}); err == nil {
			pw := cur.Password
			storedPass = &pw
		}
		return nil
	})
	if err != nil {
		return swarm.ResourceBinding{}, err
	}

	fresh, err := randomHexPassword()
	if err != nil {
		return swarm.ResourceBinding{}, err
	}
	inEffect := fresh
	if storedPass != nil {
		inEffect = *storedPass
	}
	if p.Pg != nil {
		inEffect, err = p.Pg.EnsureDatabase(ctx, envName, r.Database, r.Role, fresh, storedPass)
		if err != nil {
			return swarm.ResourceBinding{}, err
		}
	}

	now := time.Now().UTC()
	err = domain.InTx(ctx, p.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		existing, err := q.GetResourceOne(ctx, store.GetResourceOneParams{
			ApplicationName: appName,
			EnvironmentName: &envName,
			ResourceName:    r.Name,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			_, err = q.InsertResource(ctx, store.InsertResourceParams{
				ID:                ids.New().String(),
				ApplicationName:   appName,
				EnvironmentName:   &envName,
				ResourceName:      r.Name,
				ResourceType:      TypePostgres,
				DatabaseName:      &r.Database,
				RoleName:          &r.Role,
				Password:          inEffect,
				CreatedAt:         now,
				LastProvisionedAt: &now,
				ClientID:          nil,
				Server:            ServerPrivate,
			})
			return err
		}
		if err != nil {
			return err
		}
		if err := q.UpdateResourceProvisioned(ctx, store.UpdateResourceProvisionedParams{
			ID:                existing.ID,
			ResourceType:      TypePostgres,
			DatabaseName:      &r.Database,
			RoleName:          &r.Role,
			Password:          inEffect,
			ClientID:          nil,
			LastProvisionedAt: &now,
		}); err != nil {
			return err
		}
		// A deploy before the drop date keeps the database (qits-4313). A hold stays, since this
		// deployment may still fail; the sweep ends it once the application is live (qits-5690).
		cleared, err := q.ClearResourceDropDate(ctx, existing.ID)
		if err != nil {
			return err
		}
		if cleared > 0 {
			p.log().Info("deploy cancels the drop of a retired application's database",
				"application", appName, "environment", envName,
				"database", r.Database, "resourceId", existing.ID)
		}
		return nil
	})
	if err != nil {
		return swarm.ResourceBinding{}, err
	}

	return p.binding(envName, r, inEffect)
}

func (p *Provisioner) ensureMonitor(ctx context.Context, appName, envName string, r Resolved) (swarm.ResourceBinding, error) {
	var storedPass *string
	err := domain.InTx(ctx, p.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		byRole, err := q.ListResourcesByRole(ctx, &r.Role)
		if err != nil {
			return err
		}
		for _, row := range byRole {
			if row.ApplicationName != appName {
				return fmt.Errorf("monitor role `%s` is already claimed by %s", r.Role, row.ApplicationName)
			}
		}
		byDB, err := q.ListResourcesByDatabase(ctx, &r.Role)
		if err != nil {
			return err
		}
		if len(byDB) > 0 {
			return fmt.Errorf("monitor role `%s` clashes with database owner role", r.Role)
		}
		if cur, err := q.GetResourceOne(ctx, store.GetResourceOneParams{
			ApplicationName: appName,
			EnvironmentName: &envName,
			ResourceName:    r.Name,
		}); err == nil {
			if cur.ResourceType != TypePostgresMonitor {
				return fmt.Errorf("resource `%s` of %s is %s, not %s", r.Name, appName, cur.ResourceType, TypePostgresMonitor)
			}
			pw := cur.Password
			storedPass = &pw
		}
		return nil
	})
	if err != nil {
		return swarm.ResourceBinding{}, err
	}

	fresh, err := randomHexPassword()
	if err != nil {
		return swarm.ResourceBinding{}, err
	}
	inEffect := fresh
	if storedPass != nil {
		inEffect = *storedPass
	}
	if p.Pg != nil {
		inEffect, err = p.Pg.EnsureMonitorRole(ctx, envName, r.Role, fresh, storedPass)
		if err != nil {
			return swarm.ResourceBinding{}, err
		}
	}

	now := time.Now().UTC()
	err = domain.InTx(ctx, p.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		existing, err := q.GetResourceOne(ctx, store.GetResourceOneParams{
			ApplicationName: appName,
			EnvironmentName: &envName,
			ResourceName:    r.Name,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			_, err = q.InsertResource(ctx, store.InsertResourceParams{
				ID:                ids.New().String(),
				ApplicationName:   appName,
				EnvironmentName:   &envName,
				ResourceName:      r.Name,
				ResourceType:      TypePostgresMonitor,
				DatabaseName:      nil,
				RoleName:          &r.Role,
				Password:          inEffect,
				CreatedAt:         now,
				LastProvisionedAt: &now,
				ClientID:          nil,
				Server:            ServerPrivate,
			})
			return err
		}
		if err != nil {
			return err
		}
		return q.UpdateResourceProvisioned(ctx, store.UpdateResourceProvisionedParams{
			ID:                existing.ID,
			ResourceType:      TypePostgresMonitor,
			DatabaseName:      nil,
			RoleName:          &r.Role,
			Password:          inEffect,
			ClientID:          nil,
			LastProvisionedAt: &now,
		})
	})
	if err != nil {
		return swarm.ResourceBinding{}, err
	}

	return p.binding(envName, r, inEffect)
}

func (p *Provisioner) ensureIdpClient(ctx context.Context, appName, envName string, r Resolved) (swarm.ResourceBinding, error) {
	idpURL, err := domain.IdpURL(p.PlatformDomain)
	if err != nil {
		return swarm.ResourceBinding{}, fmt.Errorf("cannot provision idp:client for %s: %w", appName, err)
	}

	var storedSecret *string
	err = domain.InTx(ctx, p.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		byCID, err := q.ListResourcesByClientID(ctx, &r.ClientID)
		if err != nil {
			return err
		}
		for _, row := range byCID {
			if row.ApplicationName != appName {
				return fmt.Errorf("idp client `%s` is already provisioned for %s", r.ClientID, row.ApplicationName)
			}
		}
		if cur, err := q.GetResourceOne(ctx, store.GetResourceOneParams{
			ApplicationName: appName,
			EnvironmentName: &envName,
			ResourceName:    "idp",
		}); err == nil && cur.ClientID != nil && *cur.ClientID == r.ClientID {
			pw := cur.Password
			storedSecret = &pw
		}
		return nil
	})
	if err != nil {
		return swarm.ResourceBinding{}, err
	}

	// Self-deploy short-circuit for qits-idp / qits-idp-goservice.
	if (appName == "qits-idp" || appName == "qits-idp-goservice") && storedSecret != nil {
		return idpBinding(idpURL, r.ClientID, *storedSecret), nil
	}

	if p.Idp == nil {
		return swarm.ResourceBinding{}, fmt.Errorf("idp client provisioner is not configured")
	}
	idpHasIt, err := p.Idp.Exists(ctx, r.ClientID)
	if err != nil {
		return swarm.ResourceBinding{}, err
	}

	var secret string
	switch {
	case storedSecret != nil && idpHasIt:
		secret = *storedSecret
	case storedSecret != nil && !idpHasIt:
		s, conflict, err := p.Idp.Create(ctx, r.ClientID)
		if err != nil {
			return swarm.ResourceBinding{}, err
		}
		if conflict {
			s, err = p.rotateGuarded(ctx, appName, r.ClientID)
			if err != nil {
				return swarm.ResourceBinding{}, err
			}
		}
		secret = s
	case storedSecret == nil && idpHasIt:
		s, err := p.rotateGuarded(ctx, appName, r.ClientID)
		if err != nil {
			return swarm.ResourceBinding{}, err
		}
		secret = s
	default:
		s, conflict, err := p.Idp.Create(ctx, r.ClientID)
		if err != nil {
			return swarm.ResourceBinding{}, err
		}
		if conflict {
			s, err = p.rotateGuarded(ctx, appName, r.ClientID)
			if err != nil {
				return swarm.ResourceBinding{}, err
			}
		}
		secret = s
	}

	now := time.Now().UTC()
	err = domain.InTx(ctx, p.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		existing, err := q.GetResourceOne(ctx, store.GetResourceOneParams{
			ApplicationName: appName,
			EnvironmentName: &envName,
			ResourceName:    "idp",
		})
		if errors.Is(err, pgx.ErrNoRows) {
			_, err = q.InsertResource(ctx, store.InsertResourceParams{
				ID:                ids.New().String(),
				ApplicationName:   appName,
				EnvironmentName:   &envName,
				ResourceName:      "idp",
				ResourceType:      TypeIdpClient,
				DatabaseName:      nil,
				RoleName:          nil,
				Password:          secret,
				CreatedAt:         now,
				LastProvisionedAt: &now,
				ClientID:          &r.ClientID,
				Server:            ServerPrivate,
			})
			return err
		}
		if err != nil {
			return err
		}
		return q.UpdateResourceProvisioned(ctx, store.UpdateResourceProvisionedParams{
			ID:                existing.ID,
			ResourceType:      TypeIdpClient,
			DatabaseName:      nil,
			RoleName:          nil,
			Password:          secret,
			ClientID:          &r.ClientID,
			LastProvisionedAt: &now,
		})
	})
	if err != nil {
		return swarm.ResourceBinding{}, err
	}
	return idpBinding(idpURL, r.ClientID, secret), nil
}

func (p *Provisioner) rotateGuarded(ctx context.Context, appName, clientID string) (string, error) {
	if p.rotationRefused(appName, clientID) {
		return "", fmt.Errorf("refusing to rotate own idp client %s", clientID)
	}
	s, found, err := p.Idp.Rotate(ctx, clientID)
	if err != nil {
		return "", err
	}
	if !found {
		return "", fmt.Errorf("idp client %s disappeared before rotation", clientID)
	}
	return s, nil
}

func (p *Provisioner) rotationRefused(appName, clientID string) bool {
	if p.OwnClientID != "" {
		return p.OwnClientID == clientID
	}
	return appName == "qits-deployments" || appName == "qits-deployments-goservice"
}

// RetireIdpClientUnlessReferenced deletes an app's IdP client only when no non-secret setting references it.
func (p *Provisioner) RetireIdpClientUnlessReferenced(ctx context.Context, appName, envName string) error {
	rows, err := store.New(p.Pool).ListResourcesForAppAndEnv(ctx, store.ListResourcesForAppAndEnvParams{
		ApplicationName: appName,
		EnvironmentName: &envName,
	})
	if err != nil {
		return err
	}
	for _, row := range rows {
		if row.ResourceType != TypeIdpClient || row.ClientID == nil || *row.ClientID == "" {
			continue
		}
		cid := *row.ClientID
		refs, err := store.New(p.Pool).ListNonSecretSettingReferences(ctx, store.ListNonSecretSettingReferencesParams{
			EnvironmentName: envName,
			Value:           cid,
		})
		if err != nil {
			return err
		}
		if len(refs) > 0 {
			names := make([]string, 0, len(refs))
			for _, ref := range refs {
				names = append(names, ref.ApplicationName+":"+ref.SettingKey)
			}
			p.log().Warn(fmt.Sprintf("Not retiring the idp client %s of %s in %s: the settings %v still name it, and deleting it would refuse their next token. Point them at their own client and retire it again",
				cid, appName, envName, names))
			continue
		}
		if p.rotationRefused(appName, cid) {
			p.log().Warn("skipping own idp client retirement", "clientId", cid)
			continue
		}
		if p.Idp != nil {
			if err := p.Idp.Delete(ctx, cid); err != nil {
				return err
			}
		}
		if err := store.New(p.Pool).DeleteResourceByID(ctx, row.ID); err != nil {
			return err
		}
	}
	return nil
}

// IdpClientOwed reports whether appName holds an idp client in envName that a retirement may
// still delete: one no non-secret setting of the tier names. A client a setting names is left
// on purpose, so it does not count as owed.
func (p *Provisioner) IdpClientOwed(ctx context.Context, appName, envName string) (bool, error) {
	q := store.New(p.Pool)
	rows, err := q.ListResourcesForAppAndEnv(ctx, store.ListResourcesForAppAndEnvParams{
		ApplicationName: appName,
		EnvironmentName: &envName,
	})
	if err != nil {
		return false, err
	}
	for _, row := range rows {
		if row.ResourceType != TypeIdpClient {
			continue
		}
		if row.ClientID == nil || *row.ClientID == "" {
			return true, nil
		}
		refs, err := q.ListNonSecretSettingReferences(ctx, store.ListNonSecretSettingReferencesParams{
			EnvironmentName: envName,
			Value:           *row.ClientID,
		})
		if err != nil {
			return false, err
		}
		if len(refs) == 0 {
			return true, nil
		}
	}
	return false, nil
}

// RecordedBindings are the bindings appName's stored claims in envName give, without asking
// any server: what a restored service is handed (a rename's failed stop-first swap).
func (p *Provisioner) RecordedBindings(ctx context.Context, appName, envName string) ([]swarm.ResourceBinding, error) {
	rows, err := store.New(p.Pool).ListResourcesForAppAndEnv(ctx, store.ListResourcesForAppAndEnvParams{
		ApplicationName: appName,
		EnvironmentName: &envName,
	})
	if err != nil {
		return nil, err
	}
	var out []swarm.ResourceBinding
	for _, row := range rows {
		switch row.ResourceType {
		case TypePostgres:
			if row.DatabaseName == nil || row.RoleName == nil {
				continue
			}
			out = append(out, p.postgresBinding(envName, row.ResourceName, *row.DatabaseName, *row.RoleName, row.Password))
		case TypePostgresMonitor:
			if row.RoleName == nil {
				continue
			}
			out = append(out, p.postgresBinding(envName, row.ResourceName, MaintenanceDB, *row.RoleName, row.Password))
		case TypeIdpClient:
			if row.ClientID == nil {
				continue
			}
			idpURL, err := domain.IdpURL(p.PlatformDomain)
			if err != nil {
				return nil, err
			}
			out = append(out, idpBinding(idpURL, *row.ClientID, row.Password))
		}
	}
	return out, nil
}

// BootRegister adopts this deployer's own bootstrap credentials into pd_resource ONLY when
// QITS_APPLICATION == "qits-deployments" (matching BootResourceRegistration with qits-4275 guard).
func (p *Provisioner) BootRegister(ctx context.Context) {
	app := strings.TrimSpace(os.Getenv("QITS_APPLICATION"))
	if app == "" {
		app = "qits-deployments-goservice"
	}
	if app != "qits-deployments" && app != "qits-deployments-goservice" {
		return
	}
	envName := strings.TrimSpace(os.Getenv("QITS_ENVIRONMENT"))
	if envName == "" {
		if envs, err := store.New(p.Pool).ListEnvironments(ctx); err == nil {
			for _, e := range envs {
				if e.Designated {
					envName = e.Name
					break
				}
			}
		}
	}
	var envPtr *string
	if envName != "" {
		envPtr = &envName
	}

	for _, resName := range []string{"db", "eventstream"} {
		prefix := "QITS_RESOURCE_" + strings.ToUpper(strings.ReplaceAll(resName, "-", "_")) + "_"
		rawURL := strings.TrimSpace(os.Getenv(prefix + "URL"))
		user := strings.TrimSpace(os.Getenv(prefix + "USERNAME"))
		pass := strings.TrimSpace(os.Getenv(prefix + "PASSWORD"))
		if rawURL == "" || user == "" || pass == "" {
			continue
		}
		_, dbName := parseJDBCHostAndDB(rawURL)
		if dbName == "" {
			continue
		}
		_ = domain.InTx(ctx, p.Pool, func(tx pgx.Tx) error {
			q := store.New(tx)
			existing, err := q.GetResourceOne(ctx, store.GetResourceOneParams{
				ApplicationName: app,
				EnvironmentName: envPtr,
				ResourceName:    resName,
			})
			if errors.Is(err, pgx.ErrNoRows) {
				// During cutover from Java qits-deployments -> qits-deployments-goservice,
				// adopt the existing qits_deployments claim without rotating credentials.
				if app == "qits-deployments-goservice" && resName == "db" {
					if legacy, lerr := q.GetResourceOne(ctx, store.GetResourceOneParams{
						ApplicationName: "qits-deployments",
						EnvironmentName: envPtr,
						ResourceName:    resName,
					}); lerr == nil {
						if err := q.TransferResourceApplication(ctx, store.TransferResourceApplicationParams{
							ID:              legacy.ID,
							ApplicationName: app,
						}); err != nil {
							return err
						}
						p.log().Info("transferred qits_deployments database claim from qits-deployments to qits-deployments-goservice",
							"resourceId", legacy.ID, "database", dbName)
						return q.UpdateResourceBoot(ctx, store.UpdateResourceBootParams{
							ID:           legacy.ID,
							ResourceType: TypePostgres,
							DatabaseName: &dbName,
							RoleName:     &user,
							Password:     pass,
						})
					}
				}
				_, err = q.InsertResource(ctx, store.InsertResourceParams{
					ID:              ids.New().String(),
					ApplicationName: app,
					EnvironmentName: envPtr,
					ResourceName:    resName,
					ResourceType:    TypePostgres,
					DatabaseName:    &dbName,
					RoleName:        &user,
					Password:        pass,
					CreatedAt:       time.Now().UTC(),
					Server:          ServerPrivate,
				})
				return err
			}
			if err != nil {
				return err
			}
			return q.UpdateResourceBoot(ctx, store.UpdateResourceBootParams{
				ID:           existing.ID,
				ResourceType: TypePostgres,
				DatabaseName: &dbName,
				RoleName:     &user,
				Password:     pass,
			})
		})
	}

	p.bootRegisterIdp(ctx, app, envPtr)
}

// bootRegisterIdp records the idp client this process was handed, so its own next deployment finds
// the stored secret. Without the row that deployment is refused: it would have to rotate the
// client it is running on. A client another application's row holds is left alone, because a second
// row for it would refuse that application's deployments.
func (p *Provisioner) bootRegisterIdp(ctx context.Context, app string, env *string) {
	clientID := strings.TrimSpace(os.Getenv("QITS_RESOURCE_IDP_CLIENT_ID"))
	secret := strings.TrimSpace(os.Getenv("QITS_RESOURCE_IDP_CLIENT_SECRET"))
	if strings.TrimSpace(os.Getenv("QITS_RESOURCE_IDP_URL")) == "" || clientID == "" || secret == "" {
		return
	}
	err := domain.InTx(ctx, p.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		holders, err := q.ListResourcesByClientID(ctx, &clientID)
		if err != nil {
			return err
		}
		for _, h := range holders {
			if h.ApplicationName != app {
				return fmt.Errorf("the idp client %s is recorded for %s", clientID, h.ApplicationName)
			}
		}
		existing, err := q.GetResourceOne(ctx, store.GetResourceOneParams{ApplicationName: app, EnvironmentName: env, ResourceName: "idp"})
		if errors.Is(err, pgx.ErrNoRows) {
			_, err = q.InsertResource(ctx, store.InsertResourceParams{
				ID: ids.New().String(), ApplicationName: app, EnvironmentName: env, ResourceName: "idp",
				ResourceType: TypeIdpClient, Password: secret, CreatedAt: time.Now().UTC(), ClientID: &clientID, Server: ServerPrivate,
			})
			return err
		}
		if err != nil {
			return err
		}
		return q.UpdateResourceBoot(ctx, store.UpdateResourceBootParams{
			ID: existing.ID, ResourceType: TypeIdpClient, Password: secret, ClientID: &clientID,
		})
	})
	if err != nil {
		p.log().Warn("could not record this deployer's own idp client", "application", app, "clientId", clientID, "error", err)
	}
}

// binding is what a service is handed for r.
func (p *Provisioner) binding(envName string, r Resolved, secret string) (swarm.ResourceBinding, error) {
	database := r.Database
	switch r.Type {
	case spec.ResourceIdpClient:
		idpURL, err := domain.IdpURL(p.PlatformDomain)
		return idpBinding(idpURL, r.ClientID, secret), err
	case spec.ResourcePostgresMonitor:
		database = MaintenanceDB
	}
	return p.postgresBinding(envName, r.Name, database, r.Role, secret), nil
}

func (p *Provisioner) postgresBinding(envName, name, database, role, secret string) swarm.ResourceBinding {
	b := swarm.ResourceBinding{Name: name, Values: map[string]string{
		"URL": JDBCURL(envName, database), "USERNAME": role, "PASSWORD": secret,
	}}
	if host, err := domain.PostgresHost(p.PlatformDomain); err == nil {
		b.Elsewhere = map[string]string{"URL": JDBCURLAt(host, database)}
	}
	return b
}

// PreviewBindings are the bindings EnsureAll would give declared, without provisioning anything. A
// resource not provisioned yet has an empty secret.
func (p *Provisioner) PreviewBindings(ctx context.Context, appName, envName string, declared []spec.ResourceSpec) ([]swarm.ResourceBinding, error) {
	resolved, err := Resolve(appName, envName, declared)
	if err != nil {
		return nil, err
	}
	var out []swarm.ResourceBinding
	for _, r := range resolved {
		row, err := store.New(p.Pool).GetResourceOne(ctx, store.GetResourceOneParams{
			ApplicationName: appName, EnvironmentName: &envName, ResourceName: r.Name,
		})
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return nil, err
		}
		b, err := p.binding(envName, r, row.Password)
		if err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, nil
}

func idpBinding(idpURL, clientID, secret string) swarm.ResourceBinding {
	return swarm.ResourceBinding{
		Name: "idp",
		Values: map[string]string{
			"URL":           idpURL,
			"CLIENT_ID":     clientID,
			"CLIENT_SECRET": secret,
		},
	}
}

func randomHexPassword() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func parseJDBCHostAndDB(raw string) (host, dbName string) {
	trimmed := strings.TrimPrefix(strings.TrimSpace(raw), "jdbc:")
	if u, err := url.Parse(trimmed); err == nil {
		host = u.Hostname()
		dbName = strings.TrimPrefix(u.Path, "/")
		if idx := strings.LastIndex(dbName, "/"); idx >= 0 {
			dbName = dbName[idx+1:]
		}
		return host, dbName
	}
	withoutQuery, _, _ := strings.Cut(trimmed, "?")
	if idx := strings.LastIndex(withoutQuery, "/"); idx >= 0 {
		return "", withoutQuery[idx+1:]
	}
	return "", ""
}
