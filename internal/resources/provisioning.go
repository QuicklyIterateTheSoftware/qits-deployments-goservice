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

	ServerPublic  = "public"
	ServerPrivate = "private"

	PublicPostgresApp  = "qits-oci-postgresql"
	PrivatePostgresApp = "qits-oci-postgresql-private"
	PostgresPort       = 5432
	MaintenanceDB      = "postgres"
)

// ServerForExposure maps exposure to database server ("private" vs "public").
func ServerForExposure(exp spec.Exposure) string {
	if exp == spec.ExposurePrivate {
		return ServerPrivate
	}
	return ServerPublic
}

// ServerHost returns the wire alias for server in environmentName.
func ServerHost(server, envName string) string {
	app := PublicPostgresApp
	if server == ServerPrivate {
		app = PrivatePostgresApp
	}
	return domain.WireAlias(envName, app)
}

// JDBCURL constructs jdbc:postgresql://<host>:5432/<database>.
func JDBCURL(server, envName, database string) string {
	return fmt.Sprintf("jdbc:postgresql://%s:%d/%s", ServerHost(server, envName), PostgresPort, database)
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
	EnsureDatabase(ctx context.Context, server, envName, dbName, roleName, password string, storedPassword *string) (effectivePassword string, err error)
	EnsureMonitorRole(ctx context.Context, server, envName, roleName, password string, storedPassword *string) (effectivePassword string, err error)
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

// RefuseAbandonedPredecessorClaims verifies every Postgres claim of renamedFrom is declared by successor.
func (p *Provisioner) RefuseAbandonedPredecessorClaims(ctx context.Context, appName, envName, renamedFrom string, declared []Resolved) error {
	if renamedFrom == "" || envName == "" || renamedFrom == appName {
		return nil
	}
	rows, err := store.New(p.Pool).ListResourcesForAppAndEnv(ctx, store.ListResourcesForAppAndEnvParams{
		ApplicationName: renamedFrom,
		EnvironmentName: &envName,
	})
	if err != nil {
		return err
	}
	declaredPG := map[string]bool{}
	for _, r := range declared {
		if r.Type == spec.ResourcePostgres {
			declaredPG[r.Name] = true
		}
	}
	slices.SortFunc(rows, func(a, b store.PdResource) int {
		return strings.Compare(a.ResourceName, b.ResourceName)
	})
	for _, row := range rows {
		if row.ResourceType == TypePostgres && row.DatabaseName != nil && !declaredPG[row.ResourceName] {
			return fmt.Errorf("the predecessor `%s` holds the database `%s` as its resource `%s`, which this spec does not declare; a rename would leave that data behind — declare `%s` in `resources:`",
				renamedFrom, *row.DatabaseName, row.ResourceName, row.ResourceName)
		}
	}
	return nil
}

// EnsureAll provisions all resolved resources matching filter (nil filter = all).
// alongsideTransfer runs inside the same tx as the first renamed_from claim transfer (or at the end if none).
func (p *Provisioner) EnsureAll(
	ctx context.Context,
	appName, envName, renamedFrom string,
	exposure spec.Exposure,
	declared []Resolved,
	filter func(Resolved) bool,
	alongsideTransfer func(pgx.Tx) error,
) ([]swarm.ResourceBinding, error) {
	if appName == PrivatePostgresApp && strings.TrimSpace(p.AdminPassword) == "" {
		return nil, fmt.Errorf("this deployment declares resources and nothing configured qits.deployments.postgres.admin-password")
	}
	ruleServer := ServerForExposure(exposure)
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
			b, err := p.ensurePostgres(ctx, appName, envName, renamedFrom, ruleServer, r, hook)
			if err != nil {
				return nil, err
			}
			bindings = append(bindings, b)
		case spec.ResourcePostgresMonitor:
			if strings.TrimSpace(p.AdminPassword) == "" {
				return nil, fmt.Errorf("this deployment declares resources and nothing configured qits.deployments.postgres.admin-password")
			}
			b, err := p.ensureMonitor(ctx, appName, envName, ruleServer, r)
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
	appName, envName, renamedFrom, ruleServer string,
	r Resolved,
	alongside func(pgx.Tx) error,
) (swarm.ResourceBinding, error) {
	var storedPass *string
	targetServer := ruleServer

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
				return fmt.Errorf("resource `%s` of %s currently claims `%s`, not `%s`; move it first", r.Name, appName, *ownRow.DatabaseName, r.Database)
			}
			targetServer = ownRow.Server
		} else if !errors.Is(ownErr, pgx.ErrNoRows) {
			return ownErr
		} else if renamedFrom != "" {
			if predRow, predErr := q.GetResourceOne(ctx, store.GetResourceOneParams{
				ApplicationName: renamedFrom,
				EnvironmentName: &envName,
				ResourceName:    r.Name,
			}); predErr == nil {
				if predRow.DatabaseName != nil && *predRow.DatabaseName != r.Database {
					return fmt.Errorf("predecessor `%s` resource `%s` claims `%s`, not `%s`; move it first", renamedFrom, r.Name, *predRow.DatabaseName, r.Database)
				}
				targetServer = predRow.Server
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
				shares := (claim.EnvironmentName == nil || *claim.EnvironmentName == envName) && claim.Server == targetServer
				if !shares {
					continue
				}
				return fmt.Errorf("the database `%s` is already provisioned for %s — two repositories cannot share one database, so name a different one in `resources:`", r.Database, claim.ApplicationName)
			}
			// Transfer claim from renamedFrom -> appName preserving password & server.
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
			targetServer = cur.Server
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
		inEffect, err = p.Pg.EnsureDatabase(ctx, targetServer, envName, r.Database, r.Role, fresh, storedPass)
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
				Server:            targetServer,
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
		// A deploy before the drop date keeps the database (qits-4313).
		cleared, err := q.ClearResourceDrop(ctx, existing.ID)
		if err != nil {
			return err
		}
		if cleared > 0 {
			p.log().Info("deploy cancels the drop of a retired application's database",
				"application", appName, "environment", envName, "server", existing.Server,
				"database", r.Database, "resourceId", existing.ID)
		}
		return nil
	})
	if err != nil {
		return swarm.ResourceBinding{}, err
	}

	return swarm.ResourceBinding{
		Name: r.Name,
		Values: map[string]string{
			"URL":      JDBCURL(targetServer, envName, r.Database),
			"USERNAME": r.Role,
			"PASSWORD": inEffect,
		},
	}, nil
}

func (p *Provisioner) ensureMonitor(ctx context.Context, appName, envName, ruleServer string, r Resolved) (swarm.ResourceBinding, error) {
	var storedPass *string
	targetServer := ruleServer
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
			targetServer = cur.Server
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
		inEffect, err = p.Pg.EnsureMonitorRole(ctx, targetServer, envName, r.Role, fresh, storedPass)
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
				Server:            targetServer,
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

	return swarm.ResourceBinding{
		Name: r.Name,
		Values: map[string]string{
			"URL":      JDBCURL(targetServer, envName, MaintenanceDB),
			"USERNAME": r.Role,
			"PASSWORD": inEffect,
		},
	}, nil
}

func (p *Provisioner) ensureIdpClient(ctx context.Context, appName, envName string, r Resolved) (swarm.ResourceBinding, error) {
	if !strings.Contains(p.PlatformDomain, ".") {
		return swarm.ResourceBinding{}, fmt.Errorf("QITS_DOMAIN must be configured to provision idp:client")
	}
	idpURL := "https://idp.qits." + p.PlatformDomain + "/idp"

	var storedSecret *string
	err := domain.InTx(ctx, p.Pool, func(tx pgx.Tx) error {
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
				Server:            ServerPublic,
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
			p.log().Warn("skipping idp client retirement: referenced by settings", "clientId", cid, "count", len(refs))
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
		host, dbName := parseJDBCHostAndDB(rawURL)
		if dbName == "" {
			continue
		}
		server := ""
		if envName != "" {
			if host == ServerHost(ServerPrivate, envName) {
				server = ServerPrivate
			} else if host == ServerHost(ServerPublic, envName) {
				server = ServerPublic
			}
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
							Server:       server,
						})
					}
				}
				srv := server
				if srv == "" {
					srv = ServerPublic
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
					Server:          srv,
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
				Server:       server,
			})
		})
	}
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
