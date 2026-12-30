// Package settings implements pd_setting CRUD and settings preview/diff matching
// qits-deployments-service's Settings, SettingsPreview, and SettingsDiff.
package settings

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// PreviewDriver supplies live and staged environment maps for GET /settings/preview/{app}/{env}.
type PreviewDriver interface {
	// LiveEnvironment is what the live service was defined with, and the names of its secret variables: nobody says
	// their values.
	LiveEnvironment(ctx context.Context, serviceName string) (env map[string]string, secrets []string)
	// ChangedSecrets are the secrets, by name, that the next deployment of dep's version changes on the live service.
	ChangedSecrets(ctx context.Context, app string, tier store.PdEnvironment, dep *store.PdDeployment) (map[string]bool, error)
	// StagedEnvironment is what the next deployment of dep's version states, dep nil when there is
	// none, and the settings that version retires, which it is not handed.
	StagedEnvironment(ctx context.Context, app string, tier store.PdEnvironment, dep *store.PdDeployment) (env, retired []string, err error)
}

// Service manages pd_setting rows and settings previews.
type Service struct {
	Pool           *db.Pool
	Driver         PreviewDriver
	OnEgressSecret func(app, env, key string)
}

// The shapes of the API, as docs/openapi.yml has them.
type (
	SettingDTO        = apigen.PdSettingDto
	PutSettingRequest = apigen.PutSettingRequest
	PreviewEntryDTO   = apigen.PreviewEntry
	PreviewChangeDTO  = apigen.PreviewChange
	PreviewDTO        = apigen.PdSettingsPreviewDto
)

func toDTO(row store.PdSetting) SettingDTO {
	var val *string
	if !row.Secret {
		v := row.Value
		val = &v
	}
	return SettingDTO{
		Application: row.ApplicationName,
		Environment: row.EnvironmentName,
		Key:         row.SettingKey,
		Value:       val,
		Secret:      row.Secret,
		UpdatedAt:   row.UpdatedAt.UTC(),
		UpdatedBy:   row.UpdatedBy,
	}
}

// List implements GET /deployments/api/settings.
func (s *Service) List(ctx context.Context, application, environment string) ([]SettingDTO, error) {
	appFilter := strings.TrimSpace(application)
	if appFilter != "" {
		var err error
		if appFilter, err = domain.RequireName(appFilter, "application"); err != nil {
			return nil, err
		}
	}
	envFilter := strings.TrimSpace(environment)
	if envFilter != "" {
		var err error
		if envFilter, err = domain.RequireName(envFilter, "environment"); err != nil {
			return nil, err
		}
	}
	rows, err := store.New(s.Pool).ListSettings(ctx, store.ListSettingsParams{
		Column1: appFilter,
		Column2: envFilter,
	})
	if err != nil {
		return nil, err
	}
	out := make([]SettingDTO, 0, len(rows))
	for _, r := range rows {
		out = append(out, toDTO(r))
	}
	return out, nil
}

// Put implements PUT /deployments/api/settings/{application}/{environment}/{key}.
func (s *Service) Put(ctx context.Context, app, env, key string, req *PutSettingRequest, actor *string) (SettingDTO, error) {
	if _, err := domain.RequireName(app, "application"); err != nil {
		return SettingDTO{}, err
	}
	if _, err := domain.RequireName(env, "environment"); err != nil {
		return SettingDTO{}, err
	}
	if _, err := domain.RequireWritableSettingKey(key); err != nil {
		return SettingDTO{}, err
	}
	if req == nil || req.Value == nil {
		return SettingDTO{}, domain.BadRequest("value is required")
	}
	secret := false
	if req.Secret != nil {
		secret = *req.Secret
	}

	var saved store.PdSetting
	var changed bool
	err := domain.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		existing, err := q.GetSetting(ctx, store.GetSettingParams{
			ApplicationName: app,
			EnvironmentName: env,
			SettingKey:      key,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			changed = true
		} else if err != nil {
			return err
		} else {
			changed = existing.Value != *req.Value || existing.Secret != secret
		}
		row, err := q.UpsertSetting(ctx, store.UpsertSettingParams{
			ID:              ids.New().String(),
			ApplicationName: app,
			EnvironmentName: env,
			SettingKey:      key,
			Value:           *req.Value,
			Secret:          secret,
			UpdatedAt:       time.Now().UTC(),
			UpdatedBy:       actor,
		})
		if err != nil {
			return err
		}
		saved = row
		return nil
	})
	if err != nil {
		return SettingDTO{}, err
	}
	if changed && s.OnEgressSecret != nil {
		s.OnEgressSecret(app, env, key)
	}
	return toDTO(saved), nil
}

// Delete implements DELETE /deployments/api/settings/{application}/{environment}/{key}.
func (s *Service) Delete(ctx context.Context, app, env, key string) error {
	if _, err := domain.RequireName(app, "application"); err != nil {
		return err
	}
	if _, err := domain.RequireName(env, "environment"); err != nil {
		return err
	}
	if _, err := domain.RequireSettingKey(key); err != nil {
		return err
	}
	n, err := store.New(s.Pool).DeleteSetting(ctx, store.DeleteSettingParams{
		ApplicationName: app,
		EnvironmentName: env,
		SettingKey:      key,
	})
	if err != nil {
		return err
	}
	if n == 0 {
		return domain.NotFound(fmt.Sprintf("no setting %s for %s in %s", key, app, env))
	}
	if s.OnEgressSecret != nil {
		s.OnEgressSecret(app, env, key)
	}
	return nil
}

// DeleteRetired deletes a setting that is no longer read (qits-5378), unless it was set again after
// updatedAt, the time it had when that was decided. It reports whether it deleted one.
func (s *Service) DeleteRetired(ctx context.Context, app, env, key string, updatedAt time.Time) (bool, error) {
	n, err := store.New(s.Pool).DeleteSettingUnchanged(ctx, store.DeleteSettingUnchangedParams{
		ApplicationName: app,
		EnvironmentName: env,
		SettingKey:      key,
		UpdatedAt:       updatedAt,
	})
	if err != nil || n == 0 {
		return false, err
	}
	if s.OnEgressSecret != nil {
		s.OnEgressSecret(app, env, key)
	}
	return true, nil
}

// Preview implements GET /deployments/api/settings/preview/{application}/{environment}.
func (s *Service) Preview(ctx context.Context, app, env, extras string) (PreviewDTO, error) {
	if trimmed := strings.TrimSpace(extras); trimmed != "" && trimmed != "include" && trimmed != "exclude" {
		return PreviewDTO{}, domain.BadRequest(fmt.Sprintf("extras is 'include' or 'exclude', not '%s'", extras))
	}
	if _, err := domain.RequireName(app, "application"); err != nil {
		return PreviewDTO{}, err
	}
	if _, err := domain.RequireName(env, "environment"); err != nil {
		return PreviewDTO{}, err
	}
	q := store.New(s.Pool)
	tier, err := q.GetEnvironmentByName(ctx, env)
	if errors.Is(err, pgx.ErrNoRows) {
		return PreviewDTO{}, domain.NotFound("no environment " + env)
	}
	if err != nil {
		return PreviewDTO{}, err
	}

	deps, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
		ApplicationName: app,
		EnvironmentID:   &tier.ID,
	})
	if err != nil {
		return PreviewDTO{}, err
	}
	var dep *store.PdDeployment
	if len(deps) > 0 {
		// A redeploy takes the ACTIVE one, whatever failed after it.
		dep = &deps[max(0, slices.IndexFunc(deps, func(d store.PdDeployment) bool { return d.Status == "ACTIVE" }))]
	} else {
		if _, err := q.GetServiceByName(ctx, app); errors.Is(err, pgx.ErrNoRows) {
			return PreviewDTO{}, domain.NotFound(fmt.Sprintf("the deployer knows no application %s in %s", app, env))
		} else if err != nil {
			return PreviewDTO{}, err
		}
	}

	rows, err := q.ListSettings(ctx, store.ListSettingsParams{
		Column1: app,
		Column2: env,
	})
	if err != nil {
		return PreviewDTO{}, err
	}

	serviceName := domain.WireAlias(env, app)
	if dep != nil && dep.ContainerName != nil && strings.TrimSpace(*dep.ContainerName) != "" {
		serviceName = *dep.ContainerName
	}

	next := map[string]string{}
	running := map[string]string{}
	var retired, liveSecrets []string
	if s.Driver != nil {
		var staged []string
		staged, retired, err = s.Driver.StagedEnvironment(ctx, app, tier, dep)
		if err != nil {
			return PreviewDTO{}, err
		}
		next = parseEnvPairs(staged)
		var live map[string]string
		live, liveSecrets = s.Driver.LiveEnvironment(ctx, serviceName)
		maps.Copy(running, live)
	}
	secretKeys := map[string]bool{}
	for _, r := range rows {
		if r.Secret {
			secretKeys[r.SettingKey] = true
		}
		if !slices.Contains(retired, r.SettingKey) {
			next[r.SettingKey] = r.Value
		}
	}

	// The live value of a secret stays with nodes-control, which says whether the next one is another.
	changedSecrets, secretsKnown := map[string]bool{}, true
	for _, k := range liveSecrets {
		secretKeys[k], running[k] = true, ""
	}
	if slices.ContainsFunc(liveSecrets, func(k string) bool { _, stays := next[k]; return stays }) {
		if changedSecrets, err = s.Driver.ChangedSecrets(ctx, app, tier, dep); err != nil {
			secretsKnown = false
		}
	}
	var unknown []string

	allKeysSet := make(map[string]struct{}, len(next)+len(running))
	for k := range next {
		allKeysSet[k] = struct{}{}
	}
	for k := range running {
		allKeysSet[k] = struct{}{}
	}
	allKeys := make([]string, 0, len(allKeysSet))
	for k := range allKeysSet {
		allKeys = append(allKeys, k)
	}
	sort.Strings(allKeys)

	added := []PreviewEntryDTO{}
	removed := []PreviewEntryDTO{}
	changed := []PreviewChangeDTO{}
	kept := []PreviewEntryDTO{}
	unchanged := 0

	for _, k := range allKeys {
		nextVal, inNext := next[k]
		runVal, inRun := running[k]
		sec := secretKeys[k] || domain.LooksSecret(k)
		mask := func(v string) *string {
			if sec {
				return nil
			}
			cp := v
			return &cp
		}
		switch {
		case inNext && !inRun:
			added = append(added, PreviewEntryDTO{Key: k, Value: mask(nextVal), Secret: sec})
		// A resource key the claims no longer state leaves with the next update (qits-5000).
		case !inNext && domain.KeptByDeployer(k) && !domain.LeavesWithItsResource(k) && !slices.Contains(domain.RetiredCertificateKeys, k):
			kept = append(kept, PreviewEntryDTO{Key: k, Value: mask(runVal), Secret: sec})
		case !inNext:
			removed = append(removed, PreviewEntryDTO{Key: k, Value: mask(runVal), Secret: sec})
		case slices.Contains(liveSecrets, k) && !secretsKnown:
			unknown = append(unknown, k)
		case slices.Contains(liveSecrets, k) && changedSecrets[k]:
			changed = append(changed, PreviewChangeDTO{Key: k, From: nil, To: nil, Secret: true})
		case slices.Contains(liveSecrets, k), nextVal == runVal:
			unchanged++
		default:
			changed = append(changed, PreviewChangeDTO{Key: k, From: mask(runVal), To: mask(nextVal), Secret: sec})
		}
	}

	var shownKept []PreviewEntryDTO
	if strings.TrimSpace(extras) == "include" {
		shownKept = kept
	}
	text := previewText(added, removed, changed, shownKept, unchanged)
	if len(unknown) > 0 {
		text += "\nNot known whether they change, since nodes-control did not compare them: " + strings.Join(unknown, ", ") + "."
	} else if len(liveSecrets) > 0 {
		text += "\nThe values of secrets were compared at nodes-control, without being shown."
	}
	return PreviewDTO{
		Application:    app,
		Environment:    env,
		ExtrasIncluded: false,
		Added:          added,
		Removed:        removed,
		Changed:        changed,
		Kept:           kept,
		Unchanged:      int32(unchanged),
		Text:           text,
	}, nil
}

// previewText is a line for each difference: + added, - removed, ~ changed, = kept.
func previewText(added, removed []PreviewEntryDTO, changed []PreviewChangeDTO, kept []PreviewEntryDTO, unchanged int) string {
	shown := func(v *string) string {
		if v == nil {
			return "********"
		}
		return strings.NewReplacer("\r", `\r`, "\n", `\n`).Replace(*v)
	}
	var out strings.Builder
	entries := func(sign string, all []PreviewEntryDTO) {
		for _, e := range all {
			fmt.Fprintf(&out, "%s %s=%s\n", sign, e.Key, shown(e.Value))
		}
	}
	entries("+", added)
	entries("-", removed)
	for _, c := range changed {
		fmt.Fprintf(&out, "~ %s %s -> %s\n", c.Key, shown(c.From), shown(c.To))
	}
	entries("=", kept)
	fmt.Fprintf(&out, "%d unchanged.", unchanged)
	return out.String()
}

func parseEnvPairs(pairs []string) map[string]string {
	out := make(map[string]string, len(pairs))
	for _, p := range pairs {
		if strings.HasPrefix(p, "=") || p == "" {
			continue
		}
		if idx := strings.IndexByte(p, '='); idx >= 0 {
			out[p[:idx]] = p[idx+1:]
		} else {
			out[p] = ""
		}
	}
	return out
}

// CopyForRename copies the settings renamedFrom holds in environment onto applicationName,
// for a rename's first deployment (Java Settings.copyForRename). A key the successor already
// has is left as it is, the secret flag is kept, and nothing of another environment is read.
// It returns the copied keys, sorted. A renamedFrom that is empty or the application itself
// copies nothing. q runs it inside the caller's transaction.
func CopyForRename(ctx context.Context, q *store.Queries, renamedFrom, applicationName, environment string) ([]string, error) {
	if strings.TrimSpace(renamedFrom) == "" || renamedFrom == applicationName {
		return nil, nil
	}
	env, err := domain.RequireName(environment, "environment")
	if err != nil {
		return nil, err
	}
	predecessorRows, err := q.ListSettings(ctx, store.ListSettingsParams{Column1: renamedFrom, Column2: env})
	if err != nil || len(predecessorRows) == 0 {
		return nil, err
	}
	own, err := q.ListSettings(ctx, store.ListSettingsParams{Column1: applicationName, Column2: env})
	if err != nil {
		return nil, err
	}
	existing := map[string]bool{}
	for _, row := range own {
		existing[row.SettingKey] = true
	}
	by := "rename from " + renamedFrom
	now := time.Now().UTC()
	var copied []string
	for _, row := range predecessorRows {
		if existing[row.SettingKey] {
			continue
		}
		if _, err := q.UpsertSetting(ctx, store.UpsertSettingParams{
			ID:              ids.New().String(),
			ApplicationName: applicationName,
			EnvironmentName: env,
			SettingKey:      row.SettingKey,
			Value:           row.Value,
			Secret:          row.Secret,
			UpdatedAt:       now,
			UpdatedBy:       &by,
		}); err != nil {
			return nil, err
		}
		copied = append(copied, row.SettingKey)
	}
	sort.Strings(copied)
	return copied, nil
}

// CopyForRename is the package function in a transaction of its own.
func (s *Service) CopyForRename(ctx context.Context, renamedFrom, applicationName, environment string) ([]string, error) {
	var copied []string
	err := domain.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		var err error
		copied, err = CopyForRename(ctx, store.New(tx), renamedFrom, applicationName, environment)
		return err
	})
	return copied, err
}

// Retire deletes every setting applicationName holds in environment and returns how many
// went (Java Settings.retire). A second call finds nothing and deletes nothing.
func (s *Service) Retire(ctx context.Context, applicationName, environment string) (int, error) {
	app, err := domain.RequireName(applicationName, "application")
	if err != nil {
		return 0, err
	}
	env, err := domain.RequireName(environment, "environment")
	if err != nil {
		return 0, err
	}
	n := 0
	err = domain.InTx(ctx, s.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		rows, err := q.ListSettings(ctx, store.ListSettingsParams{Column1: app, Column2: env})
		if err != nil {
			return err
		}
		n = len(rows)
		return q.DeleteSettingsForPlace(ctx, store.DeleteSettingsForPlaceParams{ApplicationName: app, EnvironmentName: env})
	})
	return n, err
}
