package deploy

// The stored values of settings that a release retires (qits-5378). A release that no longer reads a
// setting names it in `retired-settings:` of its deployments.yml. It is then not handed the stored
// value. The value itself stays for as long as a version that reads it may be put back, and is
// deleted by the first deployment after that.

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

const (
	// retiredSettingKeepsFor is how long after it stopped serving a version still keeps the settings it
	// reads: the registry keeps recent images, so for that long a rollback to it can still be asked for.
	retiredSettingKeepsFor = 24 * time.Hour
	// retiredSettingsTimeout bounds the reads of earlier files, which hold the deploy worker.
	retiredSettingsTimeout = 30 * time.Second
)

// withholdRetired splits stored settings into what a version that retires some is handed, and those.
func withholdRetired(stored map[string]string, retired []string) (handed, withheld map[string]string) {
	handed, withheld = map[string]string{}, map[string]string{}
	for k, v := range stored {
		if slices.Contains(retired, k) {
			withheld[k] = v
		} else {
			handed[k] = v
		}
	}
	return handed, withheld
}

// deleteRetiredSettings deletes the stored settings that the deployment depID, just recorded as
// ACTIVE, retires and that no version which may be put back reads. s is its deployments.yml, nil when
// it was not read yet. It fails nothing: what cannot be told now is left to the next deployment.
func (e *Engine) deleteRetiredSettings(ctx context.Context, depID, appName string, tier store.PdEnvironment, s *spec.Spec) {
	if e.Settings == nil || tier.Name == "" || (s != nil && len(s.RetiredSettings) == 0) {
		return
	}
	readCtx, cancel := context.WithTimeout(ctx, retiredSettingsTimeout)
	defer cancel()
	unread, err := e.unreadSettings(readCtx, depID, appName, tier, s, time.Now().UTC())
	if err != nil {
		e.log().Warn("whether the retired settings of an application can be deleted is unknown, so they are kept; its next deployment tries again",
			"application", appName, "environment", tier.Name, "error", err)
		return
	}
	if len(unread) == 0 {
		return
	}
	wctx, done := outlivingStop(ctx)
	defer done()
	var deleted []string
	for _, row := range unread {
		ok, err := e.Settings.DeleteRetired(wctx, appName, tier.Name, row.SettingKey, row.UpdatedAt)
		if err != nil {
			e.log().Warn("could not delete a retired setting; the next deployment tries again",
				"application", appName, "environment", tier.Name, "key", row.SettingKey, "error", err)
			continue
		}
		if ok {
			deleted = append(deleted, row.SettingKey)
			e.log().Info("deleted a retired setting", "application", appName, "environment", tier.Name, "key", row.SettingKey)
		}
	}
	if len(deleted) == 0 {
		return
	}
	line := "[deleted the stored settings that this release and those before it retire: " + strings.Join(deleted, ", ") + "]"
	if err := store.New(e.Pool).AppendDeploymentDetail(wctx, store.AppendDeploymentDetailParams{ID: depID, Line: line}); err != nil {
		e.log().Warn("could not note the deleted settings on their deployment", "application", appName, "deployment", depID, "error", err)
	}
}

// unreadSettings are the stored settings of a place that can be deleted: the ACTIVE deployment depID
// retires them, and so does the version that served before it and every other one that served in the
// last retiredSettingKeepsFor. One that may have been set after its retirement began is not among them,
// since somebody wants it. An error says that this is not known.
func (e *Engine) unreadSettings(ctx context.Context, depID, appName string, tier store.PdEnvironment, s *spec.Spec, now time.Time) ([]store.PdSetting, error) {
	q := store.New(e.Pool)
	stored, err := q.ListSettings(ctx, store.ListSettingsParams{Column1: appName, Column2: tier.Name})
	if err != nil || len(stored) == 0 {
		return nil, err
	}
	onlyThose := func(retired []string) {
		stored = slices.DeleteFunc(stored, func(r store.PdSetting) bool { return !slices.Contains(retired, r.SettingKey) })
	}
	if s != nil {
		if onlyThose(s.RetiredSettings); len(stored) == 0 {
			return nil, nil
		}
	}
	deps, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{ApplicationName: appName, EnvironmentID: &tier.ID})
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(deps, func(d store.PdDeployment) bool { return d.ID == depID })
	if i < 0 || deps[i].Status != "ACTIVE" {
		return nil, nil
	}
	active := deps[i]
	if deref(active.Version) == "" {
		return nil, errors.New("the deployment names no released version")
	}

	// What each version retires, by version.
	read := map[string][]string{}
	if s != nil {
		read[*active.Version] = s.RetiredSettings
	}
	retiredBy := func(d store.PdDeployment) ([]string, error) {
		version := deref(d.Version)
		if retired, ok := read[version]; ok {
			return retired, nil
		}
		// At the commit it was deployed from: the git host deletes the tag of a release after a day, also
		// while its version still serves or can be put back, and never a commit.
		declared, _, _, err := e.declaredAt(ctx, d, cmp.Or(deref(d.CommitSha), tagRef(version)))
		if err != nil {
			return nil, errors.New("the deployments.yml of " + cmp.Or(version, "deployment "+d.ID) + ": " + err.Error())
		}
		read[version] = declared.RetiredSettings
		return declared.RetiredSettings, nil
	}
	retired, err := retiredBy(active)
	if err != nil {
		return nil, err
	}
	if onlyThose(retired); len(stored) == 0 {
		return nil, nil
	}

	purged, err := e.purgedUntil(ctx, appName, &tier.ID)
	if err != nil {
		return nil, err
	}
	// Every deployment that had a service, also one that vanished or that came before a decommission.
	ran := slices.DeleteFunc(deps, func(d store.PdDeployment) bool {
		return !hasServed(d) && d.Status != "GONE" && d.Status != "SCALED_TO_ZERO"
	})
	// finished_at is when a deployment became ACTIVE: what replaces it leaves that as it is. An
	// observation that recovers it and a retirement write a later time, which only keeps more here.
	activeFrom := func(d store.PdDeployment) time.Time {
		if d.FinishedAt == nil {
			return now
		}
		return *d.FinishedAt
	}
	slices.SortStableFunc(ran, func(a, b store.PdDeployment) int { return activeFrom(b).Compare(activeFrom(a)) })

	until, others := now, 0
	for _, d := range ran {
		if isPurged(d, purged) || !hasServed(d) {
			continue // cannot be put back
		}
		// No row says when it stopped serving: that is when the one after it became ACTIVE.
		recent := !until.Before(now.Add(-retiredSettingKeepsFor))
		until = activeFrom(d)
		if deref(d.Version) == *active.Version || (others > 0 && !recent) {
			continue
		}
		others++
		retired, err := retiredBy(d)
		if err != nil {
			return nil, err
		}
		if onlyThose(retired); len(stored) == 0 {
			return nil, nil
		}
	}
	if others == 0 {
		return nil, nil
	}

	var unread []store.PdSetting
	for _, row := range stored {
		again, err := maySetWhileRetired(ran, row, retiredBy)
		if err != nil {
			return nil, err
		}
		if again {
			e.log().Info("a retired setting is kept, since it was set after its retirement began or may have been",
				"application", appName, "environment", tier.Name, "key", row.SettingKey)
			continue
		}
		unread = append(unread, row)
	}
	return unread, nil
}

// maySetWhileRetired reports whether a setting may have been set after its retirement began. ran is
// newest first. The newest deployment there was when the setting was set tells: if its version retires
// the setting, somebody wants the value although it is retired. It compares with created_at, which
// nothing overwrites and which is never later than the moment a deployment became ACTIVE: finished_at
// may be later, and a value set in between would then be deleted. A setting that is older than every
// deployment on record is judged by the oldest one, since what ran before that is not known.
func maySetWhileRetired(ran []store.PdDeployment, row store.PdSetting, retiredBy func(store.PdDeployment) ([]string, error)) (bool, error) {
	i := slices.IndexFunc(ran, func(d store.PdDeployment) bool { return !d.CreatedAt.After(row.UpdatedAt) })
	if i < 0 {
		i = len(ran) - 1
	}
	retired, err := retiredBy(ran[i])
	return slices.Contains(retired, row.SettingKey), err
}
