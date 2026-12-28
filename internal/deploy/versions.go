// Package deploy implements the single-worker deployment engine, release tips,
// deployment requests, observer, owed release sweeps, hold issues, and operator levers
// matching qits-deployments-service.
package deploy

import (
	"context"
	"strconv"
	"strings"
	"sync"

	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// CompareVersions compares two release version strings identically to Java's Versions.compare:
// dot-separated segments; when both are non-empty ASCII digits <= 18 chars compare as int64,
// else lexicographically; tie-break on segment count.
func CompareVersions(left, right string) int {
	if left == right {
		return 0
	}
	if left == "" {
		return -1
	}
	if right == "" {
		return 1
	}
	ls := strings.Split(left, ".")
	rs := strings.Split(right, ".")
	n := len(ls)
	if len(rs) < n {
		n = len(rs)
	}
	for i := 0; i < n; i++ {
		if ls[i] == rs[i] {
			continue
		}
		if isNumericSegment(ls[i]) && isNumericSegment(rs[i]) {
			lv, _ := strconv.ParseInt(ls[i], 10, 64)
			rv, _ := strconv.ParseInt(rs[i], 10, 64)
			if lv < rv {
				return -1
			}
			if lv > rv {
				return 1
			}
			continue
		}
		if ls[i] < rs[i] {
			return -1
		}
		return 1
	}
	if len(ls) < len(rs) {
		return -1
	}
	if len(ls) > len(rs) {
		return 1
	}
	return 0
}

// IsNewerVersion reports whether candidate is strictly newer than floor.
func IsNewerVersion(candidate, floor string) bool {
	return CompareVersions(candidate, floor) > 0
}

func isNumericSegment(s string) bool {
	if len(s) == 0 || len(s) > 18 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// PackageAppName extracts the application name from a Docker package name (e.g. "qits/qits-ci" -> "qits-ci").
func PackageAppName(packageName string) string {
	s := strings.TrimSpace(packageName)
	if idx := strings.LastIndex(s, "/"); idx >= 0 {
		s = s[idx+1:]
	}
	if idx := strings.Index(s, ":"); idx >= 0 {
		s = s[:idx]
	}
	return s
}

// ReleaseTips tracks monotonic per-application release tips so out-of-order events never downgrade.
type ReleaseTips struct {
	Pool *db.Pool

	mu        sync.Mutex
	announced map[string]string
	before    map[string]string // the tip that the last claim replaced
}

func (t *ReleaseTips) newestRequested(ctx context.Context, app string) (string, error) {
	vers, err := store.New(t.Pool).ListDistinctVersionsForApplication(ctx, app)
	if err != nil {
		return "", err
	}
	best := ""
	for _, v := range vers {
		if best == "" || CompareVersions(v, best) > 0 {
			best = v
		}
	}
	return best, nil
}

// Claim advances the tip for app if version is strictly newer than the current floor.
func (t *ReleaseTips) Claim(ctx context.Context, app, version string) (bool, error) {
	return t.advance(ctx, app, version, false)
}

// Reclaim advances (or keeps) the tip for app if version >= current floor (interrupted retries).
func (t *ReleaseTips) Reclaim(ctx context.Context, app, version string) (bool, error) {
	return t.advance(ctx, app, version, true)
}

func (t *ReleaseTips) advance(ctx context.Context, app, version string, allowEqual bool) (bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.announced == nil {
		t.announced, t.before = map[string]string{}, map[string]string{}
	}
	floor, ok := t.announced[app]
	if !ok {
		dbFloor, err := t.newestRequested(ctx, app)
		if err != nil {
			return false, err
		}
		floor = dbFloor
	}
	if floor != "" {
		cmp := CompareVersions(version, floor)
		if allowEqual {
			if cmp < 0 {
				return false, nil
			}
		} else if cmp <= 0 {
			return false, nil
		}
	}
	t.announced[app], t.before[app] = version, floor
	return true, nil
}

// isClaimed reports whether a release of exactly this version was the last one this process claimed.
func (t *ReleaseTips) isClaimed(app, version string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.announced[app] == version
}

// Unclaim takes back the claim of a release that could not be recorded, so that it can be claimed when
// it comes again.
func (t *ReleaseTips) Unclaim(app, version string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.announced[app] != version {
		return
	}
	if t.before[app] == "" {
		delete(t.announced, app)
	} else {
		t.announced[app] = t.before[app]
	}
}

// IsTip reports whether version is >= the newest known release of app.
func (t *ReleaseTips) IsTip(ctx context.Context, app, version string) (bool, error) {
	t.mu.Lock()
	here, ok := t.announced[app]
	t.mu.Unlock()
	if ok && CompareVersions(version, here) < 0 {
		return false, nil
	}
	newest, err := t.newestRequested(ctx, app)
	if err != nil {
		return false, err
	}
	if newest == "" {
		return true, nil
	}
	return CompareVersions(version, newest) >= 0, nil
}
