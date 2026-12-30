package deploy

// Settings that a release retires (qits-5378).

import (
	"bytes"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

const (
	shop     = "qits-shop"
	shopSvc  = "dev-qits-shop"
	oldKey   = "OLD_PIN"
	noneGone = "routes: /shop\n"
	retires  = noneGone + "retired-settings: " + oldKey + "\n"
	aDayLong = retiredSettingKeepsFor + time.Hour
)

// oldPin is the stored value of oldKey, a secret whose key does not look like one.
var oldPin = strings.Join([]string{"never", "in", "a", "log"}, "-")

type retiredHarness struct {
	*harness
	logs *bytes.Buffer
}

// newRetiredHarness has 1.0.0, which reads oldKey, and 2.0.0, 3.0.0 and 4.0.0, which retire it.
// 1.0.0 is deployed, with a stored value of oldKey and one of KEPT.
func newRetiredHarness(t *testing.T) *retiredHarness {
	h := &retiredHarness{harness: newHarness(t), logs: &bytes.Buffer{}}
	h.e.Log = slog.New(slog.NewTextHandler(h.logs, nil))
	h.spec("1.0.0", noneGone)
	for _, v := range []string{"2.0.0", "3.0.0", "4.0.0"} {
		h.spec(v, retires)
	}
	h.put(shop, oldKey, oldPin, true)
	h.put(shop, "KEPT", "k", false)
	h.deploy("1.0.0")
	return h
}

func (h *retiredHarness) put(app, key, value string, secret bool) {
	h.t.Helper()
	if _, err := h.e.Settings.Put(h.ctx, app, "dev", key, &settings.PutSettingRequest{Value: &value, Secret: &secret}, nil); err != nil {
		h.t.Fatal(err)
	}
}

// deploy releases a version, which must go live, and says whether the service has oldKey.
func (h *retiredHarness) deploy(version string) (handed bool) {
	h.t.Helper()
	h.ship(shop, version)
	d := h.live(version)
	if s := deref(d.Detail); strings.Contains(s, oldPin) || strings.Contains(h.logs.String(), oldPin) {
		h.t.Fatalf("the value is in a detail or a log: %s\n%s", s, h.logs)
	}
	return slices.Contains(h.docker.Service(shopSvc).Env, oldKey+"="+oldPin)
}

// live is the newest deployment, which must be the ACTIVE one of version.
func (h *retiredHarness) live(version string) store.PdDeployment {
	h.t.Helper()
	d := h.deployments(shop)[0]
	if d.Status != "ACTIVE" || deref(d.Version) != version {
		h.t.Fatalf("the newest deployment is %s of %s: %s", d.Status, deref(d.Version), deref(d.Detail))
	}
	return d
}

// row changes the deployments of a version in the database.
func (h *retiredHarness) row(version, change string) {
	h.t.Helper()
	if _, err := h.pool.Exec(h.ctx, "UPDATE pd_deployment SET "+change+" WHERE version = $1", version); err != nil {
		h.t.Fatal(err)
	}
}

func (h *retiredHarness) stored(app, key string) bool {
	h.t.Helper()
	rows, err := h.e.Settings.List(h.ctx, app, "dev")
	if err != nil {
		h.t.Fatal(err)
	}
	return slices.ContainsFunc(rows, func(r settings.SettingDTO) bool { return r.Key == key })
}

func (h *retiredHarness) want(stored bool) {
	h.t.Helper()
	if got := h.stored(shop, oldKey); got != stored {
		h.t.Fatalf("stored = %v, want %v; %s", got, stored, h.logs)
	}
	if !h.stored(shop, "KEPT") {
		h.t.Fatal("a setting that no release names is kept")
	}
	d := h.deployments(shop)[0]
	if noted := strings.Contains(deref(d.Detail), "deleted the stored settings"); stored && noted {
		h.t.Fatalf("nothing was deleted: %s", deref(d.Detail))
	}
}

// pass makes everything that happened so far older.
func (h *harness) pass(by time.Duration) {
	h.t.Helper()
	for _, sql := range []string{
		"UPDATE pd_deployment SET created_at = created_at - $1::interval, finished_at = finished_at - $1::interval",
		"UPDATE pd_setting SET updated_at = updated_at - $1::interval",
	} {
		if _, err := h.pool.Exec(h.ctx, sql, by); err != nil {
			h.t.Fatal(err)
		}
	}
}

func TestARetiredSettingIsWithheldAtOnceAndDeletedByTheSecondReleaseThatRetiresIt(t *testing.T) {
	h := newRetiredHarness(t)
	var told []string
	h.e.Settings.OnEgressSecret = func(app, env, key string) { told = append(told, app+" "+env+" "+key) }
	if !slices.Contains(h.docker.Service(shopSvc).Env, oldKey+"="+oldPin) {
		t.Fatal("a release that reads it is handed it")
	}
	h.pass(aDayLong)
	h.docker.ResetCalls()
	if h.deploy("2.0.0") {
		t.Fatal("a release that retires it is not handed it")
	}
	update := h.docker.CallsLike("service", "update")[0]
	if strings.Contains(strings.Join(argsAfter(update, "--env"), " "), oldKey+"=") || !slices.Contains(argsAfter(update, "--env"), "KEPT=k") {
		t.Fatalf("update %v", update)
	}
	h.want(true)

	h.pass(aDayLong)
	h.deploy("3.0.0")
	h.want(false)
	mustContain(t, deref(h.live("3.0.0").Detail), "[deleted the stored settings that this release and those before it retire: "+oldKey+"]")
	if n := strings.Count(h.logs.String(), `msg="deleted a retired setting" application=qits-shop environment=dev key=OLD_PIN`); n != 1 {
		t.Fatalf("logged %d times: %s", n, h.logs)
	}
	if !slices.Equal(told, []string{"qits-shop dev OLD_PIN"}) {
		t.Fatalf("told %v", told)
	}
	h.deploy("4.0.0")
	if n := strings.Count(h.logs.String(), "deleted a retired setting"); n != 1 {
		t.Fatalf("deleted %d times", n)
	}
}

func TestARetiredSettingStaysWhileAVersionThatReadsItServedToday(t *testing.T) {
	h := newRetiredHarness(t)
	h.deploy("2.0.0")
	h.deploy("3.0.0")
	h.want(true)
	// Its last deployment is long ago, and it still served until yesterday.
	h.pass(retiredSettingKeepsFor - time.Hour)
	h.deploy("4.0.0")
	h.want(true)
	h.pass(2 * time.Hour)
	if _, err := h.e.Redeploy(h.ctx, domain.ApplicationKeyOf(&h.env.ID, shop)); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.want(false)
}

func TestAVersionThatWasLiveForLongCountsUntilItWasReplaced(t *testing.T) {
	h := newRetiredHarness(t)
	h.pass(30 * aDayLong)
	h.deploy("2.0.0")
	h.deploy("3.0.0")
	h.want(true)
}

func TestTheSameVersionTwiceIsNoSecondRelease(t *testing.T) {
	h := newRetiredHarness(t)
	h.pass(aDayLong)
	h.deploy("2.0.0")
	h.pass(aDayLong)
	h.deploy("2.0.0")
	h.want(true)
}

func TestARollbackToAVersionThatReadsARetiredSettingGetsIt(t *testing.T) {
	h := newRetiredHarness(t)
	h.deploy("2.0.0")
	h.deploy("3.0.0")
	if _, err := h.e.Rollback(h.ctx, domain.ApplicationKeyOf(&h.env.ID, shop), &RollbackRequest{Version: "1.0.0", Reason: "broken"}, "alice"); err != nil {
		t.Fatal(err)
	}
	h.drain()
	h.live("1.0.0")
	if !slices.Contains(h.docker.Service(shopSvc).Env, oldKey+"="+oldPin) {
		t.Fatal("the version is handed what it reads")
	}
	h.want(true)
	// What came before the rollback is no longer the version before.
	h.pass(aDayLong)
	h.deploy("4.0.0")
	h.want(true)
}

func TestASettingThatIsNoLongerListedIsHandedOverAndKept(t *testing.T) {
	h := newRetiredHarness(t)
	h.pass(aDayLong)
	h.deploy("2.0.0")
	h.spec("3.0.0", noneGone)
	h.pass(aDayLong)
	if !h.deploy("3.0.0") {
		t.Fatal("a release that names it no more is handed it")
	}
	h.want(true)
}

func TestASettingThatIsSetAgainAfterItsRetirementIsKept(t *testing.T) {
	h := newRetiredHarness(t)
	h.pass(aDayLong)
	h.deploy("2.0.0")
	h.put(shop, oldKey, oldPin, true)
	h.pass(aDayLong)
	h.deploy("3.0.0")
	h.want(true)
	// Also when only later deployments are of the last day.
	h.pass(aDayLong)
	h.deploy("4.0.0")
	h.want(true)
}

// An observation that recovers a deployment writes a new finished_at. What was set before that, and
// after the retirement, is still newer than the retirement.
func TestASettingThatIsSetBeforeARecoveryIsKept(t *testing.T) {
	h := newRetiredHarness(t)
	h.pass(aDayLong)
	h.deploy("2.0.0")
	h.put(shop, oldKey, oldPin, true)
	h.row("2.0.0", "status = 'GONE'")
	h.e.Observer.ObserveOnce(h.ctx)
	mustContain(t, deref(h.live("2.0.0").Detail), "recovered by observation")
	h.pass(aDayLong)
	h.deploy("3.0.0")
	h.want(true)
}

// qits-release on 2026-12-27: it releases about 30 times a day, and the git host deletes the tag of a
// release after a day, so also of the version that served at the start of the last 24 hours and of the
// one that began the retirement.
func TestARetiredSettingIsDeletedAlthoughTheTagsOfEarlierReleasesAreGone(t *testing.T) {
	h := newRetiredHarness(t)
	h.pass(time.Hour)
	h.deploy("2.0.0")
	h.git.forget("1.0.0", specPath)
	for _, v := range []string{"2.1.0", "2.2.0", "2.3.0", "2.4.0", "2.5.0"} {
		h.pass(5 * time.Hour)
		h.spec(v, retires)
		h.deploy(v)
		if v != "2.5.0" {
			h.want(true)
		}
	}
	h.want(false)

	h = newRetiredHarness(t)
	h.pass(aDayLong)
	h.deploy("2.0.0")
	h.git.forget("1.0.0", specPath)
	h.git.forget("2.0.0", specPath)
	h.pass(aDayLong)
	h.deploy("3.0.0")
	h.want(false)
}

func TestAVersionOfTheLastDayWhoseTagIsGoneStillKeepsWhatItReads(t *testing.T) {
	h := newRetiredHarness(t)
	h.deploy("2.0.0")
	h.git.forget("1.0.0", specPath)
	h.git.forget("2.0.0", specPath)
	h.pass(retiredSettingKeepsFor - time.Hour)
	h.deploy("3.0.0")
	h.want(true)
	if strings.Contains(h.logs.String(), "is unknown") {
		t.Fatalf("it is known: %s", h.logs)
	}
}

func TestADeploymentWithoutACommitIsReadAtItsTag(t *testing.T) {
	h := newRetiredHarness(t)
	h.pass(aDayLong)
	h.deploy("2.0.0")
	h.row("1.0.0", "commit_sha = NULL")
	h.row("2.0.0", "commit_sha = NULL")
	h.pass(aDayLong)
	h.deploy("3.0.0")
	h.want(false)
}

// The version that was live when it was set again vanished, or was decommissioned, since.
func TestASettingThatIsSetAgainUnderAVersionThatCannotBePutBackIsKept(t *testing.T) {
	for name, ends := range map[string]func(h *retiredHarness){
		"vanished": func(h *retiredHarness) { h.row("2.0.0", "status = 'GONE'") },
		"decommissioned": func(h *retiredHarness) {
			// Between 2.0.0 and 3.0.0, once both are as old as they are when 4.0.0 is deployed.
			at := time.Now().UTC().Add(-3 * aDayLong / 2)
			if err := h.q.InsertDecommission(h.ctx, store.InsertDecommissionParams{ID: ids.New().String(), ApplicationName: shop,
				EnvironmentID: &h.env.ID, DecommissionedAt: at, Repositories: []byte("[]"), PurgeOutcome: "PURGED"}); err != nil {
				h.t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newRetiredHarness(t)
			h.pass(aDayLong)
			h.deploy("2.0.0")
			h.put(shop, oldKey, oldPin, true)
			ends(h)
			h.pass(aDayLong)
			h.deploy("3.0.0")
			h.pass(aDayLong)
			h.deploy("4.0.0")
			h.want(true)
			mustContain(t, h.logs.String(), `msg="a retired setting is kept, since it was set after its retirement began or may have been" application=qits-shop environment=dev key=OLD_PIN`)
		})
	}
}

// The deployments from before the oldest one on record are not known, so neither is whether they
// retired it already.
func TestASettingThatIsOlderThanEveryDeploymentOnRecordIsKeptWhenTheOldestRetiresIt(t *testing.T) {
	h := newRetiredHarness(t)
	h.pass(aDayLong)
	h.deploy("2.0.0")
	if _, err := h.pool.Exec(h.ctx, "DELETE FROM pd_deployment WHERE version = '1.0.0'"); err != nil {
		t.Fatal(err)
	}
	h.pass(aDayLong)
	h.deploy("3.0.0")
	h.want(true)
}

func TestAnUnreadableFileOfAnEarlierVersionKeepsEverySetting(t *testing.T) {
	for name, breaks := range map[string]func(h *retiredHarness){
		"no answer":  func(h *retiredHarness) { h.git.atCommit("sha-2.0.0", specPath, http.StatusBadGateway, "") },
		"no file":    func(h *retiredHarness) { h.git.atCommit("sha-2.0.0", specPath, http.StatusNotFound, "") },
		"not a spec": func(h *retiredHarness) { h.spec("2.0.0", "nonsense: 1\n") },
		"no commit and no tag": func(h *retiredHarness) {
			h.git.forget("2.0.0", specPath)
			h.row("2.0.0", "commit_sha = NULL")
		},
		"no answer, but for the version it was set at": func(h *retiredHarness) {
			h.git.atCommit("sha-1.0.0", specPath, http.StatusBadGateway, "")
		},
		"no version": func(h *retiredHarness) {
			h.row("2.0.0", "version = NULL")
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newRetiredHarness(t)
			h.pass(aDayLong)
			h.deploy("2.0.0")
			h.pass(aDayLong)
			breaks(h)
			h.deploy("3.0.0")
			h.want(true)
			if n := strings.Count(h.logs.String(), "whether the retired settings of an application can be deleted is unknown"); n != 1 {
				t.Fatalf("%d warnings: %s", n, h.logs)
			}
		})
	}
}

func TestNoEarlierFileIsReadWhenNothingRetiredIsStored(t *testing.T) {
	h := newRetiredHarness(t)
	if err := h.e.Settings.Delete(h.ctx, shop, "dev", oldKey); err != nil {
		t.Fatal(err)
	}
	h.deploy("2.0.0")
	reads := func() (n int) {
		for _, v := range []string{"1.0.0", "2.0.0"} {
			n += h.git.hitCount(v, specPath) + h.git.commitHits("sha-"+v, specPath)
		}
		return n
	}
	before := reads()
	h.deploy("3.0.0")
	if reads() != before {
		t.Fatal("an earlier file was read")
	}
}

// A deployment that a deployer before this one applied, such as the deployer's own.
func TestAnAdoptedDeploymentDeletesRetiredSettings(t *testing.T) {
	h := newRetiredHarness(t)
	h.pass(aDayLong)
	h.deploy("2.0.0")
	h.pass(aDayLong)
	h.seedRequest(reqSeed{app: shop, version: "3.0.0", repo: "repo-" + shop, settled: true})
	row := h.seedDeployment(depSeed{app: shop, status: "STARTING", version: "3.0.0", container: shopSvc})
	h.docker.Put(shopSvc, &fakeSvc{Image: "registry/x@sha256:1", DeploymentID: row.ID, Tasks: "Running"})
	h.e.SweepInFlight(h.ctx)
	d := h.live("3.0.0")
	if want := "[adopted at startup: dev-qits-shop is running this deployment]\n[deleted the stored settings that this release and those before it retire: OLD_PIN]"; deref(d.Detail) != want {
		t.Fatalf("detail %s; %s", deref(d.Detail), h.logs)
	}
	h.want(false)
}

func TestADeploymentRecoveredByObservationDeletesRetiredSettings(t *testing.T) {
	h := newRetiredHarness(t)
	h.pass(aDayLong)
	h.deploy("2.0.0")
	h.pass(aDayLong)
	h.seedRequest(reqSeed{app: shop, version: "3.0.0", repo: "repo-" + shop, settled: true})
	row := h.seedDeployment(depSeed{app: shop, status: "FAILED", version: "3.0.0", container: shopSvc, detail: "[no verdict]"})
	h.docker.Put(shopSvc, &fakeSvc{Image: "registry/x:3.0.0", DeploymentID: row.ID, Tasks: "Running"})
	h.e.Observer.ObserveOnce(h.ctx)
	d := deref(h.live("3.0.0").Detail)
	mustContain(t, d, "[recovered by observation")
	mustContain(t, d, "[no verdict]\n[deleted the stored settings")
	h.want(false)
}

// What was deployed before a decommission is no rollback target, so its file does not count.
func TestVersionsFromBeforeADecommissionDoNotCount(t *testing.T) {
	h := newRetiredHarness(t)
	now := time.Now().UTC()
	if err := h.q.InsertDecommission(h.ctx, store.InsertDecommissionParams{ID: ids.New().String(), ApplicationName: shop,
		EnvironmentID: &h.env.ID, DecommissionedAt: now, Repositories: []byte("[]"), PurgeOutcome: "PURGED"}); err != nil {
		t.Fatal(err)
	}
	h.deploy("2.0.0")
	h.want(true) // no version before it
	h.deploy("3.0.0")
	h.want(false)
}

// A variant is an application of its own with settings of its own, so each file speaks for its own.
func TestAVariantRetiresItsOwnSettingsOnly(t *testing.T) {
	h := newRetiredHarness(t)
	const blue = shop + "-blue"
	h.put(blue, oldKey, oldPin, true)
	for _, v := range []string{"1.1.0", "2.0.0", "3.0.0"} {
		h.spec(v, noneGone+"variants: blue\n")
		content := "routes: /blue\n"
		if v != "1.1.0" {
			content += "retired-settings: " + oldKey + "\n"
		}
		h.git.file(v, bluePath, content, "sha-"+v)
		h.deploy(v)
		h.pass(aDayLong)
		if stored := h.stored(blue, oldKey); stored != (v != "3.0.0") {
			t.Fatalf("after %s stored is %v: %s", v, stored, h.logs)
		}
	}
	h.want(true)
}

func TestARetiredSecretIsRedactedInTheFailureOfItsRelease(t *testing.T) {
	h := newRetiredHarness(t)
	h.docker.Outcome = func(string) (string, string) { return "rollback_completed", "update rolled back" }
	h.nodes.Set(func() {
		h.nodes.Failed = []nodescontrol.FailedTask{{ID: "t9", State: "failed", Error: sp("exit 1"), Log: sp("cannot log in with " + oldPin)}}
	})
	h.ship(shop, "2.0.0")
	d := h.deployments(shop)[0]
	mustContain(t, deref(d.Detail), "cannot log in with ***")
	if d.Status != "ROLLED_BACK" || strings.Contains(deref(d.Detail)+h.logs.String(), oldPin) {
		t.Fatalf("%s: %s\n%s", d.Status, deref(d.Detail), h.logs)
	}
}

func TestARestoredResolverIsHandedWhatOnlyTheFailedReleaseRetires(t *testing.T) {
	const dnsSpec = "routes: /dns\nexposure: private\n"
	for name, c := range map[string]struct {
		unreadable bool
		old        string
		handed     bool
	}{
		"it reads the setting":  {false, dnsSpec, true},
		"it retires it as well": {false, dnsSpec + "retired-settings: " + oldKey + "\n", false},
		"its file is unknown":   {true, dnsSpec, true},
	} {
		t.Run(name, func(t *testing.T) {
			h := &retiredHarness{harness: newHarness(t), logs: &bytes.Buffer{}}
			h.put(resolverApp, oldKey, oldPin, true)
			h.spec(vOld, c.old)
			h.spec(vNew, dnsSpec+"retired-settings: "+oldKey+"\n")
			h.ship(resolverApp, vOld)
			if c.unreadable {
				previous := h.deployments(resolverApp)[0]
				if _, err := h.pool.Exec(h.ctx, "DELETE FROM pd_prepared_spec WHERE deployment_id = $1", previous.ID); err != nil {
					t.Fatal(err)
				}
				h.git.forget(vOld, specPath)
			}
			h.docker.ResetCalls()
			h.neverHealthy(vNew)
			h.ship(resolverApp, vNew)
			applied := h.applied(resolverSvc)
			if c.unreadable { // nodes-control puts the version before back from its own copy
				if svc := h.docker.Service(resolverSvc); len(applied) != 1 || !strings.HasSuffix(svc.Image, ":"+vOld) || !slices.Contains(svc.Env, oldKey+"="+oldPin) {
					t.Fatalf("applied %v, runs %+v", applied, svc)
				}
				return
			}
			if len(applied) != 2 {
				t.Fatalf("applied %v", applied)
			}
			if slices.Contains(argsAfter(applied[0], "--env"), oldKey+"="+oldPin) {
				t.Fatal("the failed release is not handed it")
			}
			if got := slices.Contains(argsAfter(applied[1], "--env"), oldKey+"="+oldPin); got != c.handed {
				t.Fatalf("handed = %v, want %v: %v", got, c.handed, applied[1])
			}
		})
	}
}

func TestThePreviewOfAReleaseThatRetiresASettingRemovesIt(t *testing.T) {
	h := newRetiredHarness(t)
	h.e.Settings.Driver = h.e
	h.deploy("2.0.0")
	// The service still has the value, as it does when it was set by hand.
	svc := h.docker.Service(shopSvc)
	svc.Env = append(svc.Env, oldKey+"="+oldPin)
	got, err := h.e.Settings.Preview(h.ctx, shop, "dev", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Removed) != 1 || got.Removed[0].Key != oldKey || got.Removed[0].Value != nil || !got.Removed[0].Secret || len(got.Added) != 0 {
		t.Fatalf("preview %s", got.Text)
	}
}
