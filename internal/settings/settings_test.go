package settings

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

// Ported from PdSettingApiTest and SettingsDiffTest.

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

const secretValue = "s3cr3t-value-never-on-the-wire"

func openPool(t *testing.T) *db.Pool {
	t.Helper()
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := db.Migrate(ctx, pool, migrations.FS, db.MigrateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE pd_setting, pd_service_link, pd_service, pd_environment, pd_deployment, pd_resource CASCADE`); err != nil {
		t.Fatal(err)
	}
	return pool
}

func closedPool(t *testing.T) *db.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	pool.Close()
	return pool
}

func hideTable(t *testing.T, pool *db.Pool, table string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), fmt.Sprintf(`ALTER TABLE %s RENAME TO %s_hidden`, table, table)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), fmt.Sprintf(`ALTER TABLE %s_hidden RENAME TO %s`, table, table)); err != nil {
			t.Errorf("restore %s: %v", table, err)
		}
	})
}

func wantStatus(t *testing.T, err error, status int) {
	t.Helper()
	var he *domain.HTTPError
	if !errors.As(err, &he) || he.Status != status {
		t.Fatalf("want HTTP %d, got %v", status, err)
	}
}

func wantPlainError(t *testing.T, err error) {
	t.Helper()
	var he *domain.HTTPError
	if err == nil || errors.As(err, &he) {
		t.Fatalf("want a database error, got %v", err)
	}
}

func ptr[T any](v T) *T { return &v }

type hook struct{ calls []string }

func (h *hook) fn(app, env, key string) { h.calls = append(h.calls, app+"/"+env+"/"+key) }

func put(t *testing.T, s *Service, app, env, key, value string, secret bool) SettingDTO {
	t.Helper()
	dto, err := s.Put(context.Background(), app, env, key, &PutSettingRequest{Value: &value, Secret: &secret}, ptr("tester"))
	if err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
	return dto
}

func TestAPlainSettingRoundTripsAndNamesWhoWroteIt(t *testing.T) {
	h := &hook{}
	s := &Service{Pool: openPool(t), OnEgressSecret: h.fn}
	dto := put(t, s, "set-app", "set-dev", "FEATURE_FLAG", "on", false)
	if dto.Application != "set-app" || dto.Environment != "set-dev" || dto.Key != "FEATURE_FLAG" || *dto.Value != "on" ||
		dto.Secret || *dto.UpdatedBy != "tester" || dto.UpdatedAt.Location() != time.UTC {
		t.Fatalf("dto = %+v", dto)
	}
	list, err := s.List(context.Background(), "set-app", "set-dev")
	if err != nil || len(list) != 1 || *list[0].Value != "on" {
		t.Fatalf("list = %+v %v", list, err)
	}
	if !reflect.DeepEqual(h.calls, []string{"set-app/set-dev/FEATURE_FLAG"}) {
		t.Fatalf("a new setting fires the hook: %v", h.calls)
	}
}

func TestAnUpsertReplacesTheValueInPlaceAndAnUnchangedPutStaysQuiet(t *testing.T) {
	h := &hook{}
	s := &Service{Pool: openPool(t), OnEgressSecret: h.fn}
	put(t, s, "set-app", "set-dev", "FEATURE", "one", false)
	put(t, s, "set-app", "set-dev", "FEATURE", "two", false)
	put(t, s, "set-app", "set-dev", "FEATURE", "two", false)
	put(t, s, "set-app", "set-dev", "FEATURE", "two", true)
	list, _ := s.List(context.Background(), "", "")
	if len(list) != 1 || !list[0].Secret {
		t.Fatalf("one row, replaced in place: %+v", list)
	}
	if len(h.calls) != 3 {
		t.Fatalf("the hook fires on create, a value change and a secrecy change, not on a no-op put: %v", h.calls)
	}
}

func TestASecretIsMaskedOnThePutAnswerAndOnTheListing(t *testing.T) {
	s := &Service{Pool: openPool(t)}
	dto := put(t, s, "set-app", "set-dev", "SIGNING_KEY", secretValue, true)
	if dto.Value != nil || !dto.Secret {
		t.Fatalf("put answer = %+v", dto)
	}
	list, _ := s.List(context.Background(), "set-app", "")
	raw, _ := json.Marshal(list)
	if strings.Contains(string(raw), secretValue) || !strings.Contains(string(raw), `"value":null`) {
		t.Fatalf("listing = %s", raw)
	}
}

func TestListFilters(t *testing.T) {
	s := &Service{Pool: openPool(t)}
	put(t, s, "app-a", "dev", "K", "1", false)
	put(t, s, "app-a", "live", "K", "2", false)
	put(t, s, "app-b", "dev", "K", "3", false)
	ctx := context.Background()
	for _, c := range []struct {
		app, env string
		want     int
	}{{"", "", 3}, {"app-a", "", 2}, {"", "dev", 2}, {" app-b ", " dev ", 1}, {"app-c", "", 0}} {
		got, err := s.List(ctx, c.app, c.env)
		if err != nil || len(got) != c.want {
			t.Fatalf("List(%q,%q) = %d %v, want %d", c.app, c.env, len(got), err, c.want)
		}
	}
	_, err := s.List(ctx, "Bad_App", "")
	wantStatus(t, err, http.StatusBadRequest)
	_, err = s.List(ctx, "", "Bad_Env")
	wantStatus(t, err, http.StatusBadRequest)
}

func TestPutRefusals(t *testing.T) {
	s := &Service{Pool: openPool(t)}
	ctx := context.Background()
	v := "x"
	cases := map[string]struct {
		app, env, key string
		req           *PutSettingRequest
	}{
		"a key that is not an environment variable name": {"set-app", "set-dev", "not-a-var", &PutSettingRequest{Value: &v}},
		"the trust anchors are the deployer's own":       {"set-app", "set-dev", "QITS_TRUST_ANCHORS", &PutSettingRequest{Value: &v}},
		"a missing value":   {"set-app", "set-dev", "FEATURE", &PutSettingRequest{}},
		"no body":           {"set-app", "set-dev", "FEATURE", nil},
		"a bad application": {"Bad App", "set-dev", "FEATURE", &PutSettingRequest{Value: &v}},
		"a bad environment": {"set-app", "Bad Env", "FEATURE", &PutSettingRequest{Value: &v}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := s.Put(ctx, c.app, c.env, c.key, c.req, nil)
			wantStatus(t, err, http.StatusBadRequest)
		})
	}
	if list, _ := s.List(ctx, "", ""); len(list) != 0 {
		t.Fatalf("nothing was stored: %+v", list)
	}
}

func TestADeleteRemovesTheRowAndASecondDeleteIs404(t *testing.T) {
	h := &hook{}
	s := &Service{Pool: openPool(t), OnEgressSecret: h.fn}
	ctx := context.Background()
	put(t, s, "set-app", "set-dev", "DOOMED", "x", false)
	if err := s.Delete(ctx, "set-app", "set-dev", "DOOMED"); err != nil {
		t.Fatal(err)
	}
	err := s.Delete(ctx, "set-app", "set-dev", "DOOMED")
	wantStatus(t, err, http.StatusNotFound)
	if err.Error() != "no setting DOOMED for set-app in set-dev" {
		t.Fatalf("message = %q", err)
	}
	if len(h.calls) != 2 {
		t.Fatalf("put and delete each fire the hook once, the 404 does not: %v", h.calls)
	}
	// Without a hook a delete still works.
	s.OnEgressSecret = nil
	put(t, s, "set-app", "set-dev", "DOOMED", "x", false)
	if err := s.Delete(ctx, "set-app", "set-dev", "DOOMED"); err != nil {
		t.Fatal(err)
	}
	wantStatus(t, s.Delete(ctx, "Bad App", "set-dev", "K"), http.StatusBadRequest)
	wantStatus(t, s.Delete(ctx, "set-app", "Bad Env", "K"), http.StatusBadRequest)
	// The trust anchors key may be deleted (only writing it is refused), a malformed key may not.
	wantStatus(t, s.Delete(ctx, "set-app", "set-dev", "QITS_TRUST_ANCHORS"), http.StatusNotFound)
	wantStatus(t, s.Delete(ctx, "set-app", "set-dev", "bad-key"), http.StatusBadRequest)
}

func TestToDTOMasking(t *testing.T) {
	plain := toDTO(store.PdSetting{ApplicationName: "a", EnvironmentName: "e", SettingKey: "K", Value: "v"})
	if plain.Value == nil || *plain.Value != "v" {
		t.Fatalf("plain = %+v", plain)
	}
	secret := toDTO(store.PdSetting{SettingKey: "K", Value: "v", Secret: true})
	if secret.Value != nil || !secret.Secret {
		t.Fatalf("secret = %+v", secret)
	}
}

// --- the preview ---------------------------------------------------------------------------------

type fakePreview struct {
	staged map[string][]string // by app
	live   map[string][]string // by service name
	err    error
	calls  []string
	asked  string   // the service
	sealed []string // secret names that do not look like one
	silent bool     // nothing is compared
	// retired are the settings that the version of every place retires.
	retired []string
}

// LiveEnvironment keeps the values of what looks secret for itself, as nodes-control does.
func (f *fakePreview) LiveEnvironment(_ context.Context, serviceName string) (env map[string]string, secrets []string) {
	f.calls = append(f.calls, "live:"+serviceName)
	f.asked = serviceName
	env = parseEnvPairs(f.live[serviceName])
	for k := range env {
		if domain.LooksSecret(k) || slices.Contains(f.sealed, k) {
			secrets = append(secrets, k)
			delete(env, k)
		}
	}
	return env, secrets
}

func (f *fakePreview) ChangedSecrets(_ context.Context, app string, _ store.PdEnvironment, _ *store.PdDeployment) (map[string]bool, error) {
	if f.silent {
		return nil, errors.New("nodes-control does not answer")
	}
	next, live, changed := parseEnvPairs(f.staged[app]), parseEnvPairs(f.live[f.asked]), map[string]bool{}
	for k, v := range live { // a setting is not staged here: its value is another one
		changed[k] = next[k] != v
	}
	return changed, nil
}

func (f *fakePreview) StagedEnvironment(_ context.Context, app string, tier store.PdEnvironment, dep *store.PdDeployment) (env, retired []string, err error) {
	call := "staged:" + app + ":" + tier.Name
	if dep != nil {
		call += ":" + domain.ImageTag(dep.Version, dep.CommitSha)
	}
	f.calls = append(f.calls, call)
	return f.staged[app], f.retired, f.err
}

// registerPlace creates the environment and the service, as PUT /environments and
// PUT /services would, and returns the environment id.
func registerPlace(t *testing.T, pool *db.Pool, env, app string) string {
	t.Helper()
	ctx := context.Background()
	q := store.New(pool)
	envID := ids.New().String()
	if _, err := q.InsertEnvironment(ctx, store.InsertEnvironmentParams{ID: envID, Name: env, Network: "qits-env-" + env, CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.InsertService(ctx, store.InsertServiceParams{ID: ids.New().String(), Name: app, CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	return envID
}

const compared = "\nThe values of secrets were compared at nodes-control, without being shown."

func scriptPreviewPlace(t *testing.T, env, app string) (*Service, *fakePreview, string) {
	t.Helper()
	pool := openPool(t)
	envID := registerPlace(t, pool, env, app)
	f := &fakePreview{
		staged: map[string][]string{app: {"QITS_APPLICATION=" + app, "QITS_RESOURCE_DB_PASSWORD=fresh"}},
		live: map[string][]string{domain.WireAlias(env, app): {
			"QITS_APPLICATION=" + app,
			"QITS_RESOURCE_DB_PASSWORD=stale",
			"QITS_RESOURCE_CERTIFICATE_SERIAL=0a1b",
			"FROM_EXTRAS=extras",
			"OVERRIDDEN=extras-value",
			"HAND_ADDED=by-an-operator",
			"SIGNING_KEY=old",
		}},
	}
	s := &Service{Pool: pool, Driver: f}
	put(t, s, app, env, "OVERRIDDEN", "setting-value", false)
	put(t, s, app, env, "SIGNING_KEY", secretValue, true)
	put(t, s, app, env, "NEW_SETTING", "new", false)
	return s, f, envID
}

func keys[T any](entries []T, key func(T) string) []string {
	out := []string{}
	for _, e := range entries {
		out = append(out, key(e))
	}
	return out
}

func entryKey(e PreviewEntryDTO) string   { return e.Key }
func changeKey(c PreviewChangeDTO) string { return c.Key }

func TestTheDefaultPreviewIsTheDeployersOwnVariablesWithTheSettingsOverlaid(t *testing.T) {
	s, f, _ := scriptPreviewPlace(t, "set-preview", "set-preview-app")
	for _, extras := range []string{"", "include", "exclude"} {
		got, err := s.Preview(context.Background(), "set-preview-app", "set-preview", extras)
		if err != nil {
			t.Fatal(err)
		}
		if got.Application != "set-preview-app" || got.Environment != "set-preview" || got.ExtrasIncluded || got.Unchanged != 1 {
			t.Fatalf("%q: header = %+v", extras, got)
		}
		if k := keys(got.Added, entryKey); !reflect.DeepEqual(k, []string{"NEW_SETTING"}) {
			t.Fatalf("added = %v", k)
		}
		if k := keys(got.Removed, entryKey); !reflect.DeepEqual(k, []string{"FROM_EXTRAS", "HAND_ADDED"}) || *got.Removed[1].Value != "by-an-operator" {
			t.Fatalf("removed = %+v", got.Removed)
		}
		if k := keys(got.Changed, changeKey); !reflect.DeepEqual(k, []string{"OVERRIDDEN", "QITS_RESOURCE_DB_PASSWORD", "SIGNING_KEY"}) {
			t.Fatalf("changed = %v", k)
		}
		c := got.Changed
		if *c[0].From != "extras-value" || *c[0].To != "setting-value" || c[0].Secret {
			t.Fatalf("changed[0] = %+v", c[0])
		}
		for _, sc := range c[1:] {
			if sc.From != nil || sc.To != nil || !sc.Secret {
				t.Fatalf("a secret is masked on both sides: %+v", sc)
			}
		}
		if len(got.Kept) != 1 || got.Kept[0].Key != "QITS_RESOURCE_CERTIFICATE_SERIAL" || *got.Kept[0].Value != "0a1b" {
			t.Fatalf("kept = %+v", got.Kept)
		}
		text := "+ NEW_SETTING=new\n- FROM_EXTRAS=extras\n- HAND_ADDED=by-an-operator\n~ OVERRIDDEN extras-value -> setting-value\n" +
			"~ QITS_RESOURCE_DB_PASSWORD ******** -> ********\n~ SIGNING_KEY ******** -> ********\n"
		if extras == "include" {
			text += "= QITS_RESOURCE_CERTIFICATE_SERIAL=0a1b\n"
		}
		if got.Text != text+"1 unchanged."+compared {
			t.Fatalf("text of %q = %q", extras, got.Text)
		}
		raw, _ := json.Marshal(got)
		for _, leak := range []string{secretValue, "stale", "fresh"} {
			if strings.Contains(string(raw), leak) {
				t.Fatalf("%q leaked: %s", leak, raw)
			}
		}
	}
	if f.calls[0] != "staged:set-preview-app:set-preview" || f.calls[1] != "live:set-preview-set-preview-app" {
		t.Fatalf("with no deployment yet the wire alias is asked: %v", f.calls)
	}
}

func TestPreviewAsksTheNewestDeploymentsContainerAndVersion(t *testing.T) {
	s, f, envID := scriptPreviewPlace(t, "set-deployed", "set-deployed-app")
	ctx := context.Background()
	q := store.New(s.Pool)
	if _, err := q.InsertDeployment(ctx, store.InsertDeploymentParams{
		ID: ids.New().String(), ApplicationName: "set-deployed-app", EnvironmentID: &envID, Status: "ACTIVE",
		Version: ptr("2026.1220.100000"), ContainerName: ptr("custom-container"), CreatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	f.live["custom-container"] = []string{"QITS_APPLICATION=set-deployed-app"}
	if _, err := s.Preview(ctx, "set-deployed-app", "set-deployed", ""); err != nil {
		t.Fatal(err)
	}
	if f.calls[0] != "staged:set-deployed-app:set-deployed:2026.1220.100000" || f.calls[1] != "live:custom-container" {
		t.Fatalf("calls = %v", f.calls)
	}
	// A deployment with a blank container name falls back to the wire alias; the place is known
	// through the deployment even once the service row is gone.
	if _, err := q.InsertDeployment(ctx, store.InsertDeploymentParams{
		ID: ids.New().String(), ApplicationName: "set-deployed-app", EnvironmentID: &envID, Status: "ACTIVE",
		CommitSha: ptr("abc"), ContainerName: ptr(" "), CreatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool.Exec(ctx, `DELETE FROM pd_service`); err != nil {
		t.Fatal(err)
	}
	f.calls = nil
	if _, err := s.Preview(ctx, "set-deployed-app", "set-deployed", ""); err != nil {
		t.Fatal(err)
	}
	if f.calls[0] != "staged:set-deployed-app:set-deployed:abc" || f.calls[1] != "live:set-deployed-set-deployed-app" {
		t.Fatalf("calls = %v", f.calls)
	}
	f.err = domain.Conflict("unknown")
	_, err := s.Preview(ctx, "set-deployed-app", "set-deployed", "")
	wantStatus(t, err, http.StatusConflict)
}

func TestAServiceThatIsNotRunningMakesEverythingAdded(t *testing.T) {
	pool := openPool(t)
	registerPlace(t, pool, "set-cold", "set-cold-app")
	f := &fakePreview{staged: map[string][]string{"set-cold-app": {"QITS_APPLICATION=set-cold-app", "A=1"}}}
	s := &Service{Pool: pool, Driver: f}
	got, err := s.Preview(context.Background(), "set-cold-app", "set-cold", "")
	if err != nil {
		t.Fatal(err)
	}
	if k := keys(got.Added, entryKey); !reflect.DeepEqual(k, []string{"A", "QITS_APPLICATION"}) ||
		len(got.Removed) != 0 || len(got.Changed) != 0 || len(got.Kept) != 0 || got.Unchanged != 0 {
		t.Fatalf("got %+v", got)
	}
}

func TestPreviewWithoutADriverIsTheSettingsAlone(t *testing.T) {
	pool := openPool(t)
	registerPlace(t, pool, "set-nodriver", "set-nodriver-app")
	s := &Service{Pool: pool}
	put(t, s, "set-nodriver-app", "set-nodriver", "ONLY", "1", false)
	got, err := s.Preview(context.Background(), "set-nodriver-app", "set-nodriver", "")
	if err != nil || len(got.Added) != 1 || got.Added[0].Key != "ONLY" {
		t.Fatalf("got %+v %v", got, err)
	}
}

func TestPreviewRefusals(t *testing.T) {
	pool := openPool(t)
	registerPlace(t, pool, "set-known", "set-known-app")
	if _, err := pool.Exec(context.Background(), `INSERT INTO pd_environment (id, name, network, created_at) VALUES ('e2', 'set-empty', 'n', now())`); err != nil {
		t.Fatal(err)
	}
	s := &Service{Pool: pool}
	ctx := context.Background()
	_, err := s.Preview(ctx, "set-known-app", "set-known", "sometimes")
	wantStatus(t, err, http.StatusBadRequest)
	if err.Error() != "extras is 'include' or 'exclude', not 'sometimes'" {
		t.Fatalf("message = %q", err)
	}
	_, err = s.Preview(ctx, "Bad App", "set-known", "")
	wantStatus(t, err, http.StatusBadRequest)
	_, err = s.Preview(ctx, "set-known-app", "Bad Env", "")
	wantStatus(t, err, http.StatusBadRequest)
	_, err = s.Preview(ctx, "set-known-app", "set-unknown", "")
	wantStatus(t, err, http.StatusNotFound)
	_, err = s.Preview(ctx, "set-unknown-app", "set-empty", "")
	wantStatus(t, err, http.StatusNotFound)
	if err.Error() != "the deployer knows no application set-unknown-app in set-empty" {
		t.Fatalf("message = %q", err)
	}
}

// --- the diff, as SettingsDiffTest drove it ---------------------------------------------------------

// diffOf runs Preview against a scripted driver: next are the staged pairs, running the live
// ones, and secret the settings flagged secret (written as settings with the staged value).
func diffOf(t *testing.T, next, running map[string]string, secret ...string) PreviewDTO {
	t.Helper()
	pool := openPool(t)
	registerPlace(t, pool, "dev", "app")
	f := &fakePreview{staged: map[string][]string{}, live: map[string][]string{}}
	for k, v := range next {
		f.staged["app"] = append(f.staged["app"], k+"="+v)
	}
	for k, v := range running {
		f.live["dev-app"] = append(f.live["dev-app"], k+"="+v)
	}
	s := &Service{Pool: pool, Driver: f}
	for _, k := range secret {
		put(t, s, "app", "dev", k, next[k], true)
	}
	got, err := s.Preview(context.Background(), "app", "dev", "")
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestALiveKeyTheUpdateKeepsIsKeptNotRemoved(t *testing.T) {
	got := diffOf(t,
		map[string]string{"QITS_APPLICATION": "app"},
		map[string]string{"QITS_APPLICATION": "app", "QITS_ENVIRONMENT": "dev", "QITS_RESOURCE_CERTIFICATE_SERIAL": "0a", "FROM_EXTRAS": "x"})
	if !reflect.DeepEqual(got.Removed, []PreviewEntryDTO{{Key: "FROM_EXTRAS", Value: ptr("x")}}) {
		t.Fatalf("removed = %+v", got.Removed)
	}
	want := []PreviewEntryDTO{{Key: "QITS_ENVIRONMENT", Value: ptr("dev")}, {Key: "QITS_RESOURCE_CERTIFICATE_SERIAL", Value: ptr("0a")}}
	if !reflect.DeepEqual(got.Kept, want) || got.Unchanged != 1 {
		t.Fatalf("kept = %+v unchanged = %d", got.Kept, got.Unchanged)
	}
}

func TestAResourceKeyTheClaimsNoLongerStateIsRemoved(t *testing.T) {
	got := diffOf(t,
		map[string]string{"QITS_APPLICATION": "app"},
		map[string]string{"QITS_APPLICATION": "app", "QITS_RESOURCE_DB_URL": "jdbc:postgresql://h/db", "QITS_RESOURCE_IDP_CLIENT_SECRET": "s", "QITS_RESOURCE_IDP_URL": "u"})
	want := []PreviewEntryDTO{
		{Key: "QITS_RESOURCE_DB_URL", Value: ptr("jdbc:postgresql://h/db")},
		{Key: "QITS_RESOURCE_IDP_CLIENT_SECRET", Secret: true},
		{Key: "QITS_RESOURCE_IDP_URL", Value: ptr("u")},
	}
	if !reflect.DeepEqual(got.Removed, want) || len(got.Kept) != 0 {
		t.Fatalf("removed = %+v kept = %+v", got.Removed, got.Kept)
	}
}

func TestAKeptKeyTheNextDeploymentStatesIsComparedNormally(t *testing.T) {
	got := diffOf(t, map[string]string{"QITS_RESOURCE_DB_URL": "new"}, map[string]string{"QITS_RESOURCE_DB_URL": "old"})
	if len(got.Kept) != 0 || !reflect.DeepEqual(got.Changed, []PreviewChangeDTO{{Key: "QITS_RESOURCE_DB_URL", From: ptr("old"), To: ptr("new")}}) {
		t.Fatalf("got %+v", got)
	}
}

func TestAddedRemovedChangedAndUnchangedAreSortedByKey(t *testing.T) {
	got := diffOf(t,
		map[string]string{"B_NEW": "1", "A_NEW": "2", "SAME": "x", "MOVED": "new"},
		map[string]string{"SAME": "x", "MOVED": "old", "GONE": "bye"})
	if !reflect.DeepEqual(got.Added, []PreviewEntryDTO{{Key: "A_NEW", Value: ptr("2")}, {Key: "B_NEW", Value: ptr("1")}}) ||
		!reflect.DeepEqual(got.Removed, []PreviewEntryDTO{{Key: "GONE", Value: ptr("bye")}}) ||
		!reflect.DeepEqual(got.Changed, []PreviewChangeDTO{{Key: "MOVED", From: ptr("old"), To: ptr("new")}}) ||
		got.Unchanged != 1 {
		t.Fatalf("got %+v", got)
	}
}

func TestASecretSettingIsMaskedOnBothSidesAndStillCountsAsAChange(t *testing.T) {
	got := diffOf(t,
		map[string]string{"PLAIN_NAME": "new-value", "ADDED_SECRET_SETTING_X": "s"},
		map[string]string{"PLAIN_NAME": "old-value"},
		"PLAIN_NAME", "ADDED_SECRET_SETTING_X")
	if !reflect.DeepEqual(got.Changed, []PreviewChangeDTO{{Key: "PLAIN_NAME", Secret: true}}) ||
		!reflect.DeepEqual(got.Added, []PreviewEntryDTO{{Key: "ADDED_SECRET_SETTING_X", Secret: true}}) {
		t.Fatalf("got %+v", got)
	}
}

func TestAKeyThatLooksSecretIsMaskedEvenWithoutASetting(t *testing.T) {
	got := diffOf(t,
		map[string]string{"QITS_RESOURCE_DB_PASSWORD": "p2", "API_TOKEN": "t", "QITS_PLATFORM_DEPLOYMENTS_REGISTRY_AUTH": "true"},
		map[string]string{"QITS_RESOURCE_DB_PASSWORD": "p1", "OLD_CREDENTIAL_FILE": "c"})
	if !reflect.DeepEqual(got.Changed, []PreviewChangeDTO{{Key: "QITS_RESOURCE_DB_PASSWORD", Secret: true}}) ||
		!reflect.DeepEqual(got.Added, []PreviewEntryDTO{{Key: "API_TOKEN", Secret: true}, {Key: "QITS_PLATFORM_DEPLOYMENTS_REGISTRY_AUTH", Secret: true}}) ||
		!reflect.DeepEqual(got.Removed, []PreviewEntryDTO{{Key: "OLD_CREDENTIAL_FILE", Secret: true}}) {
		t.Fatalf("got %+v", got)
	}
}

func TestASettingTheVersionRetiresIsRemovedAndNotStated(t *testing.T) {
	pool := openPool(t)
	registerPlace(t, pool, "set-retired", "set-retired-app")
	s := &Service{Pool: pool, Driver: &fakePreview{
		sealed:  []string{"SEALED"},
		live:    map[string][]string{"set-retired-set-retired-app": {"OLD=running", "SEALED=" + secretValue}},
		retired: []string{"OLD", "SEALED", "NOT_RUNNING"},
	}}
	put(t, s, "set-retired-app", "set-retired", "OLD", "stored", false)
	put(t, s, "set-retired-app", "set-retired", "SEALED", secretValue, true)
	put(t, s, "set-retired-app", "set-retired", "NOT_RUNNING", "x", false)
	got, err := s.Preview(context.Background(), "set-retired-app", "set-retired", "")
	if err != nil {
		t.Fatal(err)
	}
	if got.Text != "- OLD=running\n- SEALED=********\n0 unchanged."+compared {
		t.Fatalf("text = %q", got.Text)
	}
	if len(got.Removed) != 2 || !got.Removed[1].Secret || got.Removed[1].Value != nil {
		t.Fatalf("removed = %+v", got.Removed)
	}
}

func TestARetiredSettingIsDeletedOnlyWhileItIsTheOneThatWasLookedAt(t *testing.T) {
	pool := openPool(t)
	var told []string
	s := &Service{Pool: pool, OnEgressSecret: func(app, env, key string) { told = append(told, app+" "+env+" "+key) }}
	ctx := context.Background()
	put(t, s, "set-gone-app", "set-gone", "K", "v", false)
	looked, err := store.New(pool).GetSetting(ctx, store.GetSettingParams{ApplicationName: "set-gone-app", EnvironmentName: "set-gone", SettingKey: "K"})
	if err != nil {
		t.Fatal(err)
	}
	put(t, s, "set-gone-app", "set-gone", "K", "v", false) // the same value, set again meanwhile
	told = nil
	if ok, err := s.DeleteRetired(ctx, "set-gone-app", "set-gone", "K", looked.UpdatedAt); ok || err != nil || told != nil {
		t.Fatalf("deleted %v %v, told %v", ok, err, told)
	}
	now, err := store.New(pool).GetSetting(ctx, store.GetSettingParams{ApplicationName: "set-gone-app", EnvironmentName: "set-gone", SettingKey: "K"})
	if err != nil {
		t.Fatal("the value set again is kept")
	}
	if ok, err := s.DeleteRetired(ctx, "set-gone-app", "set-gone", "K", now.UpdatedAt); !ok || err != nil || !reflect.DeepEqual(told, []string{"set-gone-app set-gone K"}) {
		t.Fatalf("deleted %v %v, told %v", ok, err, told)
	}
}

func TestAnEqualSecretIsUnchangedAndNeverListed(t *testing.T) {
	got := diffOf(t, map[string]string{"X_SECRET": "same"}, map[string]string{"X_SECRET": "same"})
	if got.Unchanged != 1 || len(got.Changed) != 0 {
		t.Fatalf("got %+v", got)
	}
}

func TestParseLetsTheLastEntryOfAKeyWinAsTheArgvDoes(t *testing.T) {
	got := parseEnvPairs([]string{"A=1", "B=x=y", "A=2", "EMPTY=", "BARE", "=junk", ""})
	want := map[string]string{"A": "2", "B": "x=y", "EMPTY": "", "BARE": ""}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("parsed = %v, want %v", got, want)
	}
}

func TestSettingsDatabaseErrorsSurface(t *testing.T) {
	ctx := context.Background()
	s := &Service{Pool: closedPool(t)}
	_, err := s.List(ctx, "", "")
	wantPlainError(t, err)
	_, err = s.Put(ctx, "app", "dev", "K", &PutSettingRequest{Value: ptr("v")}, nil)
	wantPlainError(t, err)
	wantPlainError(t, s.Delete(ctx, "app", "dev", "K"))
	_, err = s.Preview(ctx, "app", "dev", "")
	wantPlainError(t, err)

	for _, table := range []string{"pd_deployment", "pd_service", "pd_setting"} {
		t.Run("preview without "+table, func(t *testing.T) {
			pool := openPool(t)
			registerPlace(t, pool, "dev", "app")
			hideTable(t, pool, table)
			_, err := (&Service{Pool: pool}).Preview(ctx, "app", "dev", "")
			wantPlainError(t, err)
		})
	}
}

func TestPutWriteFailureSurfaces(t *testing.T) {
	pool := openPool(t)
	ctx := context.Background()
	for _, stmt := range []string{
		`CREATE OR REPLACE FUNCTION test_fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected failure'; END $$`,
		`CREATE TRIGGER test_fail_setting BEFORE INSERT OR UPDATE ON pd_setting FOR EACH ROW EXECUTE FUNCTION test_fail()`,
	} {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DROP TRIGGER IF EXISTS test_fail_setting ON pd_setting`)
	})
	_, err := (&Service{Pool: pool}).Put(ctx, "app", "dev", "K", &PutSettingRequest{Value: ptr("v")}, nil)
	wantPlainError(t, err)
}

// A secret whose live value nobody compared is neither changed nor unchanged.
func TestASecretThatWasNotComparedIsNotKnown(t *testing.T) {
	s, f, _ := scriptPreviewPlace(t, "set-silent", "set-silent-app")
	f.silent = true
	got, err := s.Preview(context.Background(), "set-silent-app", "set-silent", "")
	if err != nil {
		t.Fatal(err)
	}
	if k := keys(got.Changed, changeKey); !reflect.DeepEqual(k, []string{"OVERRIDDEN"}) || got.Unchanged != 1 {
		t.Fatalf("changed %v, unchanged %d", k, got.Unchanged)
	}
	if want := "\nNot known whether they change, since nodes-control did not compare them: QITS_RESOURCE_DB_PASSWORD, SIGNING_KEY."; !strings.HasSuffix(got.Text, want) {
		t.Fatalf("text %q", got.Text)
	}
}
