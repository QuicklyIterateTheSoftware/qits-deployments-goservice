package peers

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-integrations-golib/toggles"
)

func TestTargetReadsARequestOfAnyRepository(t *testing.T) {
	host := newStub(t, reply(http.StatusOK, `{"request":{"id":"1","qualifiedId":"qits-ci-rr-12","state":"OBSOLETE","detail":"why",`+
		`"projectSlug":"qits","repoName":"qits-ci-service","sources":[{"name":"main"},{"name":"ticket/qits-1"}],"supersededByQualifiedId":"qits-ci-rr-14"}}`))
	c := &ReleaseClient{BaseURL: host.URL() + "/release/api", Tokens: goodTokens}
	got, known, err := c.Target(context.Background(), "QITS-ci-rr-12")
	want := ReleaseTarget{QualifiedID: "qits-ci-rr-12", State: "OBSOLETE", Detail: "why", SupersededBy: "qits-ci-rr-14",
		Branches: []string{"main", "ticket/qits-1"}, ProjectSlug: "qits", RepoName: "qits-ci-service"}
	if err != nil || !known || !reflect.DeepEqual(got, want) {
		t.Fatalf("target %+v, %v, %v", got, known, err)
	}
	req := host.only(t)
	requireBearer(t, req)
	if req.Method != http.MethodGet || req.RawPath != "/release/api/repositories/-/release-requests/QITS-ci-rr-12" {
		t.Fatalf("request = %+v", req)
	}
	// An old or running request has nulls.
	host.answer(reply(http.StatusOK, `{"request":{"qualifiedId":"x-rr-1","state":"READY","detail":null,"projectSlug":null,"repoName":null,"sources":[]}}`))
	if got, known, err = c.Target(context.Background(), "x-rr-1"); err != nil || !known || !reflect.DeepEqual(got, ReleaseTarget{QualifiedID: "x-rr-1", State: "READY"}) {
		t.Fatalf("target %+v, %v, %v", got, known, err)
	}
}

// Only qits-release's own refusal says that a request is unknown.
func TestTargetIsUnknownOnlyByItsCode(t *testing.T) {
	ctx := context.Background()
	host := newStub(t, reply(http.StatusNotFound, `{"message":"No release request x-rr-1.","code":"NO_SUCH_RELEASE_REQUEST"}`))
	c := &ReleaseClient{BaseURL: host.URL(), Tokens: goodTokens}
	if got, known, err := c.Target(ctx, "x-rr-1"); err != nil || known || got.QualifiedID != "" {
		t.Fatalf("unknown: %+v, %v, %v", got, known, err)
	}
	for name, answer := range map[string]http.HandlerFunc{
		"a proxy's 404":      reply(http.StatusNotFound, "404 page not found"),
		"another code":       reply(http.StatusNotFound, `{"code":"NO_SUCH_REPOSITORY"}`),
		"the code of no 404": reply(http.StatusBadGateway, `{"code":"NO_SUCH_RELEASE_REQUEST"}`),
		"a refusal":          reply(http.StatusForbidden, ""),
		"no JSON":            reply(http.StatusOK, "<html>"),
		"no request":         reply(http.StatusOK, `{}`),
		"no state":           reply(http.StatusOK, `{"request":{"qualifiedId":"x-rr-1"}}`),
	} {
		host.answer(answer)
		if _, known, err := c.Target(ctx, "x-rr-1"); err == nil || known {
			t.Errorf("%s: known %v, %v", name, known, err)
		}
	}
	if _, _, err := (&ReleaseClient{BaseURL: host.URL()}).Target(ctx, "x-rr-1"); err == nil {
		t.Error("no token")
	}
}

func TestEachReadOfAToggleIsAChainOfItsOwnForNobody(t *testing.T) {
	host := newStub(t, reply(http.StatusOK, "true"))
	client, err := toggles.New(toggles.Options{URL: host.URL(), Tokens: goodTokens, HTTP: httpx.NewClient(nil), CacheFor: -1, AllowedHosts: []string{host.URL()}})
	if err != nil {
		t.Fatal(err)
	}
	c := &Toggles{Client: client}
	callers := strings.Repeat("a", 32)
	ctx, cancel := context.WithCancel(httpx.With(context.Background(), httpx.Incoming{OnBehalfOf: "alice", OriginTraceID: callers}))
	for range 3 {
		if v, err := c.Value(ctx, "new-ui"); err != nil || !v {
			t.Fatalf("value %v, %v", v, err)
		}
	}
	seen := map[string]bool{callers: true}
	for _, r := range host.requests() {
		origin := r.Header.Get(httpx.HeaderOrigin)
		if seen[origin] || len(origin) != 32 || r.Header.Get(httpx.HeaderOnBehalfOf) != "" || r.RawPath != "/toggles/api/toggle/new-ui/boolean" {
			t.Fatalf("read %+v", r)
		}
		seen[origin] = true
	}
	if len(seen) != 4 {
		t.Fatal("no answer is kept")
	}
	host.answer(reply(http.StatusBadRequest, ""))
	if _, err := c.Value(ctx, "new-ui"); !errors.Is(err, ErrUndeclaredToggle) {
		t.Fatal(err)
	}
	host.answer(reply(http.StatusNotFound, ""))
	if _, err := c.Value(ctx, "new-ui"); err == nil || errors.Is(err, ErrUndeclaredToggle) {
		t.Fatal(err)
	}
	cancel()
	if _, err := c.Value(ctx, "new-ui"); !errors.Is(err, context.Canceled) {
		t.Fatalf("the caller's end is the read's: %v", err)
	}
}
