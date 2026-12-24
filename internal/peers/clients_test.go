package peers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func requireBearer(t *testing.T, req recorded) {
	t.Helper()
	if got := req.Header.Get("Authorization"); got != "Bearer "+bearer {
		t.Fatalf("Authorization = %q", got)
	}
}

// --- ArtifactsClient (ported from HttpArtifactPurgeTest) ----------------------------------------

func TestPurgePostsTheNameAndRepositoriesAndReadsTheRemovedList(t *testing.T) {
	host := newStub(t, reply(http.StatusOK, `{"removed":[{"type":"docker","repository":"qits-old","name":"qits/retired-app","versions":["1","2"]}]}`))
	c := &ArtifactsClient{BaseURL: host.URL() + "/", Tokens: goodTokens}
	removed, err := c.Purge(context.Background(), "retired-app", "acme", []string{"qits-old", "qits-older"})
	if err != nil {
		t.Fatal(err)
	}
	want := []RemovedArtifact{{Type: "docker", Repository: "qits-old", Name: "qits/retired-app", Versions: []string{"1", "2"}}}
	if !reflect.DeepEqual(removed, want) {
		t.Fatalf("removed = %+v", removed)
	}
	req := host.only(t)
	requireBearer(t, req)
	// The purge path hangs off the base with one slash.
	if req.Method != http.MethodPost || req.RawPath != "/artifacts/api/applications/retired-app/purge" ||
		req.Body != `{"project":"acme","repositories":["qits-old","qits-older"]}` || req.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("request = %+v", req)
	}
}

func TestPurgeAnswers(t *testing.T) {
	ctx := context.Background()
	// An empty removed list is an answer, and nil repositories go out as [].
	host := newStub(t, reply(http.StatusOK, `{"removed":[]}`))
	c := &ArtifactsClient{BaseURL: host.URL(), Tokens: goodTokens}
	if removed, err := c.Purge(ctx, "retired-app", "acme", nil); err != nil || removed == nil || len(removed) != 0 {
		t.Fatalf("got %v %v", removed, err)
	}
	if body := host.only(t).Body; body != `{"project":"acme","repositories":[]}` {
		t.Fatalf("body = %s", body)
	}
	host.answer(reply(http.StatusOK, `{}`))
	if removed, err := c.Purge(ctx, "retired-app", "acme", nil); err != nil || removed == nil || len(removed) != 0 {
		t.Fatalf("absent list: %v %v", removed, err)
	}
	// A non-2xx names the status and carries the store's detail.
	host.answer(reply(http.StatusInternalServerError, " the store is down "))
	_, err := c.Purge(ctx, "retired-app", "acme", nil)
	requireErrContains(t, err, "answered 500", "the store is down")
	host.answer(reply(http.StatusOK, "not json"))
	if _, err := c.Purge(ctx, "retired-app", "acme", nil); err == nil {
		t.Fatal("malformed answer")
	}
}

// --- EgressClient (ported from HttpEgressGrantClientTest) ---------------------------------------

func TestPutGrantTableIsPutVerbatimWithTheMachineBearer(t *testing.T) {
	for _, status := range []int{http.StatusNoContent, http.StatusOK} {
		host := newStub(t, reply(status, ""))
		c := &EgressClient{BaseURL: host.URL() + "/egress/api/", Tokens: goodTokens}
		table := `{"version":7,"grants":[]}`
		stored, held, err := c.PutGrantTable(context.Background(), []byte(table))
		if err != nil || !stored || held != 0 {
			t.Fatalf("%d: got %v %d %v", status, stored, held, err)
		}
		req := host.only(t)
		requireBearer(t, req)
		if req.Method != http.MethodPut || req.RawPath != "/egress/api/grant-table" || req.Body != table {
			t.Fatalf("request = %+v", req)
		}
	}
}

func TestPutGrantTableAnswers(t *testing.T) {
	ctx := context.Background()
	host := newStub(t, reply(http.StatusConflict, `{"held":9}`))
	c := &EgressClient{BaseURL: host.URL(), Tokens: goodTokens}
	stored, held, err := c.PutGrantTable(ctx, []byte("{}"))
	if err != nil || stored || held != 9 {
		t.Fatalf("a newer held version is a conflict carrying it: %v %d %v", stored, held, err)
	}
	// Divergence from Java: a 409 without the held version is (false, 0, nil) rather than a failure.
	host.answer(reply(http.StatusConflict, ``))
	if stored, held, err := c.PutGrantTable(ctx, []byte("{}")); err != nil || stored || held != 0 {
		t.Fatalf("bare conflict: %v %d %v", stored, held, err)
	}
	for _, status := range []int{http.StatusForbidden, http.StatusBadRequest, http.StatusInternalServerError} {
		host.answer(reply(status, " why "))
		_, _, err := c.PutGrantTable(ctx, []byte("{}"))
		requireErrContains(t, err, fmt.Sprintf("PUT grant-table answered %d: why", status))
	}
}

func TestHeldVersion(t *testing.T) {
	ctx := context.Background()
	host := newStub(t, reply(http.StatusOK, `{"version":42}`))
	c := &EgressClient{BaseURL: host.URL() + "/egress/api", Tokens: goodTokens}
	v, found, err := c.HeldVersion(ctx)
	if err != nil || !found || v != 42 {
		t.Fatalf("got %d %v %v", v, found, err)
	}
	req := host.only(t)
	requireBearer(t, req)
	if req.Method != http.MethodGet || req.RawPath != "/egress/api/grant-table" || req.Header.Get("Accept") != "application/json" {
		t.Fatalf("request = %+v", req)
	}
	// A not-found is no table held.
	host.answer(reply(http.StatusNotFound, ""))
	if v, found, err := c.HeldVersion(ctx); err != nil || found || v != 0 {
		t.Fatalf("404: %d %v %v", v, found, err)
	}
	host.answer(reply(http.StatusForbidden, ""))
	_, _, err = c.HeldVersion(ctx)
	requireErrContains(t, err, "403")
	host.answer(reply(http.StatusOK, "not json"))
	if _, _, err := c.HeldVersion(ctx); err == nil {
		t.Fatal("malformed answer")
	}
}

// --- CertificatesClient (ported from HttpPublicCertificateSource[Own]Test) ----------------------

func TestFetchWildcardReadsTheBodyIntoACertificate(t *testing.T) {
	host := newStub(t, reply(http.StatusOK, `{"serial":"623f14e6","names":["wohlben.eu","*.wohlben.eu"],"chain":"LEAF+INTERMEDIATE","key":"PRIVATE"}`))
	c := &CertificatesClient{PublicCertURL: host.URL() + "/certificates/api/public-certificate", Tokens: goodTokens}
	cert, ok, err := c.FetchWildcard(context.Background())
	if err != nil || !ok {
		t.Fatalf("got %v %v", ok, err)
	}
	want := PublicCert{Serial: "623f14e6", Names: []string{"wohlben.eu", "*.wohlben.eu"}, Chain: "LEAF+INTERMEDIATE", Key: "PRIVATE"}
	if !reflect.DeepEqual(cert, want) {
		t.Fatalf("cert = %+v", cert)
	}
	req := host.only(t)
	requireBearer(t, req)
	if req.Method != http.MethodGet || req.RawPath != "/certificates/api/public-certificate" {
		t.Fatalf("request = %+v", req)
	}
}

func TestFetchWildcardAnswers(t *testing.T) {
	ctx := context.Background()
	// The chain falls back to `certificate` when no `chain` is sent.
	host := newStub(t, reply(http.StatusOK, `{"serial":"1","certificate":"LEAF","key":"K"}`))
	c := &CertificatesClient{PublicCertURL: host.URL(), Tokens: goodTokens}
	if cert, ok, err := c.FetchWildcard(ctx); err != nil || !ok || cert.Chain != "LEAF" {
		t.Fatalf("certificate fallback: %+v %v %v", cert, ok, err)
	}
	// 503 is "no certificate yet", not a failure.
	host.answer(reply(http.StatusServiceUnavailable, ""))
	if _, ok, err := c.FetchWildcard(ctx); err != nil || ok {
		t.Fatalf("503: %v %v", ok, err)
	}
	host.answer(reply(http.StatusForbidden, ""))
	_, _, err := c.FetchWildcard(ctx)
	requireErrContains(t, err, "answered 403")
	// An unreadable body never quotes itself.
	host.answer(reply(http.StatusOK, `{"key":"PRIVATE"`))
	_, ok, err := c.FetchWildcard(ctx)
	if err == nil || ok || strings.Contains(err.Error(), "PRIVATE") {
		t.Fatalf("unreadable: %v %v", ok, err)
	}
}

// A 200 answer that lacks a part is no certificate, whichever door gave it, and never quotes the key.
func TestACertificateWithoutItsPartsIsAnError(t *testing.T) {
	ctx := context.Background()
	for body, missing := range map[string]string{
		`{"chain":"LEAF","key":"PRIVATE"}`:              "serial",
		`{"serial":" ","chain":"LEAF","key":"PRIVATE"}`: "serial",
		`{"serial":"1","key":"PRIVATE"}`:                "chain",
		`{"serial":"1","chain":"LEAF"}`:                 "key",
		`{}`:                                            "serial, chain, key",
		`null`:                                          "serial, chain, key",
	} {
		host := newStub(t, reply(http.StatusOK, body))
		c := &CertificatesClient{PublicCertURL: host.URL(), Tokens: goodTokens}
		_, ok, err := c.FetchWildcard(ctx)
		requireErrContains(t, err, "without its "+missing)
		if ok || strings.Contains(err.Error(), "PRIVATE") {
			t.Fatalf("%s: %v %v", body, ok, err)
		}
		_, err = c.PutOwn(ctx, "x", []string{"x"})
		requireErrContains(t, err, "without its "+missing)
	}
}

// The own-set door sits beside the public certificate (qits-3417).
func TestOwnBaseURL(t *testing.T) {
	cases := map[string]string{
		"https://certificates.qits.wohlben.eu/certificates/api/public-certificate": "https://certificates.qits.wohlben.eu/certificates/api/own-certificates",
		"http://127.0.0.1:4711/certificates/api/public-certificate/":               "http://127.0.0.1:4711/certificates/api/own-certificates",
		"http://127.0.0.1:4711/certificates/api":                                   "http://127.0.0.1:4711/certificates/api/own-certificates",
	}
	for in, want := range cases {
		if got := (&CertificatesClient{PublicCertURL: in}).ownBaseURL(); got != want {
			t.Fatalf("%s: got %s, want %s", in, got, want)
		}
	}
}

func TestPutOwnPutsTheNamesAndReadsThePair(t *testing.T) {
	host := newStub(t, reply(http.StatusOK, `{"serial":"5c1e0a9f","names":["public.qits.wohlben.eu"],"chain":"LEAF+CA","key":"PRIVATE"}`))
	c := &CertificatesClient{PublicCertURL: host.URL() + "/certificates/api/public-certificate", Tokens: goodTokens}
	cert, err := c.PutOwn(context.Background(), "qits-public", []string{"public.qits.wohlben.eu"})
	if err != nil {
		t.Fatal(err)
	}
	if cert.Serial != "5c1e0a9f" || cert.Chain != "LEAF+CA" || cert.Key != "PRIVATE" || len(cert.Names) != 1 {
		t.Fatalf("cert = %+v", cert)
	}
	req := host.only(t)
	requireBearer(t, req)
	if req.Method != http.MethodPut || req.RawPath != "/certificates/api/own-certificates/qits-public" ||
		req.Body != `{"names":["public.qits.wohlben.eu"]}` || req.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("request = %+v", req)
	}
}

func TestPutOwnRefusalsNameTheStatus(t *testing.T) {
	for _, status := range []int{http.StatusBadRequest, http.StatusForbidden, http.StatusServiceUnavailable} {
		host := newStub(t, reply(status, "refused"))
		c := &CertificatesClient{PublicCertURL: host.URL() + "/certificates/api/public-certificate", Tokens: goodTokens}
		_, err := c.PutOwn(context.Background(), "qits-public", []string{"x"})
		requireErrContains(t, err, fmt.Sprintf("own-certificates/qits-public answered %d: refused", status))
	}
}

func TestDeleteOwn(t *testing.T) {
	ctx := context.Background()
	for _, status := range []int{http.StatusNoContent, http.StatusOK, http.StatusNotFound} {
		host := newStub(t, reply(status, ""))
		c := &CertificatesClient{PublicCertURL: host.URL() + "/certificates/api/public-certificate", Tokens: goodTokens}
		if err := c.DeleteOwn(ctx, "qits-public"); err != nil {
			t.Fatalf("%d: %v", status, err)
		}
		req := host.only(t)
		requireBearer(t, req)
		if req.Method != http.MethodDelete || req.RawPath != "/certificates/api/own-certificates/qits-public" {
			t.Fatalf("request = %+v", req)
		}
	}
	host := newStub(t, reply(http.StatusServiceUnavailable, ""))
	c := &CertificatesClient{PublicCertURL: host.URL(), Tokens: goodTokens}
	requireErrContains(t, c.DeleteOwn(ctx, "qits-public"), "answered 503")
}

// --- ProjectsClient (ported from HttpProjectDirectoryTest) --------------------------------------

func TestListProjectsReadsTheEntries(t *testing.T) {
	host := newStub(t, reply(http.StatusOK, `{"entries":[{"project":{"id":"`+project+`","slug":"qits"}}]}`))
	c := &ProjectsClient{BaseURL: host.URL() + "/projects/api/", Tokens: goodTokens}
	got, err := c.ListProjects(context.Background())
	if err != nil || !reflect.DeepEqual(got, []string{"qits"}) {
		t.Fatalf("got %+v %v", got, err)
	}
	req := host.only(t)
	requireBearer(t, req)
	if req.Method != http.MethodGet || req.RawPath != "/projects/api/projects" {
		t.Fatalf("request = %+v", req)
	}
}

func TestListProjectsAnswers(t *testing.T) {
	ctx := context.Background()
	host := newStub(t, reply(http.StatusOK, `{"entries":[]}`))
	c := &ProjectsClient{BaseURL: host.URL(), Tokens: goodTokens}
	if got, err := c.ListProjects(ctx); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("an empty list: %v %v", got, err)
	}
	for _, body := range []string{`{}`, `{"entries":null}`, `null`} {
		host.answer(reply(http.StatusOK, body))
		_, err := c.ListProjects(ctx)
		requireErrContains(t, err, "without its entries")
	}
	for _, entry := range []string{`{"project":{"id":"g","slug":""}}`, `{"project":{"id":"g"}}`, `{"project":null}`, `{}`, `null`} {
		host.answer(reply(http.StatusOK, `{"entries":[{"project":{"id":"`+project+`","slug":"qits"}},`+entry+`]}`))
		got, err := c.ListProjects(ctx)
		requireErrContains(t, err, "without a slug")
		if got != nil {
			t.Fatalf("%s: a partial list %v", entry, got)
		}
	}
	host.answer(reply(http.StatusBadGateway, ""))
	_, err := c.ListProjects(ctx)
	requireErrContains(t, err, "answered 502")
	host.answer(reply(http.StatusOK, "not json"))
	if _, err := c.ListProjects(ctx); err == nil {
		t.Fatal("malformed answer")
	}
}

func TestProjectSlugReadsOneProject(t *testing.T) {
	ctx := context.Background()
	host := newStub(t, reply(http.StatusOK, `{"project":{"slug":"qits"}}`))
	c := &ProjectsClient{BaseURL: host.URL() + "/projects/api", Tokens: goodTokens}
	if got, err := c.ProjectSlug(ctx, "a b/c"); err != nil || got != "qits" {
		t.Fatalf("got %q %v", got, err)
	}
	req := host.only(t)
	requireBearer(t, req)
	if req.Method != http.MethodGet || req.RawPath != "/projects/api/projects/a%20b%2Fc" {
		t.Fatalf("request = %+v", req)
	}
	host.answer(reply(http.StatusNotFound, `{"message":"Project not found: x"}`))
	if got, err := c.ProjectSlug(ctx, "x"); err != nil || got != "" {
		t.Fatalf("no project: %q %v", got, err)
	}
	// Anything else is not an answer that there is no such project.
	for _, a := range []struct {
		status int
		body   string
	}{
		{http.StatusNotFound, "404 page not found"}, {http.StatusNotFound, "{}"}, {http.StatusForbidden, `{"message":"no"}`},
		{http.StatusBadGateway, ""}, {http.StatusOK, `{"project":{}}`}, {http.StatusOK, "not json"},
	} {
		host.answer(reply(a.status, a.body))
		if got, err := c.ProjectSlug(ctx, "x"); err == nil || got != "" {
			t.Fatalf("%+v: %q %v", a, got, err)
		}
	}
}

func TestOpenHoldIssuePostsAnIssueAndReturnsItsQualifiedID(t *testing.T) {
	host := newStub(t, reply(http.StatusCreated, `{"qualifiedId":"qits-99"}`))
	c := &ProjectsClient{BaseURL: host.URL() + "/projects/api", Tokens: goodTokens}
	id, err := c.OpenHoldIssue(context.Background(), project, "Held: qits-ci", "why", "qits-12")
	if err != nil || id != "qits-99" {
		t.Fatalf("got %q %v", id, err)
	}
	req := host.only(t)
	requireBearer(t, req)
	if req.Method != http.MethodPost || req.RawPath != "/projects/api/work" {
		t.Fatalf("request = %+v", req)
	}
	var body map[string]string
	if err := json.Unmarshal([]byte(req.Body), &body); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"archetype": "ISSUE", "project": project, "title": "Held: qits-ci", "description": "why", "relatedTo": "qits-12"}
	if !reflect.DeepEqual(body, want) {
		t.Fatalf("body = %v", body)
	}

	// No related item: the key is left out.
	host = newStub(t, reply(http.StatusCreated, `{"qualifiedId":"qits-100"}`))
	c.BaseURL = host.URL()
	if _, err := c.OpenHoldIssue(context.Background(), project, "t", "d", ""); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(host.only(t).Body, "relatedTo") {
		t.Fatal("relatedTo sent without a related item")
	}
}

func TestOpenHoldIssueAnswers(t *testing.T) {
	ctx := context.Background()
	host := newStub(t, reply(http.StatusForbidden, " not yours "))
	c := &ProjectsClient{BaseURL: host.URL(), Tokens: goodTokens}
	_, err := c.OpenHoldIssue(ctx, project, "t", "d", "")
	requireErrContains(t, err, "POST /work answered 403", "not yours")
	host.answer(reply(http.StatusCreated, "not json"))
	if _, err := c.OpenHoldIssue(ctx, project, "t", "d", ""); err == nil {
		t.Fatal("malformed answer")
	}
}

func TestResolveHoldIssue(t *testing.T) {
	ctx := context.Background()
	// 404 and 409 are "already closed".
	for _, status := range []int{http.StatusOK, http.StatusNotFound, http.StatusConflict} {
		host := newStub(t, reply(status, ""))
		c := &ProjectsClient{BaseURL: host.URL() + "/projects/api", Tokens: goodTokens}
		if err := c.ResolveHoldIssue(ctx, "qits-99", "released"); err != nil {
			t.Fatalf("%d: %v", status, err)
		}
		req := host.only(t)
		requireBearer(t, req)
		if req.Method != http.MethodPost || req.RawPath != "/projects/api/work/qits-99/status" ||
			req.Body != `{"reason":"released","target":"RESOLVED"}` {
			t.Fatalf("request = %+v", req)
		}
	}
	host := newStub(t, reply(http.StatusInternalServerError, ""))
	c := &ProjectsClient{BaseURL: host.URL(), Tokens: goodTokens}
	requireErrContains(t, c.ResolveHoldIssue(ctx, "a/b", "r"), "resolve a/b answered 500")
	if got := host.only(t).RawPath; got != "/work/a%2Fb/status" {
		t.Fatalf("the id is one segment: %s", got)
	}
}

// --- ReleaseClient (ported from HttpHoldIssueDeskTest) ------------------------------------------

func releaseBody(sources ...string) string {
	var parts []string
	for _, s := range sources {
		parts = append(parts, `{"name":"`+s+`"}`)
	}
	return `{"request":{"deployHoldBy":"a-person","deployHoldReason":"Hold it until qits-12 is verified on dev.","sources":[` + strings.Join(parts, ",") + `]}}`
}

func TestGetReleaseRequestIsHeldForItsTicketBranch(t *testing.T) {
	host := newStub(t, reply(http.StatusOK, releaseBody("maintenance/bump", "ticket/qits-12")))
	c := &ReleaseClient{BaseURL: host.URL() + "/release/api/", Tokens: goodTokens}
	held, found, err := c.GetReleaseRequest(context.Background(), wrapper, "qits-rr-7")
	if err != nil || !found {
		t.Fatalf("got %v %v", found, err)
	}
	if held != (HeldReleaseRequest{Holder: "a-person", Reason: "Hold it until qits-12 is verified on dev.", WorkItem: "qits-12"}) {
		t.Fatalf("held = %+v", held)
	}
	req := host.only(t)
	requireBearer(t, req)
	if req.Method != http.MethodGet || req.RawPath != "/release/api/repositories/"+wrapper+"/release-requests/qits-rr-7" {
		t.Fatalf("request = %+v", req)
	}
}

func TestGetReleaseRequestWorkItemOfTheSourceBranch(t *testing.T) {
	cases := map[string][]string{
		"qits-12": {"ticket/qits-12"},
		"qits-40": {"epic/qits-40"},
		// The first work-item branch wins.
		"qits-41": {"main", "epic/qits-41", "ticket/qits-1"},
		// Any other branch names no work item.
		"": {"main", "maintenance/bump-qits-integrations", "feature/ticket/qits-12"},
	}
	for want, sources := range cases {
		host := newStub(t, reply(http.StatusOK, releaseBody(sources...)))
		c := &ReleaseClient{BaseURL: host.URL(), Tokens: goodTokens}
		held, _, err := c.GetReleaseRequest(context.Background(), wrapper, "qits-rr-7")
		if err != nil || held.WorkItem != want {
			t.Fatalf("%v: work item %q, want %q (%v)", sources, held.WorkItem, want, err)
		}
	}
	// A prefix with no id, or with more than an id, names no work item, and the search goes on.
	for want, sources := range map[string][]string{
		"":        {"ticket/", "ticket/qits-12/wip"},
		"qits-40": {"ticket/", "ticket/qits-12/wip", "epic/qits-40"},
	} {
		host := newStub(t, reply(http.StatusOK, releaseBody(sources...)))
		c := &ReleaseClient{BaseURL: host.URL(), Tokens: goodTokens}
		if held, _, _ := c.GetReleaseRequest(context.Background(), wrapper, "x"); held.WorkItem != want {
			t.Fatalf("%v: work item %q, want %q", sources, held.WorkItem, want)
		}
	}
}

func TestGetReleaseRequestStatusPaths(t *testing.T) {
	ctx := context.Background()
	host := newStub(t, reply(http.StatusNotFound, ""))
	c := &ReleaseClient{BaseURL: host.URL(), Tokens: goodTokens}
	if held, found, err := c.GetReleaseRequest(ctx, wrapper, "x"); err != nil || found || held != (HeldReleaseRequest{}) {
		t.Fatalf("404: %+v %v %v", held, found, err)
	}
	host.answer(reply(http.StatusServiceUnavailable, ""))
	_, _, err := c.GetReleaseRequest(ctx, wrapper, "x")
	requireErrContains(t, err, "qits-release answered 503")
	host.answer(reply(http.StatusOK, "not json"))
	if _, found, err := c.GetReleaseRequest(ctx, wrapper, "x"); err == nil || found {
		t.Fatal("malformed answer")
	}
}

func TestAutomatic(t *testing.T) {
	for body, c := range map[string]struct{ automatic, fails bool }{
		`{"request":{"automatic":true}}`:                      {automatic: true},
		`{"request":{"automatic":false}}`:                     {},
		`{"request":{"participants":["p"],"sources":[{}]}}`:   {fails: true},
		`{"request":{"automatic":null,"participants":["p"]}}`: {fails: true},
	} {
		t.Run(body, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/repositories/r/release-requests/x-rr-1" {
					t.Errorf("asked %s", r.URL.Path)
				}
				_, _ = w.Write([]byte(body))
			}))
			defer srv.Close()
			automatic, found, err := (&ReleaseClient{BaseURL: srv.URL, Tokens: goodTokens}).Automatic(context.Background(), "r", "x-rr-1")
			if automatic != c.automatic || (err != nil) != c.fails || found == c.fails {
				t.Fatalf("automatic %v, found %v, %v", automatic, found, err)
			}
		})
	}
	host := newStub(t, reply(http.StatusNotFound, ""))
	c := &ReleaseClient{BaseURL: host.URL(), Tokens: goodTokens}
	if _, found, err := c.Automatic(context.Background(), "r", "x"); found || err != nil {
		t.Fatalf("404: %v %v", found, err)
	}
	host.answer(reply(http.StatusServiceUnavailable, ""))
	_, _, err := c.Automatic(context.Background(), "r", "x")
	requireErrContains(t, err, "qits-release answered 503")
}

// --- the failures every client shares ------------------------------------------------------------

// call invokes one client method against base with tokens and returns its error.
type call func(base string, tok TokenSource) error

func everyBearerCall() map[string]call {
	ctx := context.Background()
	return map[string]call{
		"Purge": func(b string, tok TokenSource) error {
			_, err := (&ArtifactsClient{BaseURL: b, Tokens: tok}).Purge(ctx, "a", "p", nil)
			return err
		},
		"HeldVersion": func(b string, tok TokenSource) error {
			_, _, err := (&EgressClient{BaseURL: b, Tokens: tok}).HeldVersion(ctx)
			return err
		},
		"PutGrantTable": func(b string, tok TokenSource) error {
			_, _, err := (&EgressClient{BaseURL: b, Tokens: tok}).PutGrantTable(ctx, []byte("{}"))
			return err
		},
		"FetchWildcard": func(b string, tok TokenSource) error {
			_, _, err := (&CertificatesClient{PublicCertURL: b, Tokens: tok}).FetchWildcard(ctx)
			return err
		},
		"PutOwn": func(b string, tok TokenSource) error {
			_, err := (&CertificatesClient{PublicCertURL: b, Tokens: tok}).PutOwn(ctx, "a", nil)
			return err
		},
		"DeleteOwn": func(b string, tok TokenSource) error {
			return (&CertificatesClient{PublicCertURL: b, Tokens: tok}).DeleteOwn(ctx, "a")
		},
		"ListProjects": func(b string, tok TokenSource) error {
			_, err := (&ProjectsClient{BaseURL: b, Tokens: tok}).ListProjects(ctx)
			return err
		},
		"ProjectSlug": func(b string, tok TokenSource) error {
			_, err := (&ProjectsClient{BaseURL: b, Tokens: tok}).ProjectSlug(ctx, "p")
			return err
		},
		"OpenHoldIssue": func(b string, tok TokenSource) error {
			_, err := (&ProjectsClient{BaseURL: b, Tokens: tok}).OpenHoldIssue(ctx, "p", "t", "d", "")
			return err
		},
		"ResolveHoldIssue": func(b string, tok TokenSource) error {
			return (&ProjectsClient{BaseURL: b, Tokens: tok}).ResolveHoldIssue(ctx, "q", "r")
		},
		"GetReleaseRequest": func(b string, tok TokenSource) error {
			_, _, err := (&ReleaseClient{BaseURL: b, Tokens: tok}).GetReleaseRequest(ctx, "r", "q")
			return err
		},
		"Automatic": func(b string, tok TokenSource) error {
			_, _, err := (&ReleaseClient{BaseURL: b, Tokens: tok}).Automatic(ctx, "r", "q")
			return err
		},
	}
}

func TestNoBearerIsNoRequest(t *testing.T) {
	host := newStub(t, nil)
	for name, fn := range everyBearerCall() {
		for label, tok := range map[string]TokenSource{
			"no source":   nil,
			"mint failed": tokens{err: errors.New("idp down")},
			"blank token": tokens{tok: " "},
		} {
			err := fn(host.URL(), tok)
			if err == nil {
				t.Fatalf("%s/%s: want an error", name, label)
			}
			if label == "no source" && !strings.Contains(err.Error(), "no bearer token source configured") {
				t.Fatalf("%s: %v", name, err)
			}
			if label != "no source" && !strings.Contains(err.Error(), "could not mint bearer token") {
				t.Fatalf("%s/%s: %v", name, label, err)
			}
		}
	}
	if n := len(host.requests()); n != 0 {
		t.Fatalf("requests = %d", n)
	}
}

func TestAnUnreachablePeerIsAFailure(t *testing.T) {
	dead := deadURL(t)
	for name, fn := range everyBearerCall() {
		if err := fn(dead, goodTokens); err == nil {
			t.Fatalf("%s: want an error", name)
		}
	}
}

func TestAnUnbuildableAddressIsAFailure(t *testing.T) {
	for name, fn := range everyBearerCall() {
		if err := fn(badURL, goodTokens); err == nil {
			t.Fatalf("%s: want an error", name)
		}
	}
}

func TestMintBearer(t *testing.T) {
	ctx := context.Background()
	if tok, err := mintBearer(ctx, goodTokens); err != nil || tok != bearer {
		t.Fatalf("got %q %v", tok, err)
	}
	_, err := mintBearer(ctx, tokens{err: errors.New("idp down")})
	requireErrContains(t, err, "could not mint bearer token", "idp down")
}
