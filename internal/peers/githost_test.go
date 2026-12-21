package peers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
)

const (
	sha     = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	uuidID  = "6d0c2b1e-3a44-4b0e-9a5b-2b1c0d9e4f88"
	version = "2026.903.113443"
	specAt  = ".config/qits/deployments.yml"
	tagRev  = "refs/tags/" + version
	project = "8b1f0c4e-1111-4222-8333-944455556666"
	wrapper = "0f9e8d7c-aaaa-4bbb-8ccc-ddddeeeeffff"
)

// blobHost answers like qits-githost: the body, and the commit the rev resolved to.
func blobHost(t *testing.T) *stub {
	return newStub(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Git-Commit-Sha", " "+sha+" ")
		_, _ = io.WriteString(w, "deployment_target: platform\n")
	})
}

func gitHost(base string) *GitHostClient {
	return &GitHostClient{BaseURL: base, Tokens: goodTokens, Log: quiet}
}

// --- ported from GitHostSpecSourceTest and RepositoryRefTest -------------------------------------

func TestReadBlobAddressing(t *testing.T) {
	cases := []struct {
		name string
		ref  RepositoryRef
		want string
	}{
		// The public address: the storage id is not in the URL at all.
		{"name pair", RepositoryRef{RepoID: uuidID, ProjectID: "qits", RepoName: "qits-gateway"}, "/git/qits/qits-gateway/blob/" + sha + "/" + specAt},
		// An event with no names keeps the id-addressed URL it always used.
		{"id only", RepositoryRef{RepoID: "qits-gateway"}, "/git/qits-gateway/blob/" + sha + "/" + specAt},
		// Half an address takes the id route rather than building half a path, either half.
		{"project only", RepositoryRef{RepoID: uuidID, ProjectID: "qits"}, "/git/" + uuidID + "/blob/" + sha + "/" + specAt},
		{"name only", RepositoryRef{RepoID: uuidID, RepoName: "qits-gateway"}, "/git/" + uuidID + "/blob/" + sha + "/" + specAt},
		// A blank field on the wire is an absent one.
		{"blank project", RepositoryRef{RepoID: uuidID, ProjectID: "  ", RepoName: "qits-gateway"}, "/git/" + uuidID + "/blob/" + sha + "/" + specAt},
		// Each coordinate is one path segment.
		{"escaped segments", RepositoryRef{ProjectID: "a b", RepoName: "c?d"}, "/git/a%20b/c%3Fd/blob/" + sha + "/" + specAt},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			host := blobHost(t)
			if _, err := gitHost(host.URL()).ReadBlob(context.Background(), c.ref, sha, specAt); err != nil {
				t.Fatal(err)
			}
			if got := host.only(t).RawPath; got != c.want {
				t.Fatalf("path = %s, want %s", got, c.want)
			}
		})
	}
}

func TestReadBlobTrailingSlashAndLeadingPathSlashDoNotDouble(t *testing.T) {
	host := blobHost(t)
	if _, err := gitHost(host.URL()+"/").ReadBlob(context.Background(), RepositoryRef{ProjectID: "qits", RepoName: "gw"}, sha, "/"+specAt); err != nil {
		t.Fatal(err)
	}
	if got := host.only(t).RawPath; got != "/git/qits/gw/blob/"+sha+"/"+specAt {
		t.Fatalf("path = %s", got)
	}
}

func TestReadBlobAtTheTagRefWithItsSlashesEncoded(t *testing.T) {
	host := blobHost(t)
	res, err := gitHost(host.URL()).ReadBlob(context.Background(), RepositoryRef{RepoID: "qits-gateway"}, tagRev, ".config/qits/egress.yml")
	if err != nil {
		t.Fatal(err)
	}
	req := host.only(t)
	if req.RawPath != "/git/qits-gateway/blob/refs%2Ftags%2F"+version+"/.config/qits/egress.yml" {
		t.Fatalf("path = %s", req.RawPath)
	}
	// One request, both answers: the resolved commit comes back with the blob.
	if !res.Found || res.Content != "deployment_target: platform\n" || res.CommitSha != sha {
		t.Fatalf("result = %+v", res)
	}
	// The service's own bearer and no forwarded pair.
	if req.Method != http.MethodGet || req.Header.Get("Authorization") != "Bearer "+bearer {
		t.Fatalf("request = %s %v", req.Method, req.Header)
	}
	if req.Header.Get("X-Qits-User") != "" || req.Header.Get("X-Qits-Roles") != "" {
		t.Fatalf("forwarded pair sent: %v", req.Header)
	}
}

func TestReadBlobWithNoCommitHeaderStillAnswers(t *testing.T) {
	host := newStub(t, reply(http.StatusOK, "x: y\n"))
	res, err := gitHost(host.URL()).ReadBlob(context.Background(), RepositoryRef{RepoID: "gw"}, tagRev, specAt)
	if err != nil || !res.Found || res.CommitSha != "" || res.Content != "x: y\n" {
		t.Fatalf("got %+v %v", res, err)
	}
}

func TestReadBlobA404IsNoFileAfterOneRequest(t *testing.T) {
	for _, ref := range []RepositoryRef{{RepoID: uuidID, ProjectID: "qits", RepoName: "gw"}, {RepoID: "gw"}} {
		// What a second request would answer: nothing must ask it (qits-883, no fallback).
		calls := 0
		host := newStub(t, func(w http.ResponseWriter, _ *http.Request) {
			calls++
			if calls > 1 {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		})
		res, err := gitHost(host.URL()).ReadBlob(context.Background(), ref, tagRev, specAt)
		if err != nil || res.Found || res.CommitSha != "" {
			t.Fatalf("%+v: got %+v %v", ref, res, err)
		}
		host.only(t)
	}
}

func TestReadBlobStatusClassification(t *testing.T) {
	cases := []struct {
		status    int
		retryable bool
	}{
		// The git host's moment: read again.
		{http.StatusUnauthorized, true},
		{http.StatusForbidden, true},
		{http.StatusRequestTimeout, true},
		{http.StatusTooManyRequests, true},
		{http.StatusInternalServerError, true},
		{http.StatusServiceUnavailable, true},
		// This component's own bug: never repeated forever.
		{http.StatusBadRequest, false},
		{http.StatusMethodNotAllowed, false},
	}
	for _, c := range cases {
		for _, ref := range []RepositoryRef{{ProjectID: "qits", RepoName: "qits-gateway"}, {RepoID: "qits-gateway"}} {
			host := newStub(t, reply(c.status, " the detail "))
			_, err := gitHost(host.URL()).ReadBlob(context.Background(), ref, tagRev, specAt)
			be := asBlobError(t, err)
			if be.Retryable != c.retryable {
				t.Fatalf("%d: retryable = %v, want %v (%s)", c.status, be.Retryable, c.retryable, be.Message)
			}
			requireErrContains(t, err, fmt.Sprintf("githost answered %d for %s", c.status, specAt))
			if !c.retryable && !strings.HasSuffix(be.Message, ": the detail") {
				t.Fatalf("a permanent refusal carries the body: %s", be.Message)
			}
			host.only(t)
		}
	}
}

func TestReadBlobTransportFailuresAreRetryable(t *testing.T) {
	ctx := context.Background()
	// A refused connection: nothing looked at the file.
	_, err := gitHost(deadURL(t)).ReadBlob(ctx, RepositoryRef{RepoID: "gw"}, tagRev, specAt)
	if be := asBlobError(t, err); !be.Retryable || !strings.Contains(be.Message, "githost request failed") {
		t.Fatalf("dead host: %+v", be)
	}
	// A body cut short.
	host := newStub(t, truncated)
	_, err = gitHost(host.URL()).ReadBlob(ctx, RepositoryRef{RepoID: "gw"}, tagRev, specAt)
	if be := asBlobError(t, err); !be.Retryable || !strings.Contains(be.Message, "reading githost response") {
		t.Fatalf("truncated: %+v", be)
	}
}

func TestReadBlobWithoutABearerSendsNothing(t *testing.T) {
	host := blobHost(t)
	for name, src := range map[string]TokenSource{
		"no source":   nil,
		"mint failed": tokens{err: errors.New("idp down")},
		"blank token": tokens{tok: "  "},
	} {
		c := gitHost(host.URL())
		c.Tokens = src
		_, err := c.ReadBlob(context.Background(), RepositoryRef{RepoID: "gw"}, tagRev, specAt)
		if be := asBlobError(t, err); !be.Retryable {
			t.Fatalf("%s: a missing bearer is retryable: %+v", name, be)
		}
	}
	if n := len(host.requests()); n != 0 {
		t.Fatalf("no request without a bearer, got %d", n)
	}
}

func TestReadBlobConfigurationFailures(t *testing.T) {
	_, err := gitHost("  ").ReadBlob(context.Background(), RepositoryRef{RepoID: "gw"}, tagRev, specAt)
	if be := asBlobError(t, err); !be.Retryable || !strings.Contains(be.Message, "not configured") {
		t.Fatalf("blank URL: %+v", be)
	}
	_, err = gitHost(badURL).ReadBlob(context.Background(), RepositoryRef{RepoID: "gw"}, tagRev, specAt)
	if be := asBlobError(t, err); be.Retryable {
		t.Fatalf("an unbuildable URL is permanent: %+v", be)
	}
}

// --- ported from EdgeBreakGlassTest: the spec read's second door --------------------------------

func TestReadBlobTheEdgeRefusesIsReadOnTheGoGithostInternalAddress(t *testing.T) {
	edge := newStub(t, reply(http.StatusServiceUnavailable, "edge down"))
	internal := blobHost(t)
	c := gitHost(edge.URL())
	c.Environment = "dev"
	c.HTTP = redirecting(map[string]string{"dev-qits-githost-goservice:8080": internal.host()})

	res, err := c.ReadBlob(context.Background(), RepositoryRef{ProjectID: "qits", RepoName: "gw"}, tagRev, specAt)
	if err != nil || !res.Found || res.CommitSha != sha {
		t.Fatalf("the internal answer is the spec: %+v %v", res, err)
	}
	first, second := edge.only(t), internal.only(t)
	if second.RawPath != first.RawPath || !strings.Contains(second.RawPath, "refs%2Ftags%2F"+version) {
		t.Fatalf("the same path, untouched: %s vs %s", first.RawPath, second.RawPath)
	}
	if second.Header.Get("Authorization") != "Bearer "+bearer {
		t.Fatalf("the same bearer: %v", second.Header)
	}
}

func TestReadBlobAPeerAnswerIsBelievedAndNoSecondDoorIsTried(t *testing.T) {
	edge := newStub(t, reply(http.StatusNotFound, ""))
	internal := blobHost(t)
	c := gitHost(edge.URL())
	c.Environment = "dev"
	c.HTTP = redirecting(map[string]string{"dev-qits-githost-goservice:8080": internal.host()})

	res, err := c.ReadBlob(context.Background(), RepositoryRef{RepoID: "gw"}, tagRev, specAt)
	if err != nil || res.Found {
		t.Fatalf("a 404 is the git host's answer: %+v %v", res, err)
	}
	if n := len(internal.requests()); n != 0 {
		t.Fatalf("second door asked %d times", n)
	}
}

func TestReadBlobWhenTheInternalAddressFailsTooTheReadStaysRetryable(t *testing.T) {
	c := gitHost(deadURL(t))
	c.Environment = "dev"
	c.HTTP = redirecting(map[string]string{"dev-qits-githost-goservice:8080": strings.TrimPrefix(deadURL(t), "http://")})
	_, err := c.ReadBlob(context.Background(), RepositoryRef{RepoID: "gw"}, tagRev, specAt)
	if be := asBlobError(t, err); !be.Retryable {
		t.Fatalf("both doors down is retryable: %+v", be)
	}
}

// --- ported from HttpProjectDirectoryTest: wrapper and repository name from the githost ---------

func TestProjectWrapperIsReadWithItsNameOffItsEntry(t *testing.T) {
	host := newStub(t, reply(http.StatusOK, `{"wrapper":{"repositoryId":"`+wrapper+`"},"entries":[`+
		`{"repository":{"id":"other","name":"not-it"}},{"repository":{"id":"`+wrapper+`","name":"contract-qits"}}]}`))
	info, err := gitHost(host.URL()).ProjectWrapper(context.Background(), project)
	if err != nil || info != (ProjectWrapperInfo{WrapperRepoID: wrapper, WrapperName: "contract-qits"}) {
		t.Fatalf("got %+v %v", info, err)
	}
	req := host.only(t)
	if req.Method != http.MethodGet || req.RawPath != "/githost/api/projects/"+project+"/repositories" ||
		req.Header.Get("Authorization") != "Bearer "+bearer || req.Header.Get("Accept") != "application/json" {
		t.Fatalf("request = %+v", req)
	}
}

func TestProjectWrapperShapes(t *testing.T) {
	cases := map[string]struct {
		body string
		want ProjectWrapperInfo
	}{
		"no entry, no name":  {`{"wrapper":{"repositoryId":"` + wrapper + `"},"entries":[]}`, ProjectWrapperInfo{WrapperRepoID: wrapper}},
		"entry with no name": {`{"wrapper":{"repositoryId":"` + wrapper + `"},"entries":[{"repository":{"id":"` + wrapper + `","name":""}}]}`, ProjectWrapperInfo{WrapperRepoID: wrapper}},
		"null wrapper":       {`{"entries":[],"wrapper":null}`, ProjectWrapperInfo{}},
		"blank wrapper id":   {`{"wrapper":{"repositoryId":""}}`, ProjectWrapperInfo{}},
	}
	for name, c := range cases {
		host := newStub(t, reply(http.StatusOK, c.body))
		info, err := gitHost(host.URL()).ProjectWrapper(context.Background(), project)
		if err != nil || info != c.want {
			t.Fatalf("%s: got %+v %v", name, info, err)
		}
	}
}

func TestProjectWrapperProjectIDIsOnePathSegment(t *testing.T) {
	host := newStub(t, reply(http.StatusOK, `{"entries":[],"wrapper":null}`))
	if _, err := gitHost(host.URL()).ProjectWrapper(context.Background(), "a b/c"); err != nil {
		t.Fatal(err)
	}
	if got := host.only(t).RawPath; got != "/githost/api/projects/a%20b%2Fc/repositories" {
		t.Fatalf("path = %s", got)
	}
}

func TestProjectWrapperFailures(t *testing.T) {
	ctx := context.Background()
	host := newStub(t, reply(http.StatusServiceUnavailable, strings.Repeat("x", 400)))
	_, err := gitHost(host.URL()).ProjectWrapper(ctx, project)
	requireErrContains(t, err, "answered 503")

	host.answer(reply(http.StatusOK, "not json"))
	if _, err := gitHost(host.URL()).ProjectWrapper(ctx, project); err == nil {
		t.Fatal("malformed answer is a failure")
	}
	host.answer(reply(http.StatusOK, `{"entries":[]}`))
	_, err = gitHost(host.URL()).ProjectWrapper(ctx, project)
	requireErrContains(t, err, "without its wrapper")
	if _, err := gitHost(deadURL(t)).ProjectWrapper(ctx, project); err == nil {
		t.Fatal("unreachable githost is a failure")
	}
	if _, err := gitHost(badURL).ProjectWrapper(ctx, project); err == nil {
		t.Fatal("unbuildable URL is a failure")
	}
	noBearer := gitHost(host.URL())
	noBearer.Tokens = nil
	before := len(host.requests())
	if _, err := noBearer.ProjectWrapper(ctx, project); err == nil || len(host.requests()) != before {
		t.Fatalf("no bearer is no request: %v", err)
	}
}

func TestRepositoryNameIsReadFromTheGithost(t *testing.T) {
	host := newStub(t, reply(http.StatusOK, `{"repository":{"id":"`+wrapper+`","name":" contract-qits "}}`))
	name, err := gitHost(host.URL()).RepositoryName(context.Background(), wrapper)
	if err != nil || name != "contract-qits" {
		t.Fatalf("got %q %v", name, err)
	}
	req := host.only(t)
	if req.RawPath != "/githost/api/repository-records/"+wrapper || req.Header.Get("Authorization") != "Bearer "+bearer {
		t.Fatalf("request = %+v", req)
	}
}

func TestRepositoryNameAnswers(t *testing.T) {
	ctx := context.Background()
	// Go answers "" for an unknown repository (Java threw); the callers treat "" as unknown.
	host := newStub(t, reply(http.StatusNotFound, `{"error":"no-such-repository"}`))
	if name, err := gitHost(host.URL()).RepositoryName(ctx, wrapper); err != nil || name != "" {
		t.Fatalf("404: %q %v", name, err)
	}
	host.answer(reply(http.StatusOK, `{"repository":{"id":"x","name":null}}`))
	if name, err := gitHost(host.URL()).RepositoryName(ctx, wrapper); err != nil || name != "" {
		t.Fatalf("no name: %q %v", name, err)
	}
	host.answer(reply(http.StatusInternalServerError, "boom"))
	_, err := gitHost(host.URL()).RepositoryName(ctx, wrapper)
	requireErrContains(t, err, "answered 500")
	host.answer(reply(http.StatusOK, "not json"))
	if _, err := gitHost(host.URL()).RepositoryName(ctx, wrapper); err == nil {
		t.Fatal("malformed answer is a failure")
	}
	if _, err := gitHost(deadURL(t)).RepositoryName(ctx, wrapper); err == nil {
		t.Fatal("unreachable githost is a failure")
	}
	if _, err := gitHost(badURL).RepositoryName(ctx, wrapper); err == nil {
		t.Fatal("unbuildable URL is a failure")
	}
	noBearer := gitHost(host.URL())
	noBearer.Tokens = tokens{err: errors.New("no")}
	if _, err := noBearer.RepositoryName(ctx, wrapper); err == nil {
		t.Fatal("no bearer is a failure")
	}
}

func TestGitHostClientUsesTheConfiguredHTTPClient(t *testing.T) {
	host := blobHost(t)
	c := gitHost(host.URL())
	c.HTTP = &http.Client{}
	if c.httpClient() != c.HTTP {
		t.Fatal("configured client is used")
	}
	if gitHost("").httpClient() == nil {
		t.Fatal("a default client is built")
	}
}
