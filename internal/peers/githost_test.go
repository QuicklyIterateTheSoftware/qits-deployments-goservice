package peers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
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

// --- ported from HttpProjectDirectoryTest: the wrapper from the githost --------------------------

func TestProjectWrapperIsReadByItsName(t *testing.T) {
	host := newStub(t, reply(http.StatusOK, `{"wrapper":{"repositoryId":"`+wrapper+`","repositoryName":" contract-qits "},"entries":[`+
		`{"repository":{"id":"`+wrapper+`","name":"not-it","archetype":"SERVICE"}}]}`))
	name, err := gitHost(host.URL()).ProjectWrapper(context.Background(), "contract")
	if err != nil || name != "contract-qits" {
		t.Fatalf("got %q %v", name, err)
	}
	req := host.only(t)
	if req.Method != http.MethodGet || req.RawPath != "/githost/api/projects/contract/repositories" ||
		req.Header.Get("Authorization") != "Bearer "+bearer || req.Header.Get("Accept") != "application/json" {
		t.Fatalf("request = %+v", req)
	}
}

func TestProjectWrapperShapes(t *testing.T) {
	row := func(name, archetype string) string {
		return `{"repository":{"id":"` + wrapper + `","name":` + name + `,"archetype":"` + archetype + `"}}`
	}
	const unnamed = `{"wrapper":{"repositoryId":"` + wrapper + `"},"entries":[`
	cases := map[string]struct{ body, want, err string }{
		// As a githost before 2026.1224.31924 answers it.
		"named in its row only":         {unnamed + row(`"a"`, "SERVICE") + "," + row(`"w"`, "PROJECT") + `]}`, "w", ""},
		"no row of a wrapper":           {unnamed + row(`"a"`, "SERVICE") + `]}`, "", "without its name"},
		"no rows":                       {unnamed + `]}`, "", "without its name"},
		"a row without a name":          {unnamed + row("null", "PROJECT") + `]}`, "", "without its name"},
		"two rows of a wrapper":         {unnamed + row(`"v"`, "PROJECT") + "," + row(`"w"`, "PROJECT") + `]}`, "", "without its name"},
		"an empty wrapper":              {`{"wrapper":{},"entries":[]}`, "", "without its name"},
		"no wrapper among repositories": {`{"wrapper":null,"entries":[` + row(`"a"`, "SERVICE") + `]}`, "", ""},
		"no repositories":               {`{"entries":[],"wrapper":null}`, "", ErrNoRepositories.Error()},
	}
	for name, c := range cases {
		host := newStub(t, reply(http.StatusOK, c.body))
		got, err := gitHost(host.URL()).ProjectWrapper(context.Background(), project)
		if got != c.want || (err == nil) != (c.err == "") || err != nil && !strings.Contains(err.Error(), c.err) {
			t.Errorf("%s: got %q %v", name, got, err)
		}
	}
}

func TestReadBlobNamesAProjectByItsSlugWhereThatIsKnown(t *testing.T) {
	host := blobHost(t)
	c := gitHost(host.URL())
	c.SlugOf = func(_ context.Context, id string) string { return map[string]string{project: "contract"}[id] }
	for _, ref := range []RepositoryRef{
		{RepoID: uuidID, ProjectID: project, RepoName: "gw"},
		{RepoID: uuidID, ProjectID: "contract", RepoName: "gw"},
		{RepoID: uuidID, ProjectID: uuidID, RepoName: "gw"}, // not known: as it came
		{RepoID: uuidID, ProjectID: project},                // no name: by its id
	} {
		if _, err := c.ReadBlob(context.Background(), ref, "main", "f"); err != nil {
			t.Fatal(err)
		}
	}
	var got []string
	for _, r := range host.requests() {
		got = append(got, r.RawPath)
	}
	want := []string{"/git/contract/gw/blob/main/f", "/git/contract/gw/blob/main/f", "/git/" + uuidID + "/gw/blob/main/f", "/git/" + uuidID + "/blob/main/f"}
	if !slices.Equal(got, want) {
		t.Fatalf("paths %v", got)
	}
}

// A name nothing is at is asked for the repository's present one (qits-5162), and only then.
func TestReadBlobReadsARenamedRepositoryUnderItsNewName(t *testing.T) {
	host := newStub(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/git/qits/new/") {
			_, _ = w.Write([]byte("x: y\n"))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	c := gitHost(host.URL())
	asked, now, fails := 0, "new", error(nil)
	c.NameOf = func(_ context.Context, ref RepositoryRef) (string, error) {
		asked++
		if ref.RepoID != uuidID {
			t.Errorf("asked for %+v", ref)
		}
		return now, fails
	}
	read := func(ref RepositoryRef) (BlobResult, error) {
		return c.ReadBlob(context.Background(), ref, tagRev, specAt)
	}
	stale := RepositoryRef{RepoID: uuidID, ProjectID: "qits", RepoName: "old"}
	if res, err := read(stale); err != nil || !res.Found || asked != 1 {
		t.Fatalf("%+v %v, asked %d times", res, err, asked)
	}
	if res, err := read(RepositoryRef{RepoID: uuidID, ProjectID: "qits", RepoName: "new"}); err != nil || !res.Found || asked != 1 {
		t.Fatalf("%+v %v, asked %d times", res, err, asked)
	}
	for _, ref := range []RepositoryRef{{RepoID: uuidID}, {ProjectID: "qits", RepoName: "old"}} { // nothing to ask by
		if res, err := read(ref); err != nil || res.Found || asked != 1 {
			t.Fatalf("%+v %v, asked %d times", res, err, asked)
		}
	}
	for _, now = range []string{"", "old"} { // deleted, or never renamed: there is no file
		if res, err := read(stale); err != nil || res.Found {
			t.Fatalf("%q: %+v %v", now, res, err)
		}
	}
	fails = errors.New("away")
	_, err := read(stale)
	if be := asBlobError(t, err); !be.Retryable {
		t.Fatalf("whether the file is missing is not known: %+v", be)
	}
}

func TestProjectWrapperProjectIDIsOnePathSegment(t *testing.T) {
	host := newStub(t, reply(http.StatusOK, `{"wrapper":{"repositoryName":"w"}}`))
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

func TestCommitIsWhatARevNames(t *testing.T) {
	ref, ctx := RepositoryRef{RepoID: uuidID, ProjectID: "qits", RepoName: "gw"}, context.Background()
	host := blobHost(t)
	got, err := gitHost(host.URL()).Commit(ctx, ref, tagRev)
	if err != nil || got != sha {
		t.Fatalf("got %q %v", got, err)
	}
	if path := host.only(t).RawPath; path != "/git/qits/gw/tree/refs%2Ftags%2F"+version {
		t.Fatalf("path = %s", path)
	}

	if got, err := gitHost(newStub(t, reply(http.StatusNotFound, "")).URL()).Commit(ctx, ref, tagRev); err != nil || got != "" {
		t.Fatalf("a tag that is gone: %q %v", got, err)
	}
	// Neither says that the tag is gone.
	for _, answer := range []http.HandlerFunc{reply(http.StatusBadGateway, ""), reply(http.StatusOK, "{}")} {
		_, err := gitHost(newStub(t, answer).URL()).Commit(ctx, ref, tagRev)
		if be := asBlobError(t, err); !be.Retryable || !strings.Contains(be.Message, tagRev) {
			t.Fatalf("%+v", be)
		}
	}
}

func TestRepositoryComponents(t *testing.T) {
	body := `{"repositories":[{"id":"r1","name":"qits-release-service","component":"qits-release"},{"id":"r2","name":"plain-repo"}]}`
	host := newStub(t, reply(http.StatusOK, body))
	got, err := gitHost(host.URL()).RepositoryComponents(context.Background(), "qits")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got["r1"] != "qits-release" || got["qits-release-service"] != "qits-release" {
		t.Fatalf("unexpected components map: %+v", got)
	}
	if _, ok := got["r2"]; ok {
		t.Fatalf("expected repo without component to be omitted, got %+v", got)
	}
}
