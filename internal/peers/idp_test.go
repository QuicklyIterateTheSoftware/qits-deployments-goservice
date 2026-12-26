package peers

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/publicgrant"
)

const clientID = "dev-qits-ci"

func idpClient(base string) *IdpServiceClient {
	return &IdpServiceClient{
		BaseURL:      base + "/idp/api/service-clients",
		ClientID:     "qits-deployments",
		ClientSecret: "this-components-own-secret",
		Attempts:     2,
		Pause:        time.Millisecond,
		Log:          quiet,
	}
}

// statuses answers each request with the next scripted (status, body), repeating the last.
func statuses(answers ...[2]any) http.HandlerFunc {
	var n atomic.Int32
	return func(w http.ResponseWriter, r *http.Request) {
		i := int(n.Add(1)) - 1
		if i >= len(answers) {
			i = len(answers) - 1
		}
		reply(answers[i][0].(int), answers[i][1].(string))(w, r)
	}
}

// --- ported from HttpIdpClientProvisionerTest ----------------------------------------------------

func TestIdpPresenceReadsTheClientIDSegmentWithAGet(t *testing.T) {
	idp := newStub(t, reply(http.StatusOK, `{"source":"database"}`))
	present, err := idpClient(idp.URL()).Exists(context.Background(), clientID)
	if err != nil || !present {
		t.Fatalf("got %v %v", present, err)
	}
	req := idp.only(t)
	if req.Method != http.MethodGet || req.RawPath != "/idp/api/service-clients/"+clientID {
		t.Fatalf("request = %s %s", req.Method, req.RawPath)
	}
	if req.Header.Get("Accept") != "application/json" || req.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("headers = %v", req.Header)
	}
}

func TestIdpPresenceStatusMap(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		status int
		body   string
		want   bool
	}{
		{http.StatusOK, `{"source":"both"}`, true},
		{http.StatusOK, `{"source":"database"}`, true},
		// An environment-only client is not one this component provisioned.
		{http.StatusOK, `{"source":"environment"}`, false},
		{http.StatusNotFound, ``, false},
	}
	for _, c := range cases {
		idp := newStub(t, reply(c.status, c.body))
		got, err := idpClient(idp.URL()).Exists(ctx, clientID)
		if err != nil || got != c.want {
			t.Fatalf("%d %s: got %v %v", c.status, c.body, got, err)
		}
	}
	// An unexpected status is a refusal naming the client.
	idp := newStub(t, reply(http.StatusForbidden, ""))
	_, err := idpClient(idp.URL()).Exists(ctx, clientID)
	requireErrContains(t, err, clientID, "403")
	idp.only(t)

	idp = newStub(t, reply(http.StatusOK, "not json"))
	if _, err := idpClient(idp.URL()).Exists(ctx, clientID); err == nil {
		t.Fatal("a malformed presence answer is a failure")
	}
}

func TestIdpCreatePostsToTheBareCollectionWithTheClientIDInTheBody(t *testing.T) {
	idp := newStub(t, reply(http.StatusCreated, `{"secret":"a-fresh-secret"}`))
	secret, conflict, err := idpClient(idp.URL()).Create(context.Background(), clientID)
	if err != nil || conflict || secret != "a-fresh-secret" {
		t.Fatalf("got %q %v %v", secret, conflict, err)
	}
	req := idp.only(t)
	if req.Method != http.MethodPost || req.RawPath != "/idp/api/service-clients" || req.Body != `{"clientId":"`+clientID+`"}` {
		t.Fatalf("request = %+v", req)
	}
}

func TestIdpCreateOnA409IsAConflictWithNoRetry(t *testing.T) {
	idp := newStub(t, reply(http.StatusConflict, ""))
	secret, conflict, err := idpClient(idp.URL()).Create(context.Background(), clientID)
	if err != nil || !conflict || secret != "" {
		t.Fatalf("got %q %v %v", secret, conflict, err)
	}
	idp.only(t)
}

func TestIdpA4xxOtherThanTheKnownOnesIsNeverRetried(t *testing.T) {
	idp := newStub(t, reply(http.StatusBadRequest, "bad"))
	_, conflict, err := idpClient(idp.URL()).Create(context.Background(), clientID)
	if conflict {
		t.Fatal("a 400 is not a conflict")
	}
	requireErrContains(t, err, "400", clientID)
	idp.only(t)
}

func TestIdpRotatePostsToTheClientsOwnSecretSubPath(t *testing.T) {
	idp := newStub(t, reply(http.StatusOK, `{"secret":"a-rotated-secret"}`))
	secret, found, err := idpClient(idp.URL()).Rotate(context.Background(), clientID)
	if err != nil || !found || secret != "a-rotated-secret" {
		t.Fatalf("got %q %v %v", secret, found, err)
	}
	req := idp.only(t)
	if req.Method != http.MethodPost || req.RawPath != "/idp/api/service-clients/"+clientID+"/secret" {
		t.Fatalf("request = %s %s", req.Method, req.RawPath)
	}
}

func TestIdpRotateAnswers(t *testing.T) {
	ctx := context.Background()
	idp := newStub(t, reply(http.StatusNotFound, ""))
	secret, found, err := idpClient(idp.URL()).Rotate(ctx, clientID)
	if err != nil || found || secret != "" {
		t.Fatalf("404: %q %v %v", secret, found, err)
	}
	idp.only(t)

	idp = newStub(t, reply(http.StatusConflict, ""))
	_, _, err = idpClient(idp.URL()).Rotate(ctx, clientID)
	requireErrContains(t, err, "409")

	idp = newStub(t, reply(http.StatusOK, `{"secret":""}`))
	if _, _, err := idpClient(idp.URL()).Rotate(ctx, clientID); err == nil {
		t.Fatal("an empty rotated secret is refused")
	}
}

func TestIdpEveryCallCarriesThisComponentsOwnPairAsBasicAuth(t *testing.T) {
	idp := newStub(t, reply(http.StatusOK, `{"source":"both"}`))
	if _, err := idpClient(idp.URL()).Exists(context.Background(), clientID); err != nil {
		t.Fatal(err)
	}
	header := idp.only(t).Header.Get("Authorization")
	if !strings.HasPrefix(header, "Basic ") {
		t.Fatalf("header = %q", header)
	}
	decoded, _ := base64.StdEncoding.DecodeString(strings.TrimPrefix(header, "Basic "))
	if string(decoded) != "qits-deployments:this-components-own-secret" {
		t.Fatalf("decoded = %q", decoded)
	}
}

// Divergence from Java: with no own pair Java sent "Basic Og==" (an empty pair); Go refuses
// before any request is made. Asserted here as the Go behaviour.
func TestIdpAnAbsentOwnPairSendsNoRequest(t *testing.T) {
	idp := newStub(t, nil)
	for _, c := range []*IdpServiceClient{
		{BaseURL: idp.URL(), ClientSecret: "s"},
		{BaseURL: idp.URL(), ClientID: "id", ClientSecret: "  "},
	} {
		_, err := c.Exists(context.Background(), clientID)
		requireErrContains(t, err, "credentials are not configured")
	}
	if n := len(idp.requests()); n != 0 {
		t.Fatalf("requests = %d", n)
	}
}

func TestIdpA5xxIsRetriedWithinTheBudgetAndThenGivesUp(t *testing.T) {
	idp := newStub(t, reply(http.StatusServiceUnavailable, ""))
	_, err := idpClient(idp.URL()).Exists(context.Background(), clientID)
	requireErrContains(t, err, "503")
	if n := len(idp.requests()); n != 2 {
		t.Fatalf("the attempts budget is spent in full: %d", n)
	}
}

func TestIdpAFailureThenASuccessWithinTheBudgetSucceeds(t *testing.T) {
	idp := newStub(t, statuses([2]any{http.StatusInternalServerError, ""}, [2]any{http.StatusOK, `{"source":"database"}`}))
	present, err := idpClient(idp.URL()).Exists(context.Background(), clientID)
	if err != nil || !present {
		t.Fatalf("got %v %v", present, err)
	}
	if n := len(idp.requests()); n != 2 {
		t.Fatalf("requests = %d", n)
	}
}

func TestIdpZeroBudgetTakesTheDefaults(t *testing.T) {
	// Attempts and Pause left zero take the defaults (2 attempts, 1 s); a first answer that lands
	// spends neither, so nothing waits here.
	idp := newStub(t, reply(http.StatusNoContent, ""))
	c := idpClient(idp.URL())
	c.Attempts, c.Pause, c.HTTP = 0, 0, nil
	if err := c.Delete(context.Background(), clientID); err != nil {
		t.Fatal(err)
	}
	idp.only(t)
}

func TestIdpTransportFailuresAreRetriedAndReported(t *testing.T) {
	ctx := context.Background()
	_, err := idpClient(deadURL(t)).Exists(ctx, clientID)
	if err == nil {
		t.Fatal("an unreachable idp is a failure")
	}
	// A body cut short counts as a failed attempt.
	idp := newStub(t, truncated)
	if _, err := idpClient(idp.URL()).Exists(ctx, clientID); err == nil {
		t.Fatal("a truncated answer is a failure")
	}
	if n := len(idp.requests()); n != 2 {
		t.Fatalf("each truncated answer spent an attempt: %d", n)
	}
	// An unbuildable URL fails at once.
	if _, err := idpClient(badURL).Exists(ctx, clientID); err == nil {
		t.Fatal("unbuildable URL")
	}
}

func TestIdpACancelledWaitBetweenAttemptsEndsTheCall(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	idp := newStub(t, func(w http.ResponseWriter, _ *http.Request) {
		cancel() // the caller leaves while the first attempt is answered
		w.WriteHeader(http.StatusBadGateway)
	})
	c := idpClient(idp.URL())
	c.Pause = time.Minute
	if _, err := c.Exists(ctx, clientID); err != context.Canceled {
		t.Fatalf("err = %v", err)
	}
}

func TestIdpRefusesAnInvalidClientIDWithoutARequest(t *testing.T) {
	idp := newStub(t, nil)
	c := idpClient(idp.URL())
	ctx := context.Background()
	for _, bad := range []string{"", "Dev", "-x", "a/b", strings.Repeat("a", 129)} {
		if _, err := c.Exists(ctx, bad); err == nil {
			t.Fatalf("Exists(%q)", bad)
		}
		if _, _, err := c.Create(ctx, bad); err == nil {
			t.Fatalf("Create(%q)", bad)
		}
		if _, _, err := c.Rotate(ctx, bad); err == nil {
			t.Fatalf("Rotate(%q)", bad)
		}
		if err := c.Delete(ctx, bad); err == nil {
			t.Fatalf("Delete(%q)", bad)
		}
	}
	if n := len(idp.requests()); n != 0 {
		t.Fatalf("requests = %d", n)
	}
}

func TestIdpSecretValidation(t *testing.T) {
	ctx := context.Background()
	for name, body := range map[string]string{
		"empty":             `{"secret":""}`,
		"control character": `{"secret":"bad\u0007value"}`,
		"delete character":  `{"secret":"bad\u007fvalue"}`,
		"over the column":   `{"secret":"` + strings.Repeat("x", 129) + `"}`,
		"not json":          `secret`,
	} {
		idp := newStub(t, reply(http.StatusCreated, body))
		_, _, err := idpClient(idp.URL()).Create(ctx, clientID)
		if err == nil {
			t.Fatalf("%s: refused", name)
		}
		// The value itself is never echoed.
		if strings.Contains(err.Error(), "bad") || strings.Contains(err.Error(), "xxxx") {
			t.Fatalf("%s: secret echoed: %v", name, err)
		}
	}
	idp := newStub(t, reply(http.StatusCreated, `{"secret":"perfectly-fine-32-hex"}`))
	if secret, _, err := idpClient(idp.URL()).Create(ctx, clientID); err != nil || secret != "perfectly-fine-32-hex" {
		t.Fatalf("verbatim: %q %v", secret, err)
	}
}

func TestIdpDeleteAnswers(t *testing.T) {
	ctx := context.Background()
	for _, status := range []int{http.StatusNoContent, http.StatusOK, http.StatusNotFound} {
		idp := newStub(t, reply(status, ""))
		if err := idpClient(idp.URL()).Delete(ctx, clientID); err != nil {
			t.Fatalf("%d: %v", status, err)
		}
		req := idp.only(t)
		if req.Method != http.MethodDelete || req.RawPath != "/idp/api/service-clients/"+clientID || !strings.HasPrefix(req.Header.Get("Authorization"), "Basic ") {
			t.Fatalf("%d: request = %+v", status, req)
		}
	}
	idp := newStub(t, reply(http.StatusInternalServerError, ""))
	err := idpClient(idp.URL()).Delete(ctx, clientID)
	requireErrContains(t, err, clientID, "500")
	if n := len(idp.requests()); n != 2 {
		t.Fatalf("the budget is spent before giving up: %d", n)
	}
	idp = newStub(t, reply(http.StatusConflict, ""))
	requireErrContains(t, idpClient(idp.URL()).Delete(ctx, clientID), "409")
	if err := idpClient(deadURL(t)).Delete(ctx, clientID); err == nil {
		t.Fatal("unreachable")
	}
}

func TestIdpCreateAndRotateTransportErrors(t *testing.T) {
	ctx := context.Background()
	if _, _, err := idpClient(deadURL(t)).Create(ctx, clientID); err == nil {
		t.Fatal("create unreachable")
	}
	if _, _, err := idpClient(deadURL(t)).Rotate(ctx, clientID); err == nil {
		t.Fatal("rotate unreachable")
	}
}

// Ported from EdgeBreakGlassTest.anIdpProvisioningTheEdgeAnswers503ForReachesTheInternalAddress.
func TestIdpProvisioningTheEdgeRefusesReachesTheInternalAddress(t *testing.T) {
	edge := newStub(t, reply(http.StatusServiceUnavailable, ""))
	internal := newStub(t, reply(http.StatusCreated, `{"secret":"s3cret"}`))
	c := idpClient(edge.URL())
	c.Attempts = 1
	c.Environment = "dev"
	c.HTTP = redirecting(map[string]string{"dev-qits-idp:8080": internal.host()})

	secret, _, err := c.Create(context.Background(), clientID)
	if err != nil || secret != "s3cret" {
		t.Fatalf("got %q %v", secret, err)
	}
	second := internal.only(t)
	if second.Method != http.MethodPost || second.RawPath != "/idp/api/service-clients" ||
		second.Body != `{"clientId":"dev-qits-ci"}` || !strings.HasPrefix(second.Header.Get("Authorization"), "Basic ") {
		t.Fatalf("internal request = %+v", second)
	}
}

// --- qits-5263 -----------------------------------------------------------------------------------

func TestIdpPutsWhatAServiceMayPublish(t *testing.T) {
	idp := newStub(t, reply(http.StatusOK, `{}`))
	grant := publicgrant.Grant{Host: "nodes.public.example.org", Paths: []publicgrant.Path{{Path: "/join", Access: "open"}}}
	if err := idpClient(idp.URL()).PutPublicEndpoints(context.Background(), clientID, grant); err != nil {
		t.Fatal(err)
	}
	req := idp.only(t)
	if req.Method != http.MethodPut || req.RawPath != "/idp/api/service-clients/"+clientID+"/public-endpoints" ||
		req.Body != `{"host":"nodes.public.example.org","issuer":false,"paths":[{"path":"/join","access":"open","cookies":[]}]}` {
		t.Fatalf("request = %+v", req)
	}
	idp = newStub(t, reply(http.StatusOK, `{}`))
	if err := idpClient(idp.URL()).PutPublicEndpoints(context.Background(), clientID, publicgrant.Grant{}); err != nil {
		t.Fatal(err)
	}
	if got := idp.only(t).Body; got != `{"host":"","issuer":false,"paths":[]}` {
		t.Fatalf("cleared with %s", got)
	}
}

func TestIdpWithoutTheRouteIsToldFromAMissingClient(t *testing.T) {
	ctx := context.Background()
	for _, status := range []int{http.StatusNotFound, http.StatusMethodNotAllowed} {
		idp := newStub(t, statuses([2]any{status, ""}, [2]any{http.StatusOK, `{"source":"database"}`}))
		if err := idpClient(idp.URL()).PutPublicEndpoints(ctx, clientID, publicgrant.Grant{}); !errors.Is(err, ErrNoPublicEndpoints) {
			t.Fatalf("%d: %v", status, err)
		}
	}
	idp := newStub(t, reply(http.StatusNotFound, ""))
	err := idpClient(idp.URL()).PutPublicEndpoints(ctx, clientID, publicgrant.Grant{})
	if errors.Is(err, ErrNoPublicEndpoints) {
		t.Fatal("the client is what is missing")
	}
	requireErrContains(t, err, "no service client", clientID)
	idp = newStub(t, reply(http.StatusForbidden, ""))
	requireErrContains(t, idpClient(idp.URL()).PutPublicEndpoints(ctx, clientID, publicgrant.Grant{}), "403", clientID)
	idp.only(t)
}

func TestIdpListsWhatIsStated(t *testing.T) {
	idp := newStub(t, reply(http.StatusOK, `[{"clientId":"a","source":"database"},{"clientId":"b","publicEndpoints":null,"serviceProject":"nodes"},`+
		`{"clientId":"c","publicEndpoints":{"host":"h","issuer":true,"paths":[{"path":"/join","access":"key","cookies":["s"]}],"later":1}}]`))
	got, err := idpClient(idp.URL()).Statements(context.Background())
	if err != nil || len(got) != 3 || !got["a"].PublicEndpoints.Empty() || got["a"].Project != "" || !got["b"].PublicEndpoints.Empty() || got["b"].Project != "nodes" ||
		!got["c"].PublicEndpoints.Equal(publicgrant.Grant{Host: "h", Issuer: true, Paths: []publicgrant.Path{{Path: "/join", Access: "key", Cookies: []string{"s"}}}}) {
		t.Fatalf("%+v %v", got, err)
	}
	if req := idp.only(t); req.Method != http.MethodGet || req.RawPath != "/idp/api/service-clients" {
		t.Fatalf("request = %+v", req)
	}
	idp = newStub(t, reply(http.StatusForbidden, ""))
	_, err = idpClient(idp.URL()).Statements(context.Background())
	requireErrContains(t, err, "403")
}

// --- qits-5401 -----------------------------------------------------------------------------------

func TestIdpPutsTheProjectOfAService(t *testing.T) {
	ctx := context.Background()
	idp := newStub(t, reply(http.StatusOK, `{}`))
	if err := idpClient(idp.URL()).PutServiceProject(ctx, clientID, "nodes"); err != nil {
		t.Fatal(err)
	}
	if req := idp.only(t); req.Method != http.MethodPut || req.RawPath != "/idp/api/service-clients/"+clientID+"/service-project" || req.Body != `{"project":"nodes"}` {
		t.Fatalf("request = %+v", req)
	}
	idp = newStub(t, statuses([2]any{http.StatusNotFound, ""}, [2]any{http.StatusOK, `{"source":"database"}`}))
	if err := idpClient(idp.URL()).PutServiceProject(ctx, clientID, "nodes"); !errors.Is(err, ErrNoServiceProject) {
		t.Fatalf("an old idp: %v", err)
	}
	idp = newStub(t, reply(http.StatusForbidden, ""))
	requireErrContains(t, idpClient(idp.URL()).PutServiceProject(ctx, clientID, "nodes"), "service project", "403", clientID)
	if err := idpClient(idp.URL()).PutServiceProject(ctx, "No Client", "nodes"); err == nil {
		t.Fatal("an invalid client id was sent")
	}
}
