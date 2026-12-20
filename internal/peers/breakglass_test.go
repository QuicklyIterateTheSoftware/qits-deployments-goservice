package peers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

func newReq(t *testing.T, method, target, body string) *http.Request {
	t.Helper()
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, target, r)
	if err != nil {
		t.Fatal(err)
	}
	return req
}

// Ported from EdgeBreakGlassTest: the edge fails, the internal wire alias answers.
func TestBreakGlassRetriesOnceOnTheInternalAddressPreservingTheRequest(t *testing.T) {
	for _, status := range []int{http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			edge := newStub(t, reply(status, "edge says no"))
			internal := newStub(t, reply(http.StatusCreated, `{"secret":"s3cret"}`))
			bg := BreakGlass{
				Client:      redirecting(map[string]string{"dev-qits-idp:8080": internal.host()}),
				Environment: " dev ", Application: "qits-idp", Log: quiet,
			}
			req := newReq(t, http.MethodPost, edge.URL()+"/idp/api/service-clients?y=1", `{"clientId":"dev-qits-ci"}`)
			req.Header.Set("Authorization", "Basic abc")

			resp, err := bg.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != http.StatusCreated || string(body) != `{"secret":"s3cret"}` {
				t.Fatalf("the internal answer is returned: %d %s", resp.StatusCode, body)
			}
			first, second := edge.only(t), internal.only(t)
			if second.Method != http.MethodPost || second.RawPath != "/idp/api/service-clients" || second.Query != "y=1" {
				t.Fatalf("method/path/query preserved: %+v", second)
			}
			if second.Body != first.Body || second.Body != `{"clientId":"dev-qits-ci"}` {
				t.Fatalf("the same body: %q vs %q", first.Body, second.Body)
			}
			if second.Header.Get("Authorization") != "Basic abc" {
				t.Fatalf("headers preserved: %v", second.Header)
			}
		})
	}
}

func TestBreakGlassAConnectionFailureReachesTheInternalAddress(t *testing.T) {
	internal := newStub(t, reply(http.StatusOK, "ok"))
	bg := BreakGlass{
		Client:      redirecting(map[string]string{"dev-qits-githost-goservice:8080": internal.host()}),
		Environment: "dev", Application: "qits-githost-goservice",
	}
	resp, err := bg.Do(newReq(t, http.MethodGet, deadURL(t)+"/git/x/blob/main/f", ""))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if req := internal.only(t); req.RawPath != "/git/x/blob/main/f" || req.Body != "" {
		t.Fatalf("internal request = %+v", req)
	}
}

func TestBreakGlassBelievesAPeerAnswer(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusNotFound, http.StatusInternalServerError, http.StatusForbidden} {
		edge := newStub(t, reply(status, ""))
		internal := newStub(t, nil)
		bg := BreakGlass{Client: redirecting(map[string]string{"dev-app:8080": internal.host()}), Environment: "dev", Application: "app"}
		resp, err := bg.Do(newReq(t, http.MethodGet, edge.URL(), ""))
		if err != nil || resp.StatusCode != status {
			t.Fatalf("%d: got %v %v", status, resp, err)
		}
		resp.Body.Close()
		if n := len(internal.requests()); n != 0 {
			t.Fatalf("%d: no second door, got %d", status, n)
		}
	}
}

func TestBreakGlassACallAlreadyOnTheInternalAddressIsNotTriedTwice(t *testing.T) {
	internal := newStub(t, reply(http.StatusServiceUnavailable, "down"))
	// The host comparison ignores case; the dialer map holds both spellings so nothing reaches DNS.
	bg := BreakGlass{Client: redirecting(map[string]string{"dev-app:8080": internal.host(), "DEV-APP:8080": internal.host()}), Environment: "dev", Application: "app"}
	resp, err := bg.Do(newReq(t, http.MethodGet, "http://DEV-APP:8080/x", ""))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	internal.only(t)
}

func TestBreakGlassWithoutATierOrApplicationHasNoSecondDoor(t *testing.T) {
	edge := newStub(t, reply(http.StatusServiceUnavailable, ""))
	for _, bg := range []BreakGlass{{Application: "app"}, {Environment: "dev"}, {Environment: " ", Application: "app"}} {
		// A nil Client falls back to http.DefaultClient.
		resp, err := bg.Do(newReq(t, http.MethodGet, edge.URL(), ""))
		if err != nil || resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("%+v: %v %v", bg, resp, err)
		}
		resp.Body.Close()
	}
	if n := len(edge.requests()); n != 3 {
		t.Fatalf("requests = %d", n)
	}
}

func TestBreakGlassANonConnectionErrorIsReturnedAsIs(t *testing.T) {
	edge := newStub(t, nil)
	internal := newStub(t, nil)
	bg := BreakGlass{Client: redirecting(map[string]string{"dev-app:8080": internal.host()}), Environment: "dev", Application: "app"}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := newReq(t, http.MethodGet, edge.URL(), "").WithContext(ctx)
	if _, err := bg.Do(req); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if n := len(internal.requests()); n != 0 {
		t.Fatalf("a cancelled call takes no break glass, got %d", n)
	}
}

type failingBody struct{}

func (failingBody) Read([]byte) (int, error) { return 0, errors.New("body broke") }
func (failingBody) Close() error             { return nil }

func TestBreakGlassAnUnreadableBodyIsAnError(t *testing.T) {
	req := newReq(t, http.MethodPost, "http://127.0.0.1:1/", "")
	req.Body = failingBody{}
	if _, err := (BreakGlass{}).Do(req); err == nil || !strings.Contains(err.Error(), "body broke") {
		t.Fatalf("err = %v", err)
	}
}

// Ported from EdgeBreakGlassTest.theInternalAddressIsTheWireAliasOfThisTier.
func TestInternalHostIsTheWireAliasOfThisTier(t *testing.T) {
	if got := (BreakGlass{Environment: "prod", Application: "qits-githost"}).internalHost(); got != "prod-qits-githost:8080" {
		t.Fatalf("got %q", got)
	}
	if got := (BreakGlass{Environment: " dev ", Application: " qits-idp "}).internalHost(); got != "dev-qits-idp:8080" {
		t.Fatalf("trimmed: %q", got)
	}
	if got := (BreakGlass{Environment: "dev"}).internalHost(); got != "" {
		t.Fatalf("no app: %q", got)
	}
}

type timeoutErr struct{ msg string }

func (e timeoutErr) Error() string   { return e.msg }
func (e timeoutErr) Timeout() bool   { return true }
func (e timeoutErr) Temporary() bool { return true }

func TestIsConnectionClassError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"canceled", context.Canceled, false},
		{"deadline", fmt.Errorf("wrapped: %w", context.DeadlineExceeded), false},
		{"dial op", &net.OpError{Op: "dial", Err: errors.New("refused")}, true},
		{"read op", &net.OpError{Op: "read", Err: errors.New("reset")}, true},
		{"write op", &net.OpError{Op: "write", Err: errors.New("broken pipe")}, false},
		{"dial timeout", &net.OpError{Op: "dial", Err: timeoutErr{"i/o timeout"}}, true},
		{"read timeout after send", timeoutErr{"read: i/o timeout"}, false},
		{"handshake timeout", timeoutErr{"tls handshake timeout"}, true},
		{"dns", &net.DNSError{Err: "no such host", Name: "x"}, true},
		{"eof", io.EOF, true},
		{"unexpected eof", fmt.Errorf("w: %w", io.ErrUnexpectedEOF), true},
		{"url wrapping a refusal", &url.Error{Op: "Get", URL: "http://x", Err: errors.New("connection refused")}, true},
		{"url wrapping something else", &url.Error{Op: "Get", URL: "http://x", Err: errors.New("server closed idle")}, false},
		{"refused text", errors.New("connect: connection refused"), true},
		{"reset text", errors.New("read: connection reset by peer"), true},
		{"tls text", errors.New("remote error: tls: bad certificate"), true},
		{"no such host text", errors.New("lookup x: no such host"), true},
		{"other", errors.New("something else"), false},
	}
	for _, c := range cases {
		if got := isConnectionClassError(c.err); got != c.want {
			t.Fatalf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}
