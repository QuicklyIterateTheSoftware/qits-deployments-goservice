package nodescontrol

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type token struct{}

func (token) Token(context.Context) (string, error) { return "a-token", nil }

func TestWhatAnAnswerMeans(t *testing.T) {
	status, body := 0, ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer a-token" {
			t.Errorf("no bearer on %s", r.URL)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()
	c := New(srv.URL+"/", "", token{})
	for _, a := range []struct {
		status int
		body   string
		silent bool
	}{
		{200, `{"id":"x"}`, false},
		{200, `<html>`, true},
		{200, `{}`, true},
		{400, `{"code":"bad","message":"m"}`, false},
		{401, ``, true},
		{403, ``, false},
		{404, `404 page not found`, true},
		{404, `{"code":"unknown-service","message":"m"}`, false},
		{409, `{"code":"update-running","message":"m"}`, false},
		{429, ``, true},
		{500, ``, true},
		{503, `{"code":"swarm-away","message":"m"}`, true},
	} {
		status, body = a.status, a.body
		_, err := c.Put(context.Background(), "x", Request{})
		if Silent(err) != a.silent || (err == nil) != (a.status == 200 && !a.silent) {
			t.Errorf("%d %s: silent %v, %v", a.status, a.body, Silent(err), err)
		}
	}
	status, body = 404, `{"code":"unknown-service","message":"m"}`
	if _, found, err := c.Get(context.Background(), "x"); found || err != nil {
		t.Errorf("an unknown service: %v, %v", found, err)
	}
	if found, err := c.Remove(context.Background(), "x"); found || err != nil {
		t.Errorf("the removal of an unknown service: %v, %v", found, err)
	}
	status, body = 404, `not from nodes-control`
	if _, _, err := c.Get(context.Background(), "x"); err == nil {
		t.Error("another 404 reads as an unknown service")
	}
	srv.Close()
	if _, _, err := c.Get(context.Background(), "x"); !Silent(err) {
		t.Errorf("not reached: %v", err)
	}
}

// Docker's name for nodes-control is dialled first, and the usual one when that is not to be had.
func TestTheNameInThePrivateNetworkIsDialledFirst(t *testing.T) {
	var host string
	answer := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { host = r.Host; _, _ = w.Write([]byte(`{"id":"x"}`)) })
	srv := httptest.NewServer(answer)
	defer srv.Close()
	alias := strings.TrimPrefix(srv.URL, "http://")
	if _, found, err := New("http://nodes.invalid", alias, token{}).Get(context.Background(), "x"); err != nil || !found || host != "nodes.invalid" {
		t.Fatalf("%v %v, host %q", found, err, host)
	}
	if _, found, err := New(srv.URL, "127.0.0.1:1", token{}).Get(context.Background(), "x"); err != nil || !found {
		t.Fatalf("%v %v", found, err)
	}
}

func TestSecretsReachOnlyTheBody(t *testing.T) {
	key := Secret("hunter2")
	req := Request{RegistryLogin: &RegistryLogin{Username: "u", Password: "hunter2"}, Secrets: map[string]Secret{"A": "hunter2"},
		SecretFiles: []SecretFile{{Content: &key}}}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x"} {
		for _, v := range []any{*req.RegistryLogin, req.RegistryLogin, req.Secrets, key, errors.New(fmt.Sprint(req.Secrets))} {
			if got := fmt.Sprintf(verb, v); strings.Contains(got, "hunter2") || strings.Contains(got, "68756e74657232") {
				t.Errorf("%s of %T prints it", verb, v)
			}
		}
	}
	raw, _ := json.Marshal(req)
	if strings.Count(string(raw), "hunter2") != 3 {
		t.Errorf("the body lacks a secret: %d", strings.Count(string(raw), "hunter2"))
	}
}

// No shared networks is an answer, an answer without the list is none.
func TestAnAnswerWithoutTheListOfSharesIsNotNone(t *testing.T) {
	for body, known := range map[string]bool{`{"shares":[]}`: true, `{"shares":null}`: false, `{}`: false} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) }))
		got, err := New(srv.URL, "", token{}).Shares(context.Background())
		srv.Close()
		if len(got) != 0 || (err == nil) != known {
			t.Errorf("%s: %v, %v", body, got, err)
		}
	}
}

func TestSharePortOpenToReadsOpenAndRestrictedPorts(t *testing.T) {
	body := `{"shares":[{"node":{"id":"n1","target":"host"},"network":"qits-private","subnet":"10.231.0.0/20","ports":[443],"restrictedPorts":[{"port":5432,"nodes":[{"id":"n2","target":"workstation"}]}],"uses":[]}]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) }))
	defer srv.Close()
	got, err := New(srv.URL, "", token{}).Shares(context.Background())
	if err != nil || len(got) != 1 {
		t.Fatalf("%v, %v", got, err)
	}
	s := got[0]
	if !s.PortOpenTo(443, "n2") || !s.PortOpenTo(443, "n3") {
		t.Error("port 443 should be open to every node")
	}
	if !s.PortOpenTo(5432, "n2") {
		t.Error("port 5432 should be open to n2")
	}
	if s.PortOpenTo(5432, "n3") || s.PortOpenTo(8080, "n2") {
		t.Error("restricted or closed port opened to wrong node")
	}
}

func TestServiceDecodesTaskDeploymentAndInspectContainerLabels(t *testing.T) {
	body := `{"id":"svc-1","tasks":[{"id":"t1","wanted":"running","state":"running","image":"app:1","deployment":"dep-1"},{"id":"t2","wanted":"shutdown","state":"failed","image":"app:1","deployment":null}],"inspect":{"Spec":{"TaskTemplate":{"ContainerSpec":{"Labels":{"qits.platform.deployments.deployment":"dep-0"}}}}}}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) }))
	defer srv.Close()
	got, found, err := New(srv.URL, "", token{}).Get(context.Background(), "svc-1")
	if err != nil || !found {
		t.Fatalf("found=%v err=%v", found, err)
	}
	if len(got.Tasks) != 2 || got.Tasks[0].Deployment == nil || *got.Tasks[0].Deployment != "dep-1" || got.Tasks[1].Deployment != nil {
		t.Fatalf("tasks=%+v", got.Tasks)
	}
	if got.Inspect == nil || got.Inspect.Spec.TaskTemplate.ContainerSpec.Labels["qits.platform.deployments.deployment"] != "dep-0" {
		t.Fatalf("inspect=%+v", got.Inspect)
	}
}
