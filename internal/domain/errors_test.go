package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHTTPErrorConstructors(t *testing.T) {
	cases := []struct {
		err    error
		status int
		msg    string
	}{
		{BadRequest("bad"), http.StatusBadRequest, "bad"},
		{BadRequestf("bad %s %d", "x", 1), http.StatusBadRequest, "bad x 1"},
		{NotFound("gone"), http.StatusNotFound, "gone"},
		{NotFoundf("no %q", "app"), http.StatusNotFound, `no "app"`},
		{Conflict("clash"), http.StatusConflict, "clash"},
		{Conflictf("clash %d", 2), http.StatusConflict, "clash 2"},
		{BadGateway("peer"), http.StatusBadGateway, "peer"},
		{ServiceUnavailable("later"), http.StatusServiceUnavailable, "later"},
	}
	for _, c := range cases {
		var he *HTTPError
		if !errors.As(c.err, &he) {
			t.Fatalf("%v is not an HTTPError", c.err)
		}
		if he.Status != c.status || he.Message != c.msg || c.err.Error() != c.msg {
			t.Fatalf("got (%d, %q, %q), want (%d, %q)", he.Status, he.Message, c.err.Error(), c.status, c.msg)
		}
	}
}

func decodeEnvelope(t *testing.T, rec *httptest.ResponseRecorder) map[string]string {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q", ct)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body %q: %v", rec.Body.String(), err)
	}
	return body
}

func TestWriteErrorRendersTheMessageEnvelope(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		status int
		msg    string
	}{
		{"typed", NotFound("no such app"), http.StatusNotFound, "no such app"},
		{"wrapped typed", fmt.Errorf("ctx: %w", Conflict("taken")), http.StatusConflict, "taken"},
		{"typed with blank message", BadRequest(" "), http.StatusBadRequest, "Bad Request"},
		{"plain error", errors.New("db down"), http.StatusInternalServerError, "db down"},
		{"nil error", nil, http.StatusInternalServerError, "Internal Server Error"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			WriteError(rec, c.err)
			if rec.Code != c.status {
				t.Fatalf("status = %d, want %d", rec.Code, c.status)
			}
			body := decodeEnvelope(t, rec)
			if len(body) != 1 || body["message"] != c.msg {
				t.Fatalf("body = %v, want message %q", body, c.msg)
			}
		})
	}
}

func TestWriteJSON(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteJSON(rec, http.StatusCreated, map[string]string{"id": "x"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d", rec.Code)
	}
	if body := decodeEnvelope(t, rec); body["id"] != "x" {
		t.Fatalf("body = %v", body)
	}
}

func TestLabelledService(t *testing.T) {
	var bare LabelledService
	if bare.Label(LabelAppName) != "" || bare.HasLabel(LabelAppName) {
		t.Fatal("a service with no labels has none")
	}
	svc := LabelledService{Service: "dev-qits-ci", Labels: map[string]string{
		LabelAppName: "qits-ci",
		LabelTLS:     "",
	}}
	if svc.Label(LabelAppName) != "qits-ci" {
		t.Fatalf("Label = %q", svc.Label(LabelAppName))
	}
	if svc.Label(LabelEnvironment) != "" || svc.HasLabel(LabelEnvironment) {
		t.Fatal("absent label")
	}
	// Present-but-empty is present.
	if !svc.HasLabel(LabelTLS) {
		t.Fatal("an empty label is still a label")
	}
	if LabelAppName != "qits.platform.deployments.app-name" {
		t.Fatalf("label prefix drifted: %q", LabelAppName)
	}
}
