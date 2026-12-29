package nodescontrol

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

type noTokens struct{}

func (noTokens) Token(context.Context) (string, error) { return "t", nil }

func TestAComparisonNamesWhatGoesAndReadsWhetherThereIsRoom(t *testing.T) {
	query, room := "", ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query = r.URL.Query().Get("replaces")
		_, _ = io.WriteString(w, `{"name":"a"`+room+`}`)
	}))
	defer srv.Close()
	c := New(srv.URL, "", noTokens{})
	for _, answer := range []string{"", `,"room":null`} {
		room = answer
		if got, err := c.Compare(t.Context(), Request{}); err != nil || got.Room != nil || query != "" {
			t.Fatalf("%+v, %v, %q", got, err, query)
		}
	}
	room = `,"room":{"free":false,"code":"no-space","message":"no space available","node":"n1"}`
	got, err := c.Compare(t.Context(), Request{}, "qits_a", "b")
	if err != nil || got.Room == nil || got.Room.Free || got.Room.Why() != "no-space: no space available" || query != "qits_a,b" {
		t.Fatalf("%+v, %v, %q", got, err, query)
	}
}
