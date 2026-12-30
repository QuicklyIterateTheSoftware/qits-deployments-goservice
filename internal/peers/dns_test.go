package peers

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

func TestTheNamesOfAServiceAtQitsDNS(t *testing.T) {
	status, body := http.StatusOK, `[
		{"fqdn":"b.x","environment":"dev","application":"b","target":"service","answers":{"zone":"A 10.0.0.9","tunnel":"A 10.0.0.9","overlay":"A 10.0.0.9, 10.0.0.9"}},
		{"fqdn":"p.x","environment":"dev","application":"b","target":"node","answers":{"zone":"A 192.0.2.1","tunnel":"A 192.0.2.1","overlay":"A 192.0.2.1"}},
		{"fqdn":"c.x","environment":"test","application":"b","target":"service","answers":{"zone":"","tunnel":"","overlay":""}}]`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.String() != "/dns/api/records?application=b" || r.Header.Get("Authorization") == "" {
			t.Errorf("%s", r.URL)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()
	c := &DNSClient{BaseURL: srv.URL + "/dns/api", Tokens: goodTokens}
	got, err := c.Records(t.Context(), "b", "dev")
	if err != nil || len(got) != 1 || got[0].FQDN != "b.x" || !got[0].Everywhere("10.0.0.9") || got[0].Everywhere("10.0.0.8") || got[0].Everywhere("") {
		t.Fatalf("%+v %v", got, err)
	}
	for _, answer := range []string{"A 10.0.0.8", "A 10.0.0.9,10.0.0.8", "SERVFAIL", "", "CNAME b.y"} {
		r := got[0]
		r.Answers.Tunnel = answer
		if r.Everywhere("10.0.0.9") {
			t.Errorf("%q in one view counts as gone over", answer)
		}
	}
	for s, b := range map[int]string{http.StatusServiceUnavailable: "not read yet", http.StatusForbidden: "{}", http.StatusOK: "null"} {
		status, body = s, b
		if _, err := c.Records(t.Context(), "b", "dev"); !domain.IsNotReached(err) {
			t.Errorf("%d: %v", s, err)
		}
	}
	if _, err := (*DNSClient)(nil).Records(t.Context(), "b", "dev"); !domain.IsNotReached(err) {
		t.Errorf("without an address: %v", err)
	}
}
