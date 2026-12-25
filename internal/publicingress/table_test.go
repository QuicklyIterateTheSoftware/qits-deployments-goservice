package publicingress

import (
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
)

// qits-5197: each endpoint has its access, each host the principals that issue download keys. Nested
// paths of one application may have another access each: the ingress takes the longest.
func TestTheTableHasTheAccessOfEachPathAndTheIssuersOfEachHost(t *testing.T) {
	served := []endpoints.Shown{
		{EnvironmentName: "dev", ProjectSlug: "nodes", ApplicationName: "nodes-control", Kind: "https", Target: "/join/sh", Access: "key", Issuer: true},
		{EnvironmentName: "dev", ProjectSlug: "nodes", ApplicationName: "nodes-control", Kind: "https", Target: "/join", Cookies: []string{"state"}, Access: "open", Issuer: true},
		{EnvironmentName: "dev", ProjectSlug: "nodes", ApplicationName: "nodes-control", Kind: "https", Target: "/join/nodes-agent", Access: "key", Issuer: true},
		{EnvironmentName: "dev", ProjectSlug: "nodes", ApplicationName: "docs", Kind: "https", Target: "/docs"}, // from before: open
		{EnvironmentName: "dev", ProjectSlug: "shop", ApplicationName: "shop", Kind: "https", Target: "/cart", Access: "key"},
	}
	body, _ := tableOf(served, "example.org").Encode()
	want := `{"version":1,"hosts":[` +
		`{"host":"nodes.public.example.org","project":"nodes","endpoints":[` +
		`{"path":"/docs","principal":"application:docs","application":"docs","environment":"dev","cookies":[],"access":"open"},` +
		`{"path":"/join","principal":"application:nodes-control","application":"nodes-control","environment":"dev","cookies":["state"],"access":"open"},` +
		`{"path":"/join/nodes-agent","principal":"application:nodes-control","application":"nodes-control","environment":"dev","cookies":[],"access":"key"},` +
		`{"path":"/join/sh","principal":"application:nodes-control","application":"nodes-control","environment":"dev","cookies":[],"access":"key"}` +
		`],"issuers":["application:nodes-control"]},` +
		`{"host":"shop.public.example.org","project":"shop","endpoints":[` +
		`{"path":"/cart","principal":"application:shop","application":"shop","environment":"dev","cookies":[],"access":"key"}` +
		`],"issuers":[]}]}`
	if body != want {
		t.Fatalf("the table is\n%s\nwant\n%s", body, want)
	}
}

func TestANarrowerAccessOrALostIssuerTakesAway(t *testing.T) {
	table := func(access string, issuers ...string) Table {
		return Table{Version: 1, Hosts: []HostEntries{{Host: "h", Project: "p", Issuers: append([]string{}, issuers...),
			Endpoints: []Entry{{Path: "/join", Principal: "application:a", Application: "a", Environment: "dev", Cookies: []string{}, Access: access}}}}}
	}
	for name, c := range map[string]struct {
		have, want Table
		takes      bool
	}{
		"nothing changes":                    {table("open", "application:a"), table("open", "application:a"), false},
		"open becomes key":                   {table("open"), table("key"), true},
		"key becomes open":                   {table("key"), table("open"), false},
		"an issuer is gone":                  {table("open", "application:a"), table("open"), true},
		"an issuer comes":                    {table("open"), table("open", "application:a"), false},
		"a table from before":                {table(""), table("open"), false},
		"from before, then key":              {table(""), table("key"), true},
		"the path is gone":                   {table("key"), Table{Version: 1, Hosts: []HostEntries{}}, true},
		"a new key path within an open one":  {table("open"), withSh(table("open"), "key"), true},
		"a new open path within an open one": {table("open"), withSh(table("open"), "open"), false},
		"a new key path within a key one":    {table("key"), withSh(table("key"), "key"), false},
		"a new key path elsewhere":           {table("open"), withPath(table("open"), "/joined", "key"), false},
	} {
		if got := takesAway(c.have, c.want); got != c.takes {
			t.Errorf("%s: takes away %v, want %v", name, got, c.takes)
		}
	}
}

func withSh(t Table, access string) Table { return withPath(t, "/join/sh", access) }

func withPath(t Table, path, access string) Table {
	t.Hosts[0].Endpoints = append(t.Hosts[0].Endpoints, Entry{Path: path, Principal: "application:a", Application: "a", Environment: "dev", Cookies: []string{}, Access: access})
	return t
}
