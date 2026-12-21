package swarm

// Ported from SwarmDeploymentDriverTest's rollback evidence cases (qits-4310 item 10a), with the
// redaction and the bound the Go service adds.

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

const taskQuery = "service ps dev-qits-gateway --no-trunc --format " + taskEvidenceFormat

func taskIDs(rows []taskRow) []string {
	var out []string
	for _, r := range rows {
		out = append(out, r.ID)
	}
	return out
}

func TestARollbackCarriesTheTasksAndTheLogTailBecauseTheRowIsAllAnybodyGets(t *testing.T) {
	r := newScript().on(statusQuery, ok("rollback_completed||update rolled back due to failure")).
		on("service ps", ok("dev-qits-gateway.1  Failed 2 seconds ago  task: non-zero")).
		on("service logs", ok("Failed to fetch JWKS from the idp\n"))
	got := newTestDriver(t, r).AwaitConverged(context.Background(), baseSpec(), time.Second)
	if got.Status != ConvergeRolledBack {
		t.Fatalf("got %+v", got)
	}
	for _, want := range []string{"update rolled back due to failure", "Failed 2 seconds ago", "Failed to fetch JWKS from the idp"} {
		if !strings.Contains(got.Detail, want) {
			t.Errorf("lacks %q: %s", want, got.Detail)
		}
	}
	mustContain(t, r.only(t, "service logs"), "--tail", "200")
}

func TestARollbackNamesTheFailedTaskWithItsOwnLogsBeforeTheServiceWideTail(t *testing.T) {
	r := newScript().on(statusQuery, ok("rollback_completed||update rolled back due to failure")).
		on(taskQuery, ok("gkt59599k24s|"+image+"@sha256:0123abcd|Shutdown|Failed 3 seconds ago|task: non-zero exit (1)\n"+
			"pred0000task|registry:8080/qits/qits-gateway:prev999|Running|Running 2 hours ago|\n")).
		on("service logs --tail 100 gkt59599k24s", ok("boom: cannot bind\n")).
		on("service logs --tail 200 dev-qits-gateway", ok(strings.Repeat("predecessor chatter\n", 500))).
		on("service ps", ok("dev-qits-gateway.1  Failed 3 seconds ago  task: non-zero"))
	detail := newTestDriver(t, r).AwaitConverged(context.Background(), baseSpec(), time.Second).Detail
	at := -1
	for _, want := range []string{"gkt59599k24s", "task: non-zero exit (1)", "boom: cannot bind", "Failed 3 seconds ago  task", "predecessor chatter"} {
		i := strings.Index(detail, want)
		if i <= at {
			t.Fatalf("%q at %d, after %d: %s", want, i, at, detail)
		}
		at = i
	}
	if r.count("service logs --tail 100 pred0000task") != 0 {
		t.Fatal("the predecessor is no failed task of this deployment")
	}
}

func TestTheFailedTasksAreTheDeployedImagesNotRunningOnesNewestFirstAndAtMostThree(t *testing.T) {
	img := "registry:8080/qits/app:new"
	rows := taskRows(strings.Join([]string{
		"t1|registry:8080/qits/app:old|Running|Running 2 hours ago|",
		"t2|" + img + "@sha256:aa|Shutdown|Failed 1 second ago|exit 1",
		"t3|" + img + "|Shutdown|Shutdown 5 seconds ago|",
		"t4|" + img + "|Shutdown|Failed 9 seconds ago|a | pipe in it",
		"t5|" + img + "|Shutdown|Failed 12 seconds ago|exit 1",
		"t6|registry:8080/qits/app:older|Shutdown|Shutdown 3 days ago|",
		"not a task row",
	}, "\n"))
	want := []string{"t2", "t3", "t4"}
	known := failedTasks(rows, img)
	if !slices.Equal(taskIDs(known), want) || known[2].Error != "a | pipe in it" {
		t.Fatalf("known %+v", known)
	}
	if unknown := failedTasks(rows, ""); !slices.Equal(taskIDs(unknown), want) {
		t.Fatalf("unknown %+v", unknown)
	}
	if got := failedTasks(taskRows("t1|x:1|Running|Running now|"), ""); len(got) != 0 {
		t.Fatalf("got %+v", got)
	}
	// A stop-first deployment is pinned, so only the digest tells it from its predecessor.
	pinned := taskRows("n|r/app@sha256:new|Shutdown|Failed|\no|r/app@sha256:old|Shutdown|Shutdown|")
	if got := failedTasks(pinned, "r/app@sha256:new"); !slices.Equal(taskIDs(got), []string{"n"}) {
		t.Fatalf("pinned %+v", got)
	}
}

func TestTheEvidenceKeepsNoSecretTheServiceWasHanded(t *testing.T) {
	s := baseSpec()
	s.Resources = []ResourceBinding{
		{Name: "db", Values: map[string]string{"URL": "jdbc:postgresql://db/x", "USERNAME": "gateway", "PASSWORD": "db/pass+word"}},
		{Name: "idp", Values: map[string]string{"CLIENT_ID": "dev-qits-gateway", "CLIENT_SECRET": "idp-client-secret"}},
		{Name: domain.CertificateResource, CertKey: "-----BEGIN PRIVATE KEY-----\nMIIkeyline1\n-----END PRIVATE KEY-----"},
	}
	s.ExtraEnv = map[string]string{"FLAGGED": "flagged-value", "PLAIN": "plain-value", "SOME_TOKEN": "named-token"}
	s.SecretEnvKeys = []string{"FLAGGED"}
	log := strings.Join([]string{
		"pw db/pass+word", "url db%2Fpass%2Bword", "client idp-client-secret", "key MIIkeyline1", "flag flagged-value",
		"named named-token", "old predecessor-token", "admin admin-pass", "plain-value stays", "user gateway stays",
		"jwt eyJhbGciOi.eyJzdWIi.c2ln", "tok qits_tok_AbC123", "Authorization: Bearer abcdefgh1234",
		"dsn postgres://u:hunter22@db/x", "cfg password=hunter33 next", `json {"clientSecret":"hunter44","a":1}`,
		"-----BEGIN RSA PRIVATE KEY-----", "MIIother", "-----END RSA PRIVATE KEY-----", "last line",
	}, "\n")
	r := newScript().on(statusQuery, ok("rollback_completed||x")).
		on(envQuery, ok("OLD_TOKEN=predecessor-token\nPLAIN=other")).
		on("service logs", ok(log))
	d := newTestDriver(t, r, func(c *Config) { c.PostgresAdminPass = "admin-pass" })
	detail := d.AwaitConverged(context.Background(), s, time.Second).Detail
	for _, secret := range []string{"db/pass+word", "db%2Fpass", "idp-client-secret", "MIIkeyline1", "flagged-value", "named-token",
		"predecessor-token", "admin-pass", "eyJ", "AbC123", "abcdefgh1234", "hunter", "MIIother"} {
		if strings.Contains(detail, secret) {
			t.Errorf("kept %q", secret)
		}
	}
	for _, kept := range []string{"plain-value stays", "user gateway stays", "postgres://u:***@db/x", "password=***", "last line"} {
		if !strings.Contains(detail, kept) {
			t.Errorf("lost %q: %s", kept, detail)
		}
	}
}

func TestTheEvidenceIsBoundedAndStorable(t *testing.T) {
	line := "x\x00\xff é " + strings.Repeat("y", 4000) + "\n"
	tasks := ""
	for _, id := range []string{"a", "b", "c", "d"} {
		tasks += id + "|" + image + "|Shutdown|Failed|" + strings.Repeat("e", 9000) + "\n"
	}
	r := newScript().on(statusQuery, ok("rollback_completed||x")).
		on("service ps", ok(tasks)).
		on("service logs", ok(strings.Repeat(line, 200)+"the last line"))
	detail := newTestDriver(t, r).AwaitConverged(context.Background(), baseSpec(), time.Second).Detail
	if len(detail) > maxEvidence || !utf8.ValidString(detail) || strings.Contains(detail, "\x00") {
		t.Fatalf("%d bytes, valid %v", len(detail), utf8.ValidString(detail))
	}
	if n := strings.Count(detail, "the last line"); n < failedTasksKept {
		t.Fatalf("each task keeps the end of its log, got %d", n)
	}
	if !utf8.ValidString(tail("ééééééé", 8)) || !utf8.ValidString(head("ééééééé", 8)) {
		t.Fatal("a cut falls between runes")
	}
}

func TestEvidenceThatCannotBeReadLeavesTheSentence(t *testing.T) {
	r := newScript().on(statusQuery, ok("rollback_completed||")).on("service ps", fail("rpc error")).on("service logs", runErr("exec"))
	if got := newTestDriver(t, r).AwaitConverged(context.Background(), baseSpec(), time.Second); got.Detail != "the successor never went healthy" {
		t.Fatalf("got %+v", got)
	}
}
