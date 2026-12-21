package settings

// Ported from SettingsRenameTest: CopyForRename and Retire, the two settings-side steps of a
// rename cutover (qits-4310).

import (
	"context"
	"slices"
	"testing"
)

func renameFixture(t *testing.T) (*Service, func(app, env, key, value string, secret bool), func(app, env string) map[string]SettingDTO) {
	t.Helper()
	s := &Service{Pool: openPool(t)}
	ctx := context.Background()
	writer := "test-writer"
	put := func(app, env, key, value string, secret bool) {
		t.Helper()
		if _, err := s.Put(ctx, app, env, key, &PutSettingRequest{Value: &value, Secret: &secret}, &writer); err != nil {
			t.Fatal(err)
		}
	}
	list := func(app, env string) map[string]SettingDTO {
		t.Helper()
		rows, err := s.List(ctx, app, env)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]SettingDTO{}
		for _, r := range rows {
			out[r.Key] = r
		}
		return out
	}
	return s, put, list
}

func TestCopyForRenameCopiesOnlyWhatTheSuccessorDoesNotAlreadyHave(t *testing.T) {
	s, put, list := renameFixture(t)
	put("ren-pred", "ren-dev", "A", "a-value", false)
	put("ren-pred", "ren-dev", "B", "b-secret-value", true)
	put("ren-succ", "ren-dev", "B", "own-b-value", false)

	copied, err := s.CopyForRename(context.Background(), "ren-pred", "ren-succ", "ren-dev")
	if err != nil || !slices.Equal(copied, []string{"A"}) {
		t.Fatalf("copied %v %v", copied, err)
	}
	succ := list("ren-succ", "ren-dev")
	if len(succ) != 2 {
		t.Fatalf("successor rows %v", succ)
	}
	a := succ["A"]
	if a.Value == nil || *a.Value != "a-value" || a.Secret || a.UpdatedBy == nil || *a.UpdatedBy != "rename from ren-pred" {
		t.Fatalf("copied A %+v", a)
	}
	b := succ["B"]
	if b.Value == nil || *b.Value != "own-b-value" || b.Secret || *b.UpdatedBy != "test-writer" {
		t.Fatalf("the successor's own B was touched: %+v", b)
	}
	if len(list("ren-pred", "ren-dev")) != 2 {
		t.Fatal("a copy leaves the predecessor's rows alone")
	}
}

func TestCopyPreservesTheSecretFlagOnASecretCopy(t *testing.T) {
	s, put, list := renameFixture(t)
	put("ren-secret-pred", "ren-secret-dev", "TOKEN", "super-secret", true)
	copied, err := s.CopyForRename(context.Background(), "ren-secret-pred", "ren-secret-succ", "ren-secret-dev")
	if err != nil || !slices.Equal(copied, []string{"TOKEN"}) {
		t.Fatalf("copied %v %v", copied, err)
	}
	row := list("ren-secret-succ", "ren-secret-dev")["TOKEN"]
	// The door masks a secret's value, and nothing about a copy makes it readable.
	if !row.Secret || row.Value != nil || *row.UpdatedBy != "rename from ren-secret-pred" {
		t.Fatalf("row %+v", row)
	}
}

func TestASecondRunCopiesNothing(t *testing.T) {
	s, put, list := renameFixture(t)
	put("ren-idem-pred", "ren-idempotent-dev", "A", "a", false)
	first, err1 := s.CopyForRename(context.Background(), "ren-idem-pred", "ren-idem-succ", "ren-idempotent-dev")
	second, err2 := s.CopyForRename(context.Background(), "ren-idem-pred", "ren-idem-succ", "ren-idempotent-dev")
	if err1 != nil || err2 != nil || !slices.Equal(first, []string{"A"}) || len(second) != 0 {
		t.Fatalf("first %v second %v (%v %v)", first, second, err1, err2)
	}
	if len(list("ren-idem-succ", "ren-idempotent-dev")) != 1 {
		t.Fatal("one row")
	}
}

func TestAnotherEnvironmentsRowsAreNotCopied(t *testing.T) {
	s, put, list := renameFixture(t)
	put("ren-env-pred", "ren-env-dev", "A", "dev-value", false)
	put("ren-env-pred", "ren-env-prod", "A", "prod-value", false)
	copied, err := s.CopyForRename(context.Background(), "ren-env-pred", "ren-env-succ", "ren-env-dev")
	if err != nil || !slices.Equal(copied, []string{"A"}) {
		t.Fatalf("copied %v %v", copied, err)
	}
	if len(list("ren-env-succ", "ren-env-dev")) != 1 || len(list("ren-env-succ", "ren-env-prod")) != 0 {
		t.Fatal("only this environment's rows are copied")
	}
}

func TestRenamedFromEqualToTheApplicationIsANoOp(t *testing.T) {
	s, put, _ := renameFixture(t)
	put("ren-self", "ren-self-dev", "A", "a", false)
	copied, err := s.CopyForRename(context.Background(), "ren-self", "ren-self", "ren-self-dev")
	if err != nil || len(copied) != 0 {
		t.Fatalf("copied %v %v", copied, err)
	}
}

func TestAnEmptyRenamedFromIsANoOp(t *testing.T) {
	s, _, _ := renameFixture(t)
	copied, err := s.CopyForRename(context.Background(), "", "ren-null-succ", "ren-null-dev")
	if err != nil || len(copied) != 0 {
		t.Fatalf("copied %v %v", copied, err)
	}
}

func TestRetireDeletesOnlyThatApplicationsRowsInThatEnvironment(t *testing.T) {
	s, put, list := renameFixture(t)
	put("ret-app", "ret-dev", "A", "a", false)
	put("ret-app", "ret-dev", "B", "b", true)
	put("ret-app", "ret-prod", "A", "prod-a", false)
	put("ret-other-app", "ret-dev", "A", "other", false)
	n, err := s.Retire(context.Background(), "ret-app", "ret-dev")
	if err != nil || n != 2 {
		t.Fatalf("deleted %d %v", n, err)
	}
	if len(list("ret-app", "ret-dev")) != 0 || len(list("ret-app", "ret-prod")) != 1 || len(list("ret-other-app", "ret-dev")) != 1 {
		t.Fatal("only that application's rows in that environment go")
	}
}

func TestRetireIsIdempotent(t *testing.T) {
	s, put, _ := renameFixture(t)
	put("ret-idem-app", "ret-idem-dev", "A", "a", false)
	first, err1 := s.Retire(context.Background(), "ret-idem-app", "ret-idem-dev")
	second, err2 := s.Retire(context.Background(), "ret-idem-app", "ret-idem-dev")
	if err1 != nil || err2 != nil || first != 1 || second != 0 {
		t.Fatalf("first %d second %d (%v %v)", first, second, err1, err2)
	}
}
