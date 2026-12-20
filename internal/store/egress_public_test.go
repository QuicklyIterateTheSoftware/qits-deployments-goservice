package store

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestEgressDeclarationsRoundTrip(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)

	if _, err := q.GetEgressDeclaration(ctx, "missing"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("missing: %v", err)
	}
	if err := q.UpsertEgressDeclaration(ctx, UpsertEgressDeclarationParams{ID: "a@1", ApplicationName: "a", Version: "1", Routes: []byte(`[{"host":"x"}]`), ReadAt: at(0)}); err != nil {
		t.Fatal(err)
	}
	if err := q.UpsertEgressDeclaration(ctx, UpsertEgressDeclarationParams{ID: "b@1", ApplicationName: "b", Version: "1", Refused: ptr("malformed"), ReadAt: at(1)}); err != nil {
		t.Fatal(err)
	}
	// Upsert on the same id replaces routes/refused/read_at.
	if err := q.UpsertEgressDeclaration(ctx, UpsertEgressDeclarationParams{ID: "a@1", ApplicationName: "a", Version: "1", Routes: []byte(`[{"host":"y"}]`), ReadAt: at(2)}); err != nil {
		t.Fatal(err)
	}
	got, err := q.GetEgressDeclaration(ctx, "a@1")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(got.Routes), `"y"`) || !got.ReadAt.Equal(at(2)) || got.Refused != nil {
		t.Fatalf("upsert did not replace: %+v", got)
	}
	list, err := q.ListEgressDeclarationsByIDs(ctx, []string{"a@1", "b@1", "c@1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 {
		t.Fatalf("want 2 declarations, got %d", len(list))
	}
	for _, d := range list {
		if d.ID == "b@1" {
			sval(t, "refused", d.Refused, "malformed")
			if d.Routes != nil {
				t.Fatalf("routes should be null: %s", d.Routes)
			}
		}
	}
}

func TestPublicDeclarationsRoundTrip(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)

	if _, err := q.GetPublicDeclaration(ctx, "missing"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("missing: %v", err)
	}
	if err := q.UpsertPublicDeclaration(ctx, UpsertPublicDeclarationParams{ID: "a@1", ApplicationName: "a", Version: "1", Claims: []byte(`[{"host":"a.example"}]`), ReadAt: at(0)}); err != nil {
		t.Fatal(err)
	}
	if err := q.UpsertPublicDeclaration(ctx, UpsertPublicDeclarationParams{ID: "b@1", ApplicationName: "b", Version: "1", Refused: ptr("nope"), ReadAt: at(1)}); err != nil {
		t.Fatal(err)
	}
	if err := q.UpsertPublicDeclaration(ctx, UpsertPublicDeclarationParams{ID: "a@1", ApplicationName: "a", Version: "1", Claims: []byte(`[]`), Refused: ptr("later"), ReadAt: at(3)}); err != nil {
		t.Fatal(err)
	}
	got, err := q.GetPublicDeclaration(ctx, "a@1")
	if err != nil {
		t.Fatal(err)
	}
	sval(t, "refused after upsert", got.Refused, "later")
	eq(t, "claims", string(got.Claims), "[]")
	list, err := q.ListPublicDeclarationsByIDs(ctx, []string{"a@1", "b@1"})
	if err != nil || len(list) != 2 {
		t.Fatalf("list: %v %v", list, err)
	}
}

func TestGrantAndClaimTablesAreSingletons(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)

	if _, err := q.GetEgressGrantTable(ctx); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("egress empty: %v", err)
	}
	if _, err := q.GetPublicClaimTable(ctx); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("public empty: %v", err)
	}
	for v := int64(1); v <= 2; v++ {
		if err := q.UpsertEgressGrantTable(ctx, UpsertEgressGrantTableParams{Version: v, ContentHash: "h", Body: []byte(`{"v":1}`), BuiltAt: at(int(v))}); err != nil {
			t.Fatal(err)
		}
		if err := q.UpsertPublicClaimTable(ctx, UpsertPublicClaimTableParams{Version: v * 10, ContentHash: "p", Body: []byte(`{"p":1}`), BuiltAt: at(int(v))}); err != nil {
			t.Fatal(err)
		}
	}
	eg, err := q.GetEgressGrantTable(ctx)
	if err != nil {
		t.Fatal(err)
	}
	eq(t, "egress id", eg.ID, "egress")
	eq(t, "egress version", eg.Version, int64(2))
	eq(t, "egress hash", eg.ContentHash, "h")
	pc, err := q.GetPublicClaimTable(ctx)
	if err != nil {
		t.Fatal(err)
	}
	eq(t, "public id", pc.ID, "public")
	eq(t, "public version", pc.Version, int64(20))
	if !pc.BuiltAt.Equal(at(2)) {
		t.Fatalf("built_at: %v", pc.BuiltAt)
	}
}

func TestPublishOwners(t *testing.T) {
	ctx := context.Background()
	q, _ := setup(t)

	for _, o := range []UpsertPublishOwnerParams{
		{ID: "o-8080", EnvironmentID: "env-a", PortKey: "8080", ApplicationName: "one", YieldedBy: "", RecordedAt: at(0)},
		{ID: "o-22", EnvironmentID: "env-a", PortKey: "22", ApplicationName: "two", YieldedBy: "", RecordedAt: at(0)},
		{ID: "o-other", EnvironmentID: "env-b", PortKey: "22", ApplicationName: "three", YieldedBy: "", RecordedAt: at(0)},
		// Same (environment, port): replaces the owner, keeps the first id.
		{ID: "o-8080-new", EnvironmentID: "env-a", PortKey: "8080", ApplicationName: "four", YieldedBy: "one", RecordedAt: at(4)},
	} {
		if err := q.UpsertPublishOwner(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
	list, err := q.ListPublishOwnersByEnvironment(ctx, "env-a")
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 {
		t.Fatalf("want 2 owners in env-a, got %+v", list)
	}
	eq(t, "ordered by port key", list[0].PortKey, "22")
	eq(t, "replaced id kept", list[1].ID, "o-8080")
	eq(t, "replaced owner", list[1].ApplicationName, "four")
	eq(t, "yielded by", list[1].YieldedBy, "one")
	if !list[1].RecordedAt.Equal(at(4)) {
		t.Fatalf("recorded_at: %v", list[1].RecordedAt)
	}

	if err := q.DeletePublishOwnerByID(ctx, "o-22"); err != nil {
		t.Fatal(err)
	}
	list, _ = q.ListPublishOwnersByEnvironment(ctx, "env-a")
	if len(list) != 1 || list[0].ID != "o-8080" {
		t.Fatalf("after delete: %+v", list)
	}
}
