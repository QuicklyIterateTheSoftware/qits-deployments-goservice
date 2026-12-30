package backups

import (
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
)

func TestParseDeclaration(t *testing.T) {
	t.Run("component opt out", func(t *testing.T) {
		raw := `
backup: false
reason: images and packages are built again from git
`
		d, err := Parse(raw, "backup.yml")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		backedUp, src, reason := d.ComponentPolicy()
		if backedUp || src != apigen.BackupPolicySourceDeclared || reason == nil || *reason != "images and packages are built again from git" {
			t.Fatalf("got backedUp=%v src=%v reason=%v", backedUp, src, reason)
		}
		dbEff := d.EffectiveDatabases()
		if dbEff.BackedUp || dbEff.Copies != nil || dbEff.Source != apigen.BackupPolicySourceDeclared || dbEff.Reason == nil {
			t.Fatalf("unexpected db policy: %+v", dbEff)
		}
		dirEff := d.EffectiveDirectory("data")
		if dirEff.BackedUp || dirEff.Copies != nil || dirEff.Source != apigen.BackupPolicySourceDeclared || dirEff.Reason == nil {
			t.Fatalf("unexpected dir policy: %+v", dirEff)
		}
	})

	t.Run("per-directory overrides and defaults", func(t *testing.T) {
		raw := `
copies: { daily: 7, weekly: 4 }
databases: true
files:
  pictures: { copies: { daily: 7, monthly: 12 } }
  thumbnails: { backup: false, reason: made again from the pictures }
`
		d, err := Parse(raw, "backup.yml")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		dbEff := d.EffectiveDatabases()
		if !dbEff.BackedUp || dbEff.Source != apigen.BackupPolicySourceDeclared || *dbEff.Copies.Daily != 7 || *dbEff.Copies.Weekly != 4 {
			t.Fatalf("unexpected db policy: %+v", dbEff)
		}
		picEff := d.EffectiveDirectory("pictures")
		if !picEff.BackedUp || picEff.Source != apigen.BackupPolicySourceDeclared || *picEff.Copies.Monthly != 12 || picEff.Copies.Weekly != nil {
			t.Fatalf("unexpected pictures policy: %+v", picEff)
		}
		thumbEff := d.EffectiveDirectory("thumbnails")
		if thumbEff.BackedUp || thumbEff.Source != apigen.BackupPolicySourceDeclared || thumbEff.Reason == nil || *thumbEff.Reason != "made again from the pictures" {
			t.Fatalf("unexpected thumbnails policy: %+v", thumbEff)
		}
		// Unnamed volume inherits component copies (declared).
		otherEff := d.EffectiveDirectory("other")
		if !otherEff.BackedUp || otherEff.Source != apigen.BackupPolicySourceDeclared || *otherEff.Copies.Daily != 7 || *otherEff.Copies.Weekly != 4 {
			t.Fatalf("unexpected unnamed volume policy: %+v", otherEff)
		}
	})

	t.Run("absent declaration defaults to 7 daily", func(t *testing.T) {
		var d Declaration
		backedUp, src, reason := d.ComponentPolicy()
		if !backedUp || src != apigen.BackupPolicySourceDefault || reason != nil {
			t.Fatalf("unexpected component policy: %v %v %v", backedUp, src, reason)
		}
		dbEff := d.EffectiveDatabases()
		if !dbEff.BackedUp || dbEff.Source != apigen.BackupPolicySourceDefault || *dbEff.Copies.Daily != 7 {
			t.Fatalf("unexpected default db policy: %+v", dbEff)
		}
		dirEff := d.EffectiveDirectory("data")
		if !dirEff.BackedUp || dirEff.Source != apigen.BackupPolicySourceDefault || *dirEff.Copies.Daily != 7 {
			t.Fatalf("unexpected default dir policy: %+v", dirEff)
		}
	})

	t.Run("refusals", func(t *testing.T) {
		cases := []struct {
			name string
			yaml string
			want string
		}{
			{"opt-out without reason", "backup: false\n", "reason"},
			{"opt-out with copies", "backup: false\nreason: x\ncopies: { daily: 7 }\n", "copies"},
			{"opt-out with databases", "backup: false\nreason: x\ndatabases: true\n", "databases"},
			{"opt-out with files", "backup: false\nreason: x\nfiles:\n  a: { backup: false, reason: y }\n", "files"},
			{"reason when backed up", "backup: true\nreason: why\n", "reason"},
			{"empty copies", "copies: {}\n", "at least one unit"},
			{"zero copies", "copies: { daily: 0 }\n", "positive integer"},
			{"negative copies", "copies: { weekly: -1 }\n", "positive integer"},
			{"unknown field", "unknown_field: 1\n", "not found"},
			{"databases false without reason", "databases: false\n", "reason"},
			{"file opt-out without reason", "files:\n  cache: { backup: false }\n", "reason"},
			{"file opt-out with copies", "files:\n  cache: { backup: false, reason: rebuildable, copies: { daily: 1 } }\n", "copies"},
			{"multi-document", "backup: true\n---\nbackup: false\n", "more than one document"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := Parse(tc.yaml, "backup.yml")
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tc.want)
				}
				if !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("expected error containing %q, got %q", tc.want, err.Error())
				}
			})
		}
	})
}

func TestParseExcludedTables(t *testing.T) {
	t.Run("formatVersion 2 ignores exclusions", func(t *testing.T) {
		raw := `{"formatVersion": 2, "entities": [{"table": "foo", "backedUp": false, "backupExcludedReason": "nope"}]}`
		got, err := ParseExcludedTables(raw)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 0 {
			t.Fatalf("expected 0 excluded tables for formatVersion 2, got %+v", got)
		}
	})

	t.Run("formatVersion 3 extracts excluded tables sorted", func(t *testing.T) {
		raw := `{
			"formatVersion": 3,
			"entities": [
				{"table": "release_step_log", "backedUp": false, "backupExcludedReason": "ephemeral logs"},
				{"table": "signing_key", "backedUp": true, "backupExcludedReason": null},
				{"table": "audit.temp_cache", "backedUp": false, "backupExcludedReason": "rebuildable"}
			]
		}`
		got, err := ParseExcludedTables(raw)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 2 {
			t.Fatalf("expected 2 excluded tables, got %+v", got)
		}
		if got[0].Schema != "audit" || got[0].Table != "temp_cache" || got[0].Reason != "rebuildable" {
			t.Fatalf("unexpected entry 0: %+v", got[0])
		}
		if got[1].Schema != "public" || got[1].Table != "release_step_log" || got[1].Reason != "ephemeral logs" {
			t.Fatalf("unexpected entry 1: %+v", got[1])
		}
	})
}
