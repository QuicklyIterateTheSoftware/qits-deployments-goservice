package backups

import (
	"encoding/json"
	"slices"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
)

// EntitiesPath is the committed path of entitydocs output read from deployed releases.
const EntitiesPath = "docs/entities.json"

type entitiesDoc struct {
	FormatVersion int `json:"formatVersion"`
	Entities      []struct {
		Table                string  `json:"table"`
		BackedUp             *bool   `json:"backedUp"`
		BackupExcludedReason *string `json:"backupExcludedReason"`
	} `json:"entities"`
}

// ParseExcludedTables reads docs/entities.json and returns tables marked NotBackedUp.
// formatVersion <= 2 (or documents without backedUp markings) yield an empty list so every table
// is backed up by default.
func ParseExcludedTables(raw string) ([]apigen.BackupExcludedTable, error) {
	var doc entitiesDoc
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		return nil, err
	}
	if doc.FormatVersion <= 2 {
		return []apigen.BackupExcludedTable{}, nil
	}
	out := make([]apigen.BackupExcludedTable, 0)
	for _, e := range doc.Entities {
		if e.BackedUp == nil || *e.BackedUp {
			continue
		}
		table := strings.TrimSpace(e.Table)
		if table == "" {
			continue
		}
		schema := "public"
		if s, t, ok := strings.Cut(table, "."); ok {
			schema, table = strings.TrimSpace(s), strings.TrimSpace(t)
		}
		reason := ""
		if e.BackupExcludedReason != nil {
			reason = strings.TrimSpace(*e.BackupExcludedReason)
		}
		out = append(out, apigen.BackupExcludedTable{
			Schema: schema,
			Table:  table,
			Reason: reason,
		})
	}
	slices.SortFunc(out, func(a, b apigen.BackupExcludedTable) int {
		if c := strings.Compare(a.Schema, b.Schema); c != 0 {
			return c
		}
		return strings.Compare(a.Table, b.Table)
	})
	return out, nil
}
