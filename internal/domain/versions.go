package domain

import (
	"strconv"
	"strings"
)

// CompareVersions compares two release version strings identically to Java's Versions.compare:
// dot-separated segments; when both are non-empty ASCII digits <= 18 chars compare as int64,
// else lexicographically; tie-break on segment count.
func CompareVersions(left, right string) int {
	if left == right {
		return 0
	}
	if left == "" {
		return -1
	}
	if right == "" {
		return 1
	}
	ls := strings.Split(left, ".")
	rs := strings.Split(right, ".")
	n := len(ls)
	if len(rs) < n {
		n = len(rs)
	}
	for i := 0; i < n; i++ {
		if ls[i] == rs[i] {
			continue
		}
		if isNumericSegment(ls[i]) && isNumericSegment(rs[i]) {
			lv, _ := strconv.ParseInt(ls[i], 10, 64)
			rv, _ := strconv.ParseInt(rs[i], 10, 64)
			if lv < rv {
				return -1
			}
			if lv > rv {
				return 1
			}
			continue
		}
		if ls[i] < rs[i] {
			return -1
		}
		return 1
	}
	if len(ls) < len(rs) {
		return -1
	}
	if len(ls) > len(rs) {
		return 1
	}
	return 0
}

// IsNewerVersion reports whether candidate is strictly newer than floor.
func IsNewerVersion(candidate, floor string) bool {
	return CompareVersions(candidate, floor) > 0
}

func isNumericSegment(s string) bool {
	if len(s) == 0 || len(s) > 18 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// ServedFloorRow is one served deployment's version, sequence, and declared rollback floor.
type ServedFloorRow struct {
	Version             string
	Seq                 int64
	RollbackFloor       string
	RollbackFloorReason string
}

// EffectiveRollbackFloor returns the rollback floor and reason of the highest served version
// (tie-breaking on highest Seq). If no rows have a non-empty version, or the highest served
// version declares no floor, both returned strings are empty.
func EffectiveRollbackFloor(rows []ServedFloorRow) (floor, reason string) {
	var best ServedFloorRow
	hasBest := false
	for _, r := range rows {
		if r.Version == "" {
			continue
		}
		if !hasBest {
			best = r
			hasBest = true
			continue
		}
		cmp := CompareVersions(r.Version, best.Version)
		if cmp > 0 || (cmp == 0 && r.Seq > best.Seq) {
			best = r
		}
	}
	if !hasBest || best.RollbackFloor == "" {
		return "", ""
	}
	return best.RollbackFloor, best.RollbackFloorReason
}
