// Package qitsdns is a committed copy of the golden masters of qits-dns-service. README.md says which release they are
// from, and why this is a copy.
package qitsdns

import "embed"

// FS holds the golden-masters directory.
//
//go:embed all:golden-masters
var FS embed.FS
