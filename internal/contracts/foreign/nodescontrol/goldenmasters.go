// Package nodescontrol is a committed copy of the golden masters of nodes-control-goservice, project nodes.
// README.md says which release they are from, and why this is a copy.
package nodescontrol

import "embed"

// FS holds the golden-masters directory.
//
//go:embed all:golden-masters
var FS embed.FS
