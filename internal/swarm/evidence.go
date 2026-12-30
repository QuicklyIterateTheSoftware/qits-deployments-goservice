package swarm

// The evidence that a deployment which did not get healthy leaves on its row (qits-4310 item 10a). Swarm puts the
// version before back by itself, and nodes-control keeps the last failed tasks with the end of their logs. The text is
// redacted before it is kept: the row is served to every reader of the deployments list (redact.go).

import "unicode/utf8"

const (
	failedTasksKept = 3 // by nodes-control

	// Bytes kept of each section, and of the whole evidence.
	maxTaskLog   = 6 << 10 // as much as nodes-control has
	maxTaskError = 1 << 10
	maxEvidence  = 32 << 10

	truncatedMark = "[...]"
)

// head keeps the first max bytes of text, tail the last, both on a rune boundary and marked.
func head(text string, max int) string {
	if len(text) <= max {
		return text
	}
	cut := max - len(truncatedMark)
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut] + truncatedMark
}

func tail(text string, max int) string {
	if len(text) <= max {
		return text
	}
	cut := len(text) - max + len(truncatedMark)
	for cut < len(text) && !utf8.RuneStart(text[cut]) {
		cut++
	}
	return truncatedMark + text[cut:]
}
