package swarm

// The evidence a deployment that did not converge leaves on its row (qits-4310 item 10a, Java
// SwarmDeploymentDriver.failedTaskEvidence). Swarm reverts the spec by itself and the failed task
// goes with its logs, so the row is all anybody gets. Unlike Java, the text is redacted before it
// is kept: the row is served to every reader of the deployments list (redact.go).

import (
	"context"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	// failedTasksKept is how many of the deployed image's failed tasks a detail names, newest first.
	failedTasksKept = 3
	taskLogLines    = 100
	serviceLogLines = 200

	// Bytes kept of each section, and of the whole evidence.
	maxTaskLog    = 6 << 10
	maxTaskError  = 1 << 10
	maxTaskTable  = 4 << 10
	maxServiceLog = 8 << 10
	maxEvidence   = 32 << 10

	// taskEvidenceFormat prints one task per line. The error is free text and the one field that
	// could hold a "|", so it is last and read as the remainder of the line.
	taskEvidenceFormat = "{{.ID}}|{{.Image}}|{{.DesiredState}}|{{.CurrentState}}|{{.Error}}"

	evidenceTimeout = 20 * time.Second
	// A resolver's restore waits for the evidence, and names do not resolve meanwhile.
	resolverEvidenceTimeout = 3 * time.Second
	truncatedMark           = "[...]"
)

type taskRow struct {
	ID, Image, DesiredState, CurrentState, Error string
}

func (r taskRow) running() bool {
	return strings.HasPrefix(strings.ToLower(r.CurrentState), "running")
}

// taskRows parses taskEvidenceFormat; a line without an id, an image or a state is skipped.
func taskRows(output string) []taskRow {
	var rows []taskRow
	for _, line := range strings.Split(output, "\n") {
		p := strings.SplitN(strings.TrimSpace(line), "|", 5)
		if len(p) < 4 || strings.TrimSpace(p[0]) == "" || strings.TrimSpace(p[1]) == "" {
			continue
		}
		row := taskRow{
			ID: strings.TrimSpace(p[0]), Image: strings.TrimSpace(p[1]),
			DesiredState: strings.TrimSpace(p[2]), CurrentState: strings.TrimSpace(p[3]),
		}
		if len(p) > 4 {
			row.Error = strings.TrimSpace(p[4])
		}
		rows = append(rows, row)
	}
	return rows
}

// failedTasks picks the tasks a detail names: the deployed image's that are not running, newest
// first (`service ps` lists them so), at most failedTasksKept. Without a known image it is every
// task that is not running and not of an image a running task runs, which leaves the predecessor out.
func failedTasks(rows []taskRow, deployedImage string) []taskRow {
	runningImages := map[string]bool{}
	for _, r := range rows {
		if r.running() {
			runningImages[withoutDigest(r.Image)] = true
		}
	}
	var out []taskRow
	for _, r := range rows {
		if r.running() {
			continue
		}
		if deployedImage == "" && runningImages[withoutDigest(r.Image)] {
			continue
		}
		if deployedImage != "" && !sameImage(r.Image, deployedImage) {
			continue
		}
		if out = append(out, r); len(out) == failedTasksKept {
			break
		}
	}
	return out
}

func withoutDigest(image string) string {
	ref, _, _ := strings.Cut(strings.TrimSpace(image), "@")
	return ref
}

// sameImage reports whether a task runs the deployed image. Two pinned references compare by
// digest, because a stop-first deployment is pinned to `repo@sha256:…` and only the digest tells
// it from its predecessor. Otherwise a digest swarm resolved is dropped, and docker's `docker.io/`
// normalisation is allowed on either side.
func sameImage(task, deployed string) bool {
	_, td, tok := strings.Cut(strings.TrimSpace(task), "@")
	_, dd, dok := strings.Cut(strings.TrimSpace(deployed), "@")
	if tok && dok {
		return td == dd
	}
	t, d := withoutDigest(task), withoutDigest(deployed)
	return t == d || strings.HasSuffix(t, "/"+d) || strings.HasSuffix(d, "/"+t)
}

// failure is a verdict with the evidence the runtime still has: the deployed image's failed tasks,
// each with its own log tail, then the whole task table, then, withServiceLog, the service-wide
// tail. The failed tasks come first because the service-wide tail is mostly the predecessor's, and
// it is the first to go when the text is cut. Gathering evidence never fails: what cannot be read
// is left out. The Event has the sentence and the failed tasks only, without a line of any log.
func (d *Driver) failure(ctx context.Context, s ServiceSpec, status ConvergeStatus, sentence string, withServiceLog bool) ConvergeResult {
	if ctx.Err() != nil {
		return ConvergeResult{Status: status, Detail: sentence, Event: sentence}
	}
	each := evidenceTimeout
	if isResolverApp(s.ApplicationName, s.Access.DNSResolver, d.Cfg.ResolverApplications) {
		each = resolverEvidenceTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, 3*each)
	defer cancel()
	read := func(args ...string) (string, bool) { return d.evidence(ctx, each, args...) }
	name := s.ServiceName
	clean := d.redactor(ctx, s)

	var detail, event strings.Builder
	both := func(text string) {
		detail.WriteString(text)
		event.WriteString(text)
	}
	both(clean(sentence))
	if listed, ok := read("service", "ps", name, "--no-trunc", "--format", taskEvidenceFormat); ok {
		if failed := failedTasks(taskRows(listed), s.ImageRef); len(failed) > 0 {
			both("\nfailed tasks")
			if s.ImageRef != "" {
				both(" of " + s.ImageRef)
			}
			both(" (newest first):")
			for _, t := range failed {
				both("\n--- task " + t.ID + ": " + t.CurrentState)
				if t.Error != "" {
					both(" — " + head(clean(t.Error), maxTaskError))
				}
				out, _ := read("service", "logs", "--tail", strconv.Itoa(taskLogLines), t.ID)
				if out = tail(clean(out), maxTaskLog); out == "" {
					out = "(no output)"
				}
				detail.WriteString("\n" + out)
			}
		}
	}
	if table, ok := read("service", "ps", name, "--no-trunc"); ok && table != "" {
		detail.WriteString("\n--- all tasks:\n" + head(clean(table), maxTaskTable))
	}
	if withServiceLog {
		if out, ok := read("service", "logs", "--tail", strconv.Itoa(serviceLogLines), name); ok && out != "" {
			detail.WriteString("\n--- service log:\n" + tail(clean(out), maxServiceLog))
		}
	}
	return ConvergeResult{Status: status, Detail: head(detail.String(), maxEvidence), Event: head(event.String(), maxEvidence)}
}

// evidence runs one read of the runtime, bounded in time: a log read can wait on a node that
// does not answer, and the deploy worker is single.
func (d *Driver) evidence(ctx context.Context, limit time.Duration, args ...string) (string, bool) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	res, err := d.docker(ctx, args...)
	if err != nil || res.ExitCode != 0 {
		return "", false
	}
	// Postgres text takes neither a NUL nor invalid UTF-8, and a refused write would leave the row
	// STARTING.
	return strings.ReplaceAll(strings.ToValidUTF8(res.Combined(), "?"), "\x00", ""), true
}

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
