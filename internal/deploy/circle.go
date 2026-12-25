package deploy

// Circles among held deployments (qits-5209): held deployments that wait for each other's release
// requests never start by themselves, and nobody would be told. So a criterion that closes a circle is
// refused.
//
// The nodes are release requests. One is FINALIZED only once its application is deployed, so all held
// deployments of a request count as one. A request waits for another one when
//   - a held deployment of it waits for that one, or
//   - it is not released yet, and the other one, of the same repository, has a held deployment:
//     qits-release releases one request of a repository at a time, or
//   - the other one took its place.

import (
	"fmt"
	"slices"
	"strings"
)

// The states of a release request that matter here, as qits-release has them.
const (
	releaseFinalized = "FINALIZED"
	releaseWithdrawn = "WITHDRAWN"
	releaseObsolete  = "OBSOLETE"
)

// releaseStillToCome are the states in which a request still has to be released. FAILED is among them:
// it is folded and released again.
var releaseStillToCome = []string{"QUEUED", "PENDING", "FOLDED", "CONFLICTED", "SOURCE_MISSING", "REJECTED", "READY", "FAILED"}

// heldRequest is a held deployment, as far as a circle can go through it.
type heldRequest struct {
	releaseRequest string // the one it belongs to
	project        string // the slug, "" when nobody knows it
	repository     string
	waitsFor       string // the release request its criterion waits for, or ""
}

// requestFacts are what qits-release says of a release request.
type requestFacts struct {
	known        bool
	state        string
	project      string
	repository   string
	supersededBy string
}

// link is one step of a path: from waits for to.
type link struct {
	from, to string
	kind     linkKind
}

type linkKind int

const (
	linkCriterion linkKind = iota
	linkReplaced
	linkRepository
)

// circle looks for a way from target back to own, the release request of the deployment that is to
// wait for target. It answers the path, or the request whose facts it lacks to say. With neither there
// is no circle. A target that is own is one of its own, with an empty path.
func circle(held []heldRequest, facts map[string]requestFacts, own, target string) (found bool, path []link, missing string) {
	cameBy := map[string]link{}
	seen := map[string]bool{target: true}
	for queue := []string{target}; len(queue) > 0; queue = queue[1:] {
		at := queue[0]
		if at == own {
			for at != target {
				step := cameBy[at]
				path = append(path, step)
				at = step.from
			}
			slices.Reverse(path)
			return true, path, ""
		}
		f, read := facts[at]
		if !read {
			return false, nil, at
		}
		for _, next := range waitsFor(held, f, at) {
			if !seen[next.to] {
				seen[next.to] = true
				cameBy[next.to] = next
				queue = append(queue, next.to)
			}
		}
	}
	return false, nil, ""
}

// waitsFor are the requests that the request at waits for.
func waitsFor(held []heldRequest, f requestFacts, at string) []link {
	if !f.known || f.state == releaseFinalized || f.state == releaseWithdrawn {
		return nil
	}
	if f.state == releaseObsolete {
		if f.supersededBy == "" {
			return nil
		}
		return []link{{at, f.supersededBy, linkReplaced}}
	}
	var out []link
	for _, h := range held {
		if h.releaseRequest == at && h.waitsFor != "" {
			out = append(out, link{at, h.waitsFor, linkCriterion})
		}
	}
	if slices.Contains(releaseStillToCome, f.state) {
		for _, h := range held {
			if h.releaseRequest != at && h.repository == f.repository && f.repository != "" &&
				(h.project == f.project || h.project == "" || f.project == "") {
				out = append(out, link{at, h.releaseRequest, linkRepository})
			}
		}
	}
	return out
}

// circleText says in words how target comes to wait for own, which path shows.
func circleText(own, target string, path []link) string {
	if len(path) == 0 {
		return target + " is the release request of this deployment, and is FINALIZED only after it"
	}
	var b strings.Builder
	for i, l := range path {
		who := l.from
		switch {
		case i == 0:
		case path[i-1].kind == linkRepository:
			b.WriteString("; ") // "which" would be the deployment
		default:
			b.WriteString(", ")
			who = "which"
		}
		to, held := l.to, "whose deployment is held"
		if to == own {
			to, held = "this deployment", held+" here"
		}
		switch l.kind {
		case linkRepository:
			fmt.Fprintf(&b, "%s is released only after %s, %s", who, l.to, held)
		case linkReplaced:
			fmt.Fprintf(&b, "%s was replaced by %s", who, l.to)
			if l.to == own {
				b.WriteString(", the release request of this deployment")
			}
		default:
			fmt.Fprintf(&b, "%s waits for %s", who, to)
		}
	}
	return b.String()
}
