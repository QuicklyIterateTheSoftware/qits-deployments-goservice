package deploy

import "testing"

func TestCircle(t *testing.T) {
	open := func(project, repository string) requestFacts {
		return requestFacts{known: true, state: "READY", project: project, repository: repository}
	}
	released := func(repository string) requestFacts {
		return requestFacts{known: true, state: "RELEASED", project: "p", repository: repository}
	}
	in := func(state string, f requestFacts) requestFacts { f.state = state; return f }
	held := func(request, repository, waitsFor string) heldRequest {
		return heldRequest{releaseRequest: request, project: "p", repository: repository, waitsFor: waitsFor}
	}
	own := held("a-rr-1", "a", "")
	cases := []struct {
		name    string
		held    []heldRequest
		facts   map[string]requestFacts
		target  string
		text    string // "" is no circle
		missing string
	}{
		{name: "the own request", held: []heldRequest{own}, target: "a-rr-1",
			text: "a-rr-1 is the release request of this deployment, and is FINALIZED only after it"},
		{name: "two steps", held: []heldRequest{own, held("b-rr-1", "b", "a-rr-1")}, target: "b-rr-1",
			facts: map[string]requestFacts{"b-rr-1": released("b")},
			text:  "b-rr-1 waits for this deployment"},
		{name: "three steps", held: []heldRequest{own, held("b-rr-1", "b", "c-rr-1"), held("c-rr-1", "c", "a-rr-1")}, target: "b-rr-1",
			facts: map[string]requestFacts{"b-rr-1": released("b"), "c-rr-1": released("c")},
			text:  "b-rr-1 waits for c-rr-1, which waits for this deployment"},
		{name: "the second held deployment of a request", held: []heldRequest{own, held("b-rr-1", "b", "x-rr-1"), held("b-rr-1", "b", "a-rr-1")}, target: "b-rr-1",
			facts: map[string]requestFacts{"b-rr-1": released("b"), "x-rr-1": open("p", "x")},
			text:  "b-rr-1 waits for this deployment"},
		{name: "a later request of the own repository", held: []heldRequest{own}, target: "a-rr-2",
			facts: map[string]requestFacts{"a-rr-2": open("p", "a")},
			text:  "a-rr-2 is released only after a-rr-1, whose deployment is held here"},
		{name: "one whose release failed is released again", held: []heldRequest{own}, target: "a-rr-2",
			facts: map[string]requestFacts{"a-rr-2": in("FAILED", open("p", "a"))},
			text:  "a-rr-2 is released only after a-rr-1, whose deployment is held here"},
		{name: "one of the own repository that is released", held: []heldRequest{own}, target: "a-rr-2",
			facts: map[string]requestFacts{"a-rr-2": released("a")}},
		{name: "one of the own repository that is finalized", held: []heldRequest{own}, target: "a-rr-2",
			facts: map[string]requestFacts{"a-rr-2": in("FINALIZED", open("p", "a"))}},
		{name: "a repository of the same name in another project", held: []heldRequest{own}, target: "a-rr-2",
			facts: map[string]requestFacts{"a-rr-2": open("q", "a")}},
		{name: "a repository of the same name in a project nobody knows", held: []heldRequest{own}, target: "a-rr-2",
			facts: map[string]requestFacts{"a-rr-2": open("", "a")},
			text:  "a-rr-2 is released only after a-rr-1, whose deployment is held here"},
		{name: "a later request of a repository that waits", held: []heldRequest{own, held("b-rr-1", "b", "a-rr-1")}, target: "b-rr-2",
			facts: map[string]requestFacts{"b-rr-2": open("p", "b"), "b-rr-1": released("b")},
			text:  "b-rr-2 is released only after b-rr-1, whose deployment is held; b-rr-1 waits for this deployment"},
		{name: "a request that another one replaced", held: []heldRequest{own, held("b-rr-1", "b", "c-rr-1")}, target: "b-rr-1",
			facts: map[string]requestFacts{"b-rr-1": released("b"), "c-rr-1": {known: true, state: "OBSOLETE", supersededBy: "a-rr-1"}},
			text:  "b-rr-1 waits for c-rr-1, which was replaced by a-rr-1, the release request of this deployment"},
		{name: "a finalized request waits for nothing", held: []heldRequest{own, held("b-rr-1", "b", "a-rr-1")}, target: "b-rr-1",
			facts: map[string]requestFacts{"b-rr-1": in("FINALIZED", released("b"))}},
		{name: "one that nobody knows waits for nothing", held: []heldRequest{own, held("b-rr-1", "b", "a-rr-1")}, target: "b-rr-1",
			facts: map[string]requestFacts{"b-rr-1": {}}},
		{name: "a circle of others", held: []heldRequest{own, held("b-rr-1", "b", "c-rr-1"), held("c-rr-1", "c", "b-rr-1")}, target: "b-rr-1",
			facts: map[string]requestFacts{"b-rr-1": released("b"), "c-rr-1": released("c")}},
		{name: "facts that lack", held: []heldRequest{own, held("b-rr-1", "b", "c-rr-1")}, target: "b-rr-1",
			facts: map[string]requestFacts{"b-rr-1": released("b")}, missing: "c-rr-1"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			found, path, missing := circle(c.held, c.facts, "a-rr-1", c.target)
			if found != (c.text != "") || missing != c.missing {
				t.Fatalf("found %v, path %v, missing %q", found, path, missing)
			}
			if found && circleText("a-rr-1", c.target, path) != c.text {
				t.Fatalf("text %q, want %q", circleText("a-rr-1", c.target, path), c.text)
			}
		})
	}
}
