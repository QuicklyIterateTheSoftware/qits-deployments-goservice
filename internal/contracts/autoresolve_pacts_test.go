package contracts_test

// What a held deployment waits for (qits-5209): a release request of any project, and a toggle. Their
// values are read, and an event of their owner says when. How toggles are read is contracts.TogglesPact;
// its slug is the one that qits-toggles always declares, and this service reads any.

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-integrations-golib/contracts"
	releasegoldenmasters "qits.wohlben.eu/qits-release-golden-masters"
	togglesgoldenmasters "qits.wohlben.eu/qits-toggles-golden-masters"

	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
)

// waitedForRequestsPact is the read of a release request that a held deployment waits for: one that is
// FINALIZED, and the code of the 404 that ends the criterion, bound exactly. No recording has a
// successor, so supersededByQualifiedId is not bound; TestTargetReadsARequestOfAnyRepository has it.
func waitedForRequestsPact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, anyRepository{releasegoldenmasters.FS}, "qits-release-service")
	target := func(trigger contracts.Trigger, state string, exists bool, consumes, exact []string) contracts.GoldenRow {
		return contracts.GoldenRow{
			Trigger: trigger, State: state, OperationID: "getReleaseRequest", Variant: state,
			Client: "internal/peers.ReleaseClient.get", Consumes: consumes, Exact: exact,
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				c := &peers.ReleaseClient{BaseURL: base + "/release/api", Tokens: pactToken{}}
				got, known, err := c.Target(ctx, op.Params["requestId"])
				if err == nil && (known != exists || exists && (got.State != "FINALIZED" || len(got.Branches) == 0 || got.ProjectSlug == "" || got.RepoName == "")) {
					err = fmt.Errorf("the release request reads %+v, known: %v", got, known)
				}
				return err
			},
		}
	}
	var rows []contracts.GoldenRow
	for _, trigger := range []contracts.Trigger{contracts.OnOperation("setAutoResolve"), contracts.OnEvent("ReleaseRequestStateChanged")} {
		rows = append(rows,
			target(trigger, "a merged release request", true, []string{
				"request.qualifiedId", "request.state", "request.sources[].name", "request.projectSlug", "request.repoName",
			}, []string{"request.state"}),
			target(trigger, "no release request with the given id", false, []string{"code"}, []string{"code"}),
		)
	}
	return gm.Pact(t, pactConsumer, nil, rows...)
}

// anyRepository is the golden masters with the path that peers.ReleaseClient.Target asks: "-" in place
// of the repository, which the recordings name. The kit holds the sent path to the recorded one.
type anyRepository struct{ fs.FS }

func (f anyRepository) ReadFile(name string) ([]byte, error) {
	raw, err := fs.ReadFile(f.FS, name)
	return []byte(strings.ReplaceAll(string(raw), `/repositories/{repoId}/release-requests/{requestId}"`,
		`/repositories/-/release-requests/{requestId}"`)), err
}

// waitedForChangesPact is what pd-auto-resolve reads of ReleaseRequestStateChanged: which request it
// is. The recording is the one that ends in FINALIZED.
func waitedForChangesPact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, releasegoldenmasters.FS, "qits-release-service")
	return gm.EventPact(t, pactConsumer, contracts.GoldenEvent{
		Event: "ReleaseRequestStateChanged", Scenario: "release", Occurrence: 2, Listener: bus.ConsumerAutoResolve,
		Consumes: []string{"releaseRequestQualifiedId"},
		Handle:   handleChange(t, "ReleaseRequestStateChanged"),
	})
}

// togglesChangePact is what it reads of ToggleChanged: which toggle it is, whatever changed it.
func togglesChangePact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, togglesgoldenmasters.FS, "qits-toggles-service")
	event := func(e contracts.GoldenEvent) contracts.GoldenEvent {
		e.Event, e.Listener, e.Consumes, e.Handle = "ToggleChanged", bus.ConsumerAutoResolve, []string{"slug"}, handleChange(t, "ToggleChanged")
		return e
	}
	return gm.EventPact(t, pactConsumer,
		event(contracts.GoldenEvent{State: "a toggle is declared, asked by an admin", OperationID: "putToggleRules"}),
		event(contracts.GoldenEvent{Scenario: "a-time-rule-reaches-its-instant"}),
		event(contracts.GoldenEvent{Scenario: "a-toggle-is-deleted"}),
	)
}

// handleChange gives the payload to pd-auto-resolve and fails unless it handed one name on.
func handleChange(t *testing.T, name string) func(context.Context, []byte) error {
	return func(ctx context.Context, payload []byte) error {
		got := &releasesSeen{}
		if err := handleSubscriber(t, bus.ConsumerAutoResolve, name, got)(ctx, payload); err != nil {
			return err
		}
		if len(got.changed) != 1 || got.changed[0] == "" {
			return fmt.Errorf("the criteria were told of %v", got.changed)
		}
		return nil
	}
}

// Every recorded event of the two names, whole, reaches the criteria under the name in its payload.
func TestTheRecordedChangesReachTheCriteria(t *testing.T) {
	for _, c := range []struct {
		event, field string
		masters      fs.FS
	}{
		{"ReleaseRequestStateChanged", "releaseRequestQualifiedId", releasegoldenmasters.FS},
		{"ToggleChanged", "slug", togglesgoldenmasters.FS},
	} {
		var files []string
		if err := fs.WalkDir(c.masters, "golden-masters", func(file string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() && strings.Contains(path.Base(file), "."+c.event+".") {
				files = append(files, file)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if len(files) < 3 {
			t.Errorf("%s: only %v are recorded", c.event, files)
		}
		for _, file := range files {
			raw, err := fs.ReadFile(c.masters, file)
			if err != nil {
				t.Fatal(err)
			}
			var payload map[string]any
			if err := json.Unmarshal(raw, &payload); err != nil {
				t.Fatal(err)
			}
			want, _ := payload[c.field].(string)
			got := &releasesSeen{}
			if err := handleSubscriber(t, bus.ConsumerAutoResolve, c.event, got)(t.Context(), raw); err != nil || want == "" || !slices.Equal(got.changed, []string{want}) {
				t.Errorf("%s: told of %v, want %q: %v", file, got.changed, want, err)
			}
		}
	}
}
