package contracts_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	githostgoldenmasters "qits.wohlben.eu/qits-githost-golden-masters"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
	projectsgoldenmasters "qits.wohlben.eu/qits-projects-goservice-golden-masters"
	releasegoldenmasters "qits.wohlben.eu/qits-release-golden-masters"

	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
)

const pactConsumer = "qits-deployments-goservice"

// pactToken is the bearer the clients send to the mock server.
type pactToken struct{}

func (pactToken) Token(context.Context) (string, error) { return "a-token", nil }

// What makes the calls to the peers.
var (
	egressPoll  = contracts.OnSchedule("egress.Service.RefreshProjectsIfDue")
	holdSweep   = contracts.OnSchedule("deploy.HoldIssues.Sweep")
	appReleased = contracts.OnEvent("SoftwareRelease")
)

// projectsPact is what the service reads of qits-projects: the projects, whose id
// and slug it joins with what it stored, and the issue about a held deploy.
func projectsPact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, projectsgoldenmasters.FS, "qits-projects-goservice")
	client := func(base string) *peers.ProjectsClient {
		return &peers.ProjectsClient{BaseURL: base + "/projects/api", Tokens: pactToken{}}
	}
	list := func(trigger contracts.Trigger) contracts.GoldenRow {
		return contracts.GoldenRow{
			Trigger:     trigger,
			State:       "two projects exist",
			OperationID: "listProjects",
			Client:      "internal/peers.ProjectsClient.ListProjects",
			Consumes:    []string{"entries[].project.id", "entries[].project.slug"},
			Call: func(ctx context.Context, base string, _ contracts.Operation) error {
				got, err := client(base).ListProjects(ctx)
				if err == nil && (len(got) != 2 || got[0].ID == "" || got[0].Slug == "") {
					err = fmt.Errorf("the projects read %+v", got)
				}
				return err
			},
		}
	}
	return gm.Pact(t, pactConsumer, nil,
		list(contracts.OnOperation("listDeploymentRequests")),
		list(appReleased),
		list(egressPoll),
		contracts.GoldenRow{
			Trigger:     holdSweep,
			State:       "a released request whose deploy is held for a ticket",
			OperationID: "createWork",
			Client:      "internal/peers.ProjectsClient.OpenHoldIssue",
			Consumes:    []string{"qualifiedId"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				var ask struct{ Title, Description string }
				if err := json.Unmarshal(op.Body, &ask); err != nil {
					return err
				}
				id, err := client(base).OpenHoldIssue(ctx, op.Params["projectId"], ask.Title, ask.Description, op.Params["qualifiedId"])
				if err == nil && id == "" {
					err = errors.New("the issue has no id")
				}
				return err
			},
		},
		contracts.GoldenRow{
			Trigger:     holdSweep,
			State:       "a project with an open issue",
			OperationID: "setWorkStatus",
			Client:      "internal/peers.ProjectsClient.ResolveHoldIssue",
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				var ask struct{ Reason string }
				if err := json.Unmarshal(op.Body, &ask); err != nil {
					return err
				}
				return client(base).ResolveHoldIssue(ctx, op.Params["qualifiedId"], ask.Reason)
			},
		},
	)
}

// githostPact is what the service reads of the githost: a project's wrapper, found
// by joining its id with the project's repositories, a repository's name, and the
// files a repository declares, by its name and by its id.
func githostPact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, githostgoldenmasters.FS, "qits-githost-goservice")
	client := func(base string) *peers.GitHostClient {
		return &peers.GitHostClient{BaseURL: base, Environment: "dev", Tokens: pactToken{}}
	}
	named := func(op contracts.Operation) peers.RepositoryRef {
		return peers.RepositoryRef{RepoID: op.Params["repositoryId"], ProjectID: op.Params["projectId"], RepoName: op.Params["repoName"]}
	}
	byID := func(op contracts.Operation) peers.RepositoryRef {
		return peers.RepositoryRef{RepoID: op.Params["repositoryId"]}
	}
	blob := func(trigger contracts.Trigger, state, operation string, ref func(contracts.Operation) peers.RepositoryRef, found bool) contracts.GoldenRow {
		row := contracts.GoldenRow{
			Trigger: trigger, State: state, OperationID: operation, Variant: state,
			Client: "internal/peers.GitHostClient.ReadBlob",
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				b, err := client(base).ReadBlob(ctx, ref(op), op.Params["rev"], op.Params["path"])
				if err == nil && (b.Found != found || found && b.CommitSha == "") {
					err = fmt.Errorf("the file reads %+v", b)
				}
				return err
			},
		}
		if found {
			row.ReadsHeaders = []string{"Git-Commit-Sha"}
		}
		return row
	}
	const declared, undeclared = "a repository declaring its deployments", "a repository declaring no deployments"
	return gm.Pact(t, pactConsumer, nil,
		contracts.GoldenRow{
			Trigger:     egressPoll,
			State:       "a project with a wrapper repository",
			OperationID: "listProjectRepositoryRecords",
			Client:      "internal/peers.GitHostClient.ProjectWrapper",
			Consumes:    []string{"wrapper.repositoryId", "entries[].repository.id", "entries[].repository.name"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				w, err := client(base).ProjectWrapper(ctx, op.Params["projectId"])
				if err == nil && w.WrapperRepoID != op.Params["wrapperRepositoryId"] {
					err = fmt.Errorf("the wrapper reads %+v", w)
				}
				return err
			},
		},
		contracts.GoldenRow{
			Trigger:     egressPoll,
			State:       "a project with repository rows",
			OperationID: "getRepositoryRecord",
			Client:      "internal/peers.GitHostClient.RepositoryName",
			Consumes:    []string{"repository.name"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				name, err := client(base).RepositoryName(ctx, op.Params["repositoryId"])
				if err == nil && name == "" {
					err = errors.New("the repository has no name")
				}
				return err
			},
		},
		blob(appReleased, declared, "getBlob", named, true),
		blob(appReleased, undeclared, "getBlob", named, false),
		blob(appReleased, declared, "getBlobById", byID, true),
		blob(appReleased, undeclared, "getBlobById", byID, false),
	)
}

// releasePact is what the issue about a held deploy says of the release request:
// who holds it, why, and the work item its branches name.
func releasePact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, releasegoldenmasters.FS, "qits-release-service")
	return gm.Pact(t, pactConsumer, nil,
		contracts.GoldenRow{
			Trigger:     holdSweep,
			State:       "a released request whose deploy is held for a ticket",
			OperationID: "getReleaseRequest",
			Client:      "internal/peers.ReleaseClient.GetReleaseRequest",
			Consumes:    []string{"request.deployHoldBy", "request.deployHoldReason", "request.sources[].name"},
			AnyLength:   []string{"request.sources"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				c := &peers.ReleaseClient{BaseURL: base + "/release/api", Tokens: pactToken{}}
				held, ok, err := c.GetReleaseRequest(ctx, op.Params["repoId"], op.Params["requestId"])
				if err == nil && (!ok || held.Holder == "" || held.Reason == "") {
					err = fmt.Errorf("the held request reads %+v", held)
				}
				return err
			},
		},
	)
}
