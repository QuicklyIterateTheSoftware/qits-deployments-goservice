package contracts_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	artifactsgoldenmasters "qits.wohlben.eu/qits-artifacts-goservice-golden-masters"
	dnsgoldenmasters "qits.wohlben.eu/qits-dns-golden-masters"
	githostgoldenmasters "qits.wohlben.eu/qits-githost-golden-masters"
	idpgoldenmasters "qits.wohlben.eu/qits-idp-golden-masters"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
	"qits.wohlben.eu/qits-integrations-golib/publicgrant"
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
	egressPoll     = contracts.OnSchedule("egress.Service.RefreshProjectsIfDue")
	nameCompare    = contracts.OnSchedule("repositorynames.Service.Compare")
	renamed        = contracts.OnEvent("RepositoryRenamed")
	holdSweep      = contracts.OnSchedule("deploy.HoldIssues.Sweep")
	nodesWaitCheck = contracts.OnSchedule("deploy.Engine.TellOfNodesWaits")
	appReleased    = contracts.OnEvent("SoftwareRelease")
	settling       = contracts.OnSchedule("deploy.Engine.settleStatements")
)

// serviceClientsPact is how the service states at qits-idp what a service may publish, and reads what is
// stated (qits-5263).
func serviceClientsPact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, idpgoldenmasters.FS, "qits-idp-service")
	client := func(base string, op contracts.Operation) (*peers.IdpServiceClient, error) {
		raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(op.Params["authorization"], "Basic "))
		id, secret, _ := strings.Cut(string(raw), ":")
		return &peers.IdpServiceClient{BaseURL: base + "/idp/api/service-clients", ClientID: id, ClientSecret: secret, Attempts: 1}, err
	}
	basic := map[string]string{"Authorization": "{authorization}"}
	return gm.Pact(t, pactConsumer, nil,
		contracts.GoldenRow{
			Trigger:        settling,
			State:          "a service client that states public endpoints",
			OperationID:    "replaceServiceClientPublicEndpoints",
			Client:         "internal/peers.IdpServiceClient.doWithRetry",
			RequestHeaders: basic,
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				var grant publicgrant.Grant
				if err := json.Unmarshal(op.Body, &grant); err != nil {
					return err
				}
				c, err := client(base, op)
				if err != nil {
					return err
				}
				return c.PutPublicEndpoints(ctx, op.Params["clientId"], grant)
			},
		},
		contracts.GoldenRow{
			Trigger:        settling,
			State:          "a database service client",
			OperationID:    "replaceServiceClientProject",
			Client:         "internal/peers.IdpServiceClient.doWithRetry",
			RequestHeaders: basic,
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				var body struct{ Project string }
				if err := json.Unmarshal(op.Body, &body); err != nil {
					return err
				}
				c, err := client(base, op)
				if err != nil {
					return err
				}
				return c.PutServiceProject(ctx, op.Params["clientId"], body.Project)
			},
		},
		contracts.GoldenRow{
			Trigger:        settling,
			State:          "a database service client",
			OperationID:    "listServiceClients",
			Client:         "internal/peers.IdpServiceClient.doWithRetry",
			RequestHeaders: basic,
			Consumes:       []string{"[].clientId"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				c, err := client(base, op)
				if err != nil {
					return err
				}
				got, err := c.Statements(ctx)
				if _, ok := got[op.Params["clientId"]]; err == nil && !ok {
					err = fmt.Errorf("the clients read %+v", got)
				}
				return err
			},
		},
	)
}

// projectsPact is what the service reads of qits-projects: the slug of each project,
// that of one whose id no event told of, and the issue about a held deploy.
func projectsPact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, projectsgoldenmasters.FS, "qits-projects-goservice")
	client := func(base string) *peers.ProjectsClient {
		return &peers.ProjectsClient{BaseURL: base + "/projects/api", Tokens: pactToken{}}
	}
	project := func(trigger contracts.Trigger, state, consumes string, exists bool) contracts.GoldenRow {
		return contracts.GoldenRow{
			Trigger:     trigger,
			State:       state,
			OperationID: "getProject",
			Variant:     state,
			Client:      "internal/peers.ProjectsClient.get",
			Consumes:    []string{consumes},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				slug, err := client(base).ProjectSlug(ctx, op.Params["projectId"])
				if err == nil && (slug != "") != exists {
					err = fmt.Errorf("the slug reads %q", slug)
				}
				return err
			},
		}
	}
	const exists, none = "a project exists", "no project with the given id"
	return gm.Pact(t, pactConsumer, nil,
		project(contracts.OnOperation("listDeploymentRequests"), exists, "project.slug", true),
		project(contracts.OnOperation("listDeploymentRequests"), none, "message", false),
		project(appReleased, exists, "project.slug", true),
		project(appReleased, none, "message", false),
		contracts.GoldenRow{
			Trigger:     egressPoll,
			State:       "two projects exist",
			OperationID: "listProjects",
			Client:      "internal/peers.ProjectsClient.get",
			Consumes:    []string{"entries[].project.slug"},
			Call: func(ctx context.Context, base string, _ contracts.Operation) error {
				got, err := client(base).ListProjects(ctx)
				if err == nil && len(got) != 2 {
					err = fmt.Errorf("the projects read %+v", got)
				}
				return err
			},
		},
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
			Trigger:     nodesWaitCheck,
			State:       "two projects with open issues",
			OperationID: "listWork",
			Client:      "internal/peers.ProjectsClient.get",
			Consumes:    []string{"entities[].title", "entities[].qualifiedId"},
			Call: func(ctx context.Context, base string, _ contracts.Operation) error {
				id, err := client(base).FindOpenIssue(ctx, "Decide the retention of the logs")
				if err == nil && id == "" {
					err = errors.New("the issue is not found by its title")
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

// githostPact is what the service reads of the githost: the name of a project's
// wrapper, the names its repositories have now, and the files a repository declares, by the project's slug and the
// repository's name. A release that names no repository or no project is still read
// by the repository's id, and no recording asks for a missing file by the slug.
func githostPact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, githostgoldenmasters.FS, "qits-githost-goservice")
	client := func(base string) *peers.GitHostClient {
		return &peers.GitHostClient{BaseURL: base, Environment: "dev", Tokens: pactToken{}}
	}
	named := func(op contracts.Operation) peers.RepositoryRef {
		return peers.RepositoryRef{RepoID: op.Params["repositoryId"], ProjectID: op.Params["projectId"], RepoName: op.Params["repoName"]}
	}
	slugNamed := func(op contracts.Operation) peers.RepositoryRef {
		return peers.RepositoryRef{ProjectID: op.Params["projectSlug"], RepoName: op.Params["repoName"]}
	}
	byID := func(op contracts.Operation) peers.RepositoryRef {
		return peers.RepositoryRef{RepoID: op.Params["repositoryId"]}
	}
	blob := func(trigger contracts.Trigger, state, operation string, ref func(contracts.Operation) peers.RepositoryRef, found bool) contracts.GoldenRow {
		row := contracts.GoldenRow{
			Trigger: trigger, State: state, OperationID: operation, Variant: state,
			Client: "internal/peers.GitHostClient.readNamed",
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
	names := func(trigger contracts.Trigger) contracts.GoldenRow {
		return contracts.GoldenRow{
			Trigger:     trigger,
			State:       "a project with a wrapper repository, asked for by its slug",
			OperationID: "listProjectRepositoryRecords",
			Client:      "internal/peers.GitHostClient.projectRepositories",
			Consumes:    []string{"repositories[].id", "repositories[].name"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				got, err := client(base).RepositoryNames(ctx, op.Params["projectSlug"])
				if err == nil && (len(got) == 0 || got[op.Params["undeclaredRepositoryId"]] == "") {
					err = fmt.Errorf("the names read %v", got)
				}
				return err
			},
		}
	}
	const declared, undeclared = "a repository declaring its deployments", "a repository declaring no deployments"
	const bySlug = "a repository with files on main, asked for by its name"
	return gm.Pact(t, pactConsumer, nil,
		contracts.GoldenRow{
			Trigger:     egressPoll,
			State:       "a project with a wrapper repository, asked for by its slug",
			OperationID: "listProjectRepositoryRecords",
			Client:      "internal/peers.GitHostClient.projectRepositories",
			Consumes:    []string{"wrapper.repositoryName"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				w, err := client(base).ProjectWrapper(ctx, op.Params["projectSlug"])
				if err == nil && w == "" {
					err = errors.New("the project has no wrapper")
				}
				return err
			},
		},
		names(renamed),
		names(nameCompare),
		blob(appReleased, bySlug, "getBlob", slugNamed, true),
		blob(appReleased, undeclared, "getBlob", named, false),
		blob(appReleased, declared, "getBlobById", byID, true),
		blob(appReleased, undeclared, "getBlobById", byID, false),
	)
}

// artifactsPact is what a decommission purges at qits-artifacts, and what a
// public-ingress move reads of published daemon versions and binaries.
func artifactsPact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, artifactsgoldenmasters.FS, "qits-artifacts-goservice")
	return gm.Pact(t, pactConsumer, nil,
		contracts.GoldenRow{
			Trigger:     contracts.OnOperation("decommissionApplication"),
			State:       "an application with published artifacts",
			OperationID: "purgeApplication",
			Client:      "internal/peers.ArtifactsClient.Purge",
			Consumes:    []string{"removed[].type", "removed[].repository", "removed[].name", "removed[].versions"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				c := &peers.ArtifactsClient{BaseURL: base, Tokens: pactToken{}}
				removed, err := c.Purge(ctx, op.Params["application"], op.Params["project"], []string{op.Params["repository"]})
				if err == nil && len(removed) == 0 {
					err = errors.New("nothing was removed")
				}
				for _, r := range removed {
					if err == nil && (r.Type == "" || r.Repository == "" || r.Name == "" || len(r.Versions) == 0) {
						err = fmt.Errorf("the removed artifact reads %+v", r)
					}
				}
				return err
			},
		},
		contracts.GoldenRow{
			Trigger:     contracts.OnOperation("moveApplication"),
			State:       "a daemon with two versions",
			OperationID: "listDaemonVersions",
			Client:      "internal/peers.ArtifactsClient.ListDaemonVersions",
			Consumes:    []string{"versions[].version", "versions[].digest"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				c := &peers.ArtifactsClient{BaseURL: base, Tokens: pactToken{}}
				versions, err := c.ListDaemonVersions(ctx, op.Params["daemon"])
				if err == nil && len(versions) != 2 {
					err = fmt.Errorf("the daemon versions read %+v", versions)
				}
				for _, v := range versions {
					if err == nil && (v.Version == "" || v.Digest == "") {
						err = fmt.Errorf("the daemon version reads %+v", v)
					}
				}
				return err
			},
		},
		contracts.GoldenRow{
			Trigger:      contracts.OnOperation("moveApplication"),
			State:        "a daemon with two versions",
			OperationID:  "getDaemon",
			Client:       "internal/peers.ArtifactsClient.DownloadDaemon",
			ReadsHeaders: []string{"Content-Length"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				c := &peers.ArtifactsClient{BaseURL: base, Tokens: pactToken{}}
				rc, _, err := c.DownloadDaemon(ctx, op.Params["daemon"], op.Params["version"])
				if err != nil {
					return err
				}
				return rc.Close()
			},
		},
	)
}

// dnsPact is how a move sees that the name of a service leads to one of its two copies (qits-5939).
func dnsPact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, dnsgoldenmasters.FS, "qits-dns-service")
	return gm.Pact(t, pactConsumer, nil,
		contracts.GoldenRow{
			Trigger:     contracts.OnOperation("moveApplication"),
			State:       "the names of one application",
			OperationID: "listRecords",
			Client:      "internal/peers.DNSClient.records",
			Consumes: []string{"[].fqdn", "[].environment", "[].application", "[].target",
				"[].answers.zone", "[].answers.tunnel", "[].answers.overlay"},
			AnyLength: []string{"$"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				c := &peers.DNSClient{BaseURL: base + "/dns/api", Tokens: pactToken{}}
				got, err := c.Records(ctx, op.Params["application"], "dev")
				if err == nil && (len(got) != 1 || !got[0].Everywhere("10.231.0.3")) {
					err = fmt.Errorf("the names read %+v", got)
				}
				return err
			},
		},
	)
}

// releasePact is what the issue about a held deploy says of the release request:
// who holds it, why, and the work item its branches name; and what tells for a retired
// application whether the platform opened the release by itself.
func releasePact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, releasegoldenmasters.FS, "qits-release-service")
	release := func(base string) *peers.ReleaseClient {
		return &peers.ReleaseClient{BaseURL: base + "/release/api", Tokens: pactToken{}}
	}
	return gm.Pact(t, pactConsumer, nil,
		contracts.GoldenRow{
			Trigger:     holdSweep,
			State:       "a released request whose deploy is held for a ticket",
			OperationID: "getReleaseRequest",
			Client:      "internal/peers.ReleaseClient.get",
			Consumes:    []string{"request.deployHoldBy", "request.deployHoldReason", "request.sources[].name"},
			AnyLength:   []string{"request.sources"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				held, ok, err := release(base).GetReleaseRequest(ctx, op.Params["repoId"], op.Params["requestId"])
				if err == nil && (!ok || held.Holder == "" || held.Reason == "") {
					err = fmt.Errorf("the held request reads %+v", held)
				}
				return err
			},
		},
		contracts.GoldenRow{
			Trigger:     appReleased,
			State:       "a released request whose deploy is held for a ticket",
			OperationID: "getReleaseRequest",
			Client:      "internal/peers.ReleaseClient.get",
			Consumes:    []string{"request.automatic"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				_, found, err := release(base).Automatic(ctx, op.Params["repoId"], op.Params["requestId"])
				if err == nil && !found {
					err = errors.New("the request was not found")
				}
				return err
			},
		},
	)
}
