package contracts_test

// The events this service publishes, recorded beside the answers (qits-5244), so that a consumer can
// build its message pact from them. Two things publish them: a request, which the index of the golden
// masters names, and the deploy worker, which a scenario runs.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/hostclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

// TestGoldenEvents holds the events of every recorded request and of the scenarios to the golden
// masters. The answers are held by TestGoldenMastersHaveTheAnswersMembers.
func TestGoldenEvents(t *testing.T) { contracts.CheckGoldenMasters(t, golden(t)) }

// golden is how the golden masters are recorded, and how the pacts of the events are verified.
//
// The deploy worker does not run behind the requests, so what it publishes after the answer is not
// among their events: DeploymentQueued of softwareReleased, redeployApplication, startApplication and
// rollbackApplication. The scenarios record it. approveDeploymentRequest publishes its
// DeploymentQueued itself, before it answers.
func golden(t *testing.T) contracts.GoldenOptions {
	t.Helper()
	t.Setenv("QITS_EVENTSTREAM_ENABLED", "true") // an agent's container may switch the bus off
	t.Setenv("QITS_TRUST_ANCHORS", "")
	var current atomic.Pointer[eventRecorder] // of the state or the scenario that was set up last
	return contracts.GoldenOptions{
		AnswersHeldElsewhere: true,
		State: func(t *testing.T, state string) contracts.GoldenState {
			b := newStateBackend(t, nil)
			seeded, gateOn := seedProviderState(t, b, state)
			if gateOn {
				validator, _ := newRoleIdp(t)
				b = newStateBackend(t, validator)
			}
			current.Store(b.events)
			params := make(map[string]any, len(seeded))
			for k, v := range seeded {
				params[k] = v
			}
			return contracts.GoldenState{BaseURL: b.srv.URL, Params: params}
		},
		PublishedEvents: func() []contracts.PublishedEvent {
			if r := current.Load(); r != nil {
				return r.Take()
			}
			return nil
		},
		Scenarios: scenarios(t, current.Store),
	}
}

// ---------------------------------------------------------------- the bus

// eventRecorder stands in for qits-events and keeps whole events.
type eventRecorder struct {
	url    string
	mu     sync.Mutex
	events []contracts.PublishedEvent
}

func newEventRecorder(t testing.TB) *eventRecorder {
	r := &eventRecorder{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var envelope struct{ Name, Payload string }
		if err := json.NewDecoder(req.Body).Decode(&envelope); err != nil {
			t.Errorf("an event could not be read: %v", err)
		}
		r.mu.Lock()
		r.events = append(r.events, contracts.PublishedEvent{Name: envelope.Name, Payload: json.RawMessage(envelope.Payload)})
		r.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(srv.Close)
	r.url = srv.URL
	return r
}

// Take returns the events since the last call and forgets them, in one step.
func (r *eventRecorder) Take() []contracts.PublishedEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	taken := r.events
	r.events = nil
	return taken
}

// announcer publishes to r as the service does. A publish returns once r has the event: the timeout,
// after which the event would go to the outbox instead, is longer than a busy machine needs.
func (r *eventRecorder) announcer(t testing.TB, pool *db.Pool) *bus.Announcer {
	b, err := eventstream.New(eventstream.Options{
		EventsURL: r.url, Tokens: staticToken("tok"), DB: pool, Publisher: "qits-deployments-goservice", PublishTimeout: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	return bus.NewAnnouncer(b)
}

// ---------------------------------------------------------------- the deploy worker

const (
	firstVersion  = "2026.101.120000"
	secondVersion = "2026.102.120000"

	// everyName is an application with all that a DeploymentActive says of how it is reached.
	everyName = "host: contract\nroutes: /contract\nexposure: private\ntls: wildcard\ningress: direct\npublic_name: true\n" +
		"navigation-entries: system.Contract:3\napi-docs: /contract/q/openapi\n"
	withVariant = "routes: /contract\nvariants: private\n"
	variantFile = "routes: /contract\nexposure: private\nimage: contract-app-private\n"
)

// scenarios are the events of the deploy worker. They enter where a SoftwareRelease of the bus does.
// use is told whose events a scenario publishes.
func scenarios(t *testing.T, use func(*eventRecorder)) []contracts.EventScenario {
	scenario := func(name, file string, run func(ctx context.Context, d *deployer) error) contracts.EventScenario {
		return contracts.EventScenario{Name: name, Run: func(ctx context.Context) (err error) {
			scope := &stateScope{TB: t}
			defer scope.close()
			defer func() {
				switch failed := recover().(type) {
				case nil:
				case scopeFail:
					err = errors.New(string(failed))
				default:
					panic(failed)
				}
			}()
			ctx, cancel := context.WithTimeout(ctx, time.Minute)
			defer cancel()
			d := newDeployer(scope, file)
			use(d.events)
			return run(ctx, d)
		}}
	}
	return []contracts.EventScenario{
		scenario("a-release-is-deployed", everyName, func(ctx context.Context, d *deployer) error {
			return d.release(ctx, firstVersion, "DeploymentActive")
		}),
		scenario("a-release-has-no-image", everyName, func(ctx context.Context, d *deployer) error {
			d.missing("contract-app")
			return d.release(ctx, firstVersion, "DeploymentFailed")
		}),
		// The event of a retired application has no version and no endpoints.
		scenario("an-application-is-retired", everyName, func(ctx context.Context, d *deployer) error {
			return d.releaseAndRetire(ctx, "contract-app", "DeploymentActive")
		}),
		scenario("a-retired-application-is-released", everyName, func(ctx context.Context, d *deployer) error {
			if err := d.releaseAndRetire(ctx, "contract-app", "DeploymentActive"); err != nil {
				return err
			}
			d.events.Take()
			return d.release(ctx, secondVersion, "DeploymentSkipped")
		}),
		// qits-release reads variant in all three, and the first event of each of these has none.
		scenario("a-release-with-a-variant-is-deployed", withVariant, func(ctx context.Context, d *deployer) error {
			return d.release(ctx, firstVersion, "DeploymentActive", "DeploymentActive")
		}),
		scenario("a-variant-has-no-image", withVariant, func(ctx context.Context, d *deployer) error {
			d.missing("contract-app-private")
			return d.release(ctx, firstVersion, "DeploymentActive", "DeploymentFailed")
		}),
		scenario("a-retired-variant-is-released", withVariant, func(ctx context.Context, d *deployer) error {
			if err := d.releaseAndRetire(ctx, "contract-app-private", "DeploymentActive", "DeploymentActive"); err != nil {
				return err
			}
			d.events.Take()
			return d.release(ctx, secondVersion, "DeploymentActive", "DeploymentSkipped")
		}),
	}
}

// deployer is the engine with its worker running, on a scripted docker and one environment.
type deployer struct {
	engine *deploy.Engine
	docker *swarmtest.Docker
	events *eventRecorder
	envID  string
}

// newDeployer deploys contract-app of the project contract, whose deployments.yml is file.
func newDeployer(t testing.TB, file string) *deployer {
	ctx := context.Background()
	b := newStateBackend(t, nil)
	b.blobs[".config/qits/deployments.yml"] = file
	b.blobs[".config/qits/deployments.private.yml"] = variantFile

	d := &deployer{docker: swarmtest.New(), events: b.events, envID: ids.New().String()}
	q, now := store.New(b.pool), time.Now().UTC()
	if _, err := q.InsertEnvironment(ctx, store.InsertEnvironmentParams{
		ID: d.envID, Name: "dev", Network: "qits-env-dev", Designated: true, CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.UpsertProject(ctx, store.UpsertProjectParams{
		Slug: "contract", ProjectID: ids.New().String(), Present: true, EventID: ids.New().String(), OccurredAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	// The release request was opened by the platform: only such a release of a retired application is skipped.
	releaseSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"request":{"automatic":true}}`))
	}))
	t.Cleanup(releaseSrv.Close)

	cfg := swarm.DefaultConfig()
	cfg.PlatformDomain = "wohlben.eu"
	driver := swarm.NewDriver(cfg, d.docker)
	githost := &peers.GitHostClient{BaseURL: b.githostSrv.URL, Tokens: staticToken("tok")}
	d.engine = deploy.NewEngine(&deploy.Engine{
		Pool: b.pool, Driver: driver,
		Topology:       &topology.Service{Pool: b.pool, Driver: driver, Announcer: b.announcer},
		Settings:       &settings.Service{Pool: b.pool},
		HostClaims:     &hostclaims.Checker{Pool: b.pool, Reader: driver},
		PublicClaims:   &publicclaims.Service{Pool: b.pool, GitHost: githost, Driver: driver},
		GitHost:        githost,
		Release:        &peers.ReleaseClient{BaseURL: releaseSrv.URL + "/release/api", Tokens: staticToken("tok")},
		Announcer:      b.announcer,
		PlatformDomain: "wohlben.eu",
	})
	running, stop := context.WithCancel(ctx)
	d.engine.Run(running)
	t.Cleanup(func() {
		stop()
		d.engine.WaitStopped(time.Minute)
	})
	return d
}

// missing makes the registry not have the image of that name.
func (d *deployer) missing(image string) {
	d.docker.SetScript(func(args []string) (swarm.CmdResult, bool) {
		last := args[len(args)-1]
		return swarmtest.Fail("manifest unknown"), args[0] == "pull" && strings.HasSuffix(last, "/"+image+":"+firstVersion)
	})
}

// release hands the engine a SoftwareRelease, and fails unless its worker then published want.
func (d *deployer) release(ctx context.Context, version string, want ...string) error {
	project, repository, request := "contract", "contract-app", "contract-rr-1"
	if err := d.engine.HandleSoftwareRelease(ctx, ids.New().String(), bus.SoftwareReleasePayload{
		RepoID: ids.New().String(), ProjectID: &project, RepoName: &repository, Version: version,
		PackageName: "qits/contract-app", ReleaseRequestQualifiedID: &request,
	}); err != nil {
		return err
	}
	return d.published(ctx, want...)
}

// releaseAndRetire deploys the first version, which publishes deployed, and then retires application.
// The events left are those of the retirement.
func (d *deployer) releaseAndRetire(ctx context.Context, application string, deployed ...string) error {
	if err := d.release(ctx, firstVersion, deployed...); err != nil {
		return err
	}
	d.events.Take()
	if _, err := d.engine.Retire(ctx, d.envID+":"+application, nil, "a-person"); err != nil {
		return err
	}
	return d.published(ctx, "DeploymentActive")
}

// published waits until the worker has done all that was queued, and fails unless it published want
// beside the DeploymentQueued and DeploymentStarted of each deployment. There is one worker, it takes
// its work in order, and a publish returns once the event has arrived, so nothing comes later.
func (d *deployer) published(ctx context.Context, want ...string) error {
	idle := make(chan struct{})
	d.engine.Enqueue(func(context.Context) { close(idle) })
	select {
	case <-idle:
	case <-ctx.Done():
		return fmt.Errorf("the deploy worker did not finish: %w", ctx.Err())
	}
	d.events.mu.Lock()
	defer d.events.mu.Unlock()
	var got []string
	for _, e := range d.events.events {
		if e.Name != "DeploymentQueued" && e.Name != "DeploymentStarted" {
			got = append(got, e.Name)
		}
	}
	if !slices.Equal(got, want) {
		return fmt.Errorf("the deploy worker published %v, not %v", got, want)
	}
	return nil
}
