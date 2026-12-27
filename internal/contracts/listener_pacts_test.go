package contracts_test

// The message pacts of the durable listeners (qits-5245): per event each listener subscribes to,
// what its handler reads of the payload the provider recorded, handed to the service's real
// handler.

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	certificatesgoldenmasters "qits.wohlben.eu/qits-certificates-golden-masters"
	githostgoldenmasters "qits.wohlben.eu/qits-githost-golden-masters"
	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	projectsgoldenmasters "qits.wohlben.eu/qits-projects-goservice-golden-masters"
	releasegoldenmasters "qits.wohlben.eu/qits-release-golden-masters"

	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/certificate"
	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/migrations"
)

// certificateEventsPact is what the two listeners of the qits-certificates events read of them:
//
//   - certificate.Listener (qits-deployments-goservice.certificates) hands them to its
//     tlscert.Holder, which reads kind, serial and names of CertificateIssued and kind, serial and
//     currentSerial of CertificateExpiring (tlscert.Holder.HandleEvent). kind is bound exactly: the
//     holder ignores any kind but "public".
//   - pd-certificate-rollout (bus.Subscribers) hands them to certs.Manager, which reads every field
//     of certs.CertificateIssuedPayload and certs.CertificateExpiringPayload. Its CertificateIssued
//     is the renewal's, the recording that carries previousSerial.
//
// The provider is named as its consumers pact against it, qits-certificates-service. These
// pacts are the service's own, in pacts/qits-deployments-goservice_qits-certificates-service.json,
// beside the tlscert kit's file, which Merge cannot join to it (another Via).
func certificateEventsPact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, certificatesgoldenmasters.FS, "qits-certificates-service")
	return gm.EventPact(t, pactConsumer,
		contracts.GoldenEvent{
			Event: tlscert.EventIssued, Scenario: "a-public-certificate-is-issued", Listener: certificate.ListenerID,
			Consumes: []string{"kind", "serial", "names"}, Exact: []string{"kind"},
			Handle: handleCertificateEvent(t, tlscert.EventIssued),
		},
		contracts.GoldenEvent{
			Event: tlscert.EventExpiring, Scenario: "a-holder-keeps-a-superseded-certificate", Listener: certificate.ListenerID,
			Consumes: []string{"kind", "serial", "currentSerial"}, Exact: []string{"kind"},
			Handle: handleCertificateEvent(t, tlscert.EventExpiring),
		},
		contracts.GoldenEvent{
			Event: tlscert.EventIssued, Scenario: "a-public-certificate-is-renewed", Listener: bus.ConsumerCertificateRollout,
			Consumes: []string{"kind", "serial", "previousSerial", "names", "addedNames", "removedNames", "staging", "temporary", "set"},
			Exact:    []string{"kind"},
			Handle:   handleSubscriber(t, bus.ConsumerCertificateRollout, tlscert.EventIssued, nil),
		},
		contracts.GoldenEvent{
			Event: tlscert.EventExpiring, Scenario: "a-holder-keeps-a-superseded-certificate", Listener: bus.ConsumerCertificateRollout,
			Consumes: []string{"kind", "serial", "currentSerial", "set"}, Exact: []string{"kind"},
			Handle: handleSubscriber(t, bus.ConsumerCertificateRollout, tlscert.EventExpiring, nil),
		},
	)
}

// handleCertificateEvent gives the payload to certificate.Listener over a holder that starts with
// the placeholder and never runs: HandleEvent only asks Run to fetch (Refresh), so nothing is
// fetched and the URL is never dialled. It names every option New would otherwise read from the
// environment.
func handleCertificateEvent(t *testing.T, name string) func(context.Context, []byte) error {
	return func(ctx context.Context, payload []byte) error {
		holder, err := tlscert.New(tlscert.Options{
			URL:               "https://certificates.invalid/certificates/api/public-certificate",
			Tokens:            noTokens{},
			ServedHosts:       []string{"deployments.qits.example.test"},
			StartWithoutFiles: true,
			Log:               slog.New(slog.DiscardHandler),
		})
		if err != nil {
			t.Fatal(err)
		}
		return certificate.Listener(holder).Handle(ctx, nil, eventstream.Frame{ID: "contract-event", Name: name, Payload: string(payload)})
	}
}

// noTokens is a TokenSource for a holder that never fetches.
type noTokens struct{}

func (noTokens) Token(context.Context) (string, error) { return "", nil }

// softwareReleasePact is what pd-software-released reads of SoftwareRelease: every field of
// bus.SoftwareReleasePayload, of the recording that carries deployHold. packageType is bound
// exactly: the listener selects the docker releases only. runId and eventId are not in the payload;
// the handler takes the frame's id.
func softwareReleasePact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, releasegoldenmasters.FS, "qits-release-service")
	return gm.EventPact(t, pactConsumer, contracts.GoldenEvent{
		Event: "SoftwareRelease", Scenario: "release-with-its-deploy-held", Listener: bus.ConsumerSoftwareReleased,
		Consumes: []string{
			"repoId", "projectId", "repoName", "version", "packageType", "packageName", "priority",
			"deployHold", "releaseRequestQualifiedId",
		},
		Exact: []string{"packageType"},
		Handle: func(ctx context.Context, payload []byte) error {
			got := &releasesSeen{}
			if err := handleSubscriber(t, bus.ConsumerSoftwareReleased, "SoftwareRelease", got)(ctx, payload); err != nil {
				return err
			}
			if len(got.releases) != 1 || got.releases[0].RepoID == "" || got.releases[0].Version == "" {
				return fmt.Errorf("the release reached the receiver as %+v", got.releases)
			}
			return nil
		},
	})
}

// releasesSeen is the ReleaseReceiver, RepositoryNames and CriteriaReceiver of the listeners: it
// keeps what they were handed.
type releasesSeen struct {
	releases []bus.SoftwareReleasePayload
	renamed  []string
	changed  []string // the release requests and the toggles
}

func (r *releasesSeen) ReleaseRequestChanged(_ context.Context, qualifiedID string) error {
	r.changed = append(r.changed, qualifiedID)
	return nil
}

func (r *releasesSeen) ToggleChanged(_ context.Context, slug string) error {
	r.changed = append(r.changed, slug)
	return nil
}

func (r *releasesSeen) HandleSoftwareRelease(_ context.Context, _ string, p bus.SoftwareReleasePayload) error {
	r.releases = append(r.releases, p)
	return nil
}

func (r *releasesSeen) Renamed(_ context.Context, project, repoID string) error {
	r.renamed = append(r.renamed, project+"/"+repoID)
	return nil
}

// repositoryRenamedPact is what pd-repository-rename reads of RepositoryRenamed: which repository
// of which project it is (bus.RepositoryRenamedPayload).
func repositoryRenamedPact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, githostgoldenmasters.FS, "qits-githost-goservice")
	return gm.EventPact(t, pactConsumer, contracts.GoldenEvent{
		Event: "RepositoryRenamed", State: "a project with a wrapper repository", OperationID: "renameProjectRepository",
		Listener: bus.ConsumerRepositoryRenamed,
		Consumes: []string{"projectId", "repositoryId"},
		Handle: func(ctx context.Context, payload []byte) error {
			got := &releasesSeen{}
			if err := handleSubscriber(t, bus.ConsumerRepositoryRenamed, "RepositoryRenamed", got)(ctx, payload); err != nil {
				return err
			}
			if len(got.renamed) != 1 || strings.HasPrefix(got.renamed[0], "/") || strings.HasSuffix(got.renamed[0], "/") {
				return fmt.Errorf("the rename reached the names as %v", got.renamed)
			}
			return nil
		},
	})
}

// handleSubscriber gives the payload to the listener of bus.Subscribers with this consumer id, as
// the stream would: through its Selects, then its Handle. Its receivers are seen (nil for none)
// and a certs.Manager with no swarm driver, which reads the payload and redeploys nothing.
func handleSubscriber(t *testing.T, consumer, name string, seen *releasesSeen) func(context.Context, []byte) error {
	return func(ctx context.Context, payload []byte) error {
		var releases bus.ReleaseReceiver
		var names bus.RepositoryNames
		var criteria bus.CriteriaReceiver
		if seen != nil {
			releases, names, criteria = seen, seen, seen
		}
		log := slog.New(slog.DiscardHandler)
		for _, l := range bus.Subscribers(nil, releases, names, &certs.Manager{Log: log}, criteria, log) {
			if l.ConsumerID != consumer {
				continue
			}
			f := eventstream.Frame{ID: "contract-event", Name: name, OccurredAt: time.Now(), Payload: string(payload)}
			if l.Selects != nil && !l.Selects(f) {
				return fmt.Errorf("%s does not select the payload %s", consumer, payload)
			}
			return l.Handle(ctx, nil, f)
		}
		t.Fatalf("bus.Subscribers has no listener %s", consumer)
		return nil
	}
}

// projectLifecyclePact is what pd-project-lifecycle reads of the three project events: the id,
// the slug and whether the project has environments (projects.lifecycle); ProjectDeleted carries
// no supportsEnvironments. The listener's handler writes pd_project, so it runs on a database of
// its own, and the row it wrote is read back.
func projectLifecyclePact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, projectsgoldenmasters.FS, "qits-projects-goservice")
	event := func(name, state, op string, consumes ...string) contracts.GoldenEvent {
		return contracts.GoldenEvent{
			Event: name, State: state, OperationID: op, Listener: projects.Consumer,
			Consumes: consumes, Handle: handleProjectEvent(t, name),
		}
	}
	return gm.EventPact(t, pactConsumer,
		event("ProjectCreated", "a project slug that names no project", "createProject", "projectId", "slug", "supportsEnvironments"),
		event("ProjectChanged", "a project exists", "reconcileProject", "projectId", "slug", "supportsEnvironments"),
		event("ProjectDeleted", "a project exists", "deleteProject", "projectId", "slug"),
	)
}

func handleProjectEvent(t *testing.T, name string) func(context.Context, []byte) error {
	return func(ctx context.Context, payload []byte) error {
		pool := projectsPool(t)
		f := eventstream.Frame{ID: "contract-" + name, Name: name, OccurredAt: time.Now(), Payload: string(payload)}
		if err := projects.Listener(pool, slog.New(slog.DiscardHandler)).Handle(ctx, nil, f); err != nil {
			return err
		}
		rows, err := pool.Query(ctx, `SELECT slug, present FROM pd_project`)
		if err != nil {
			return err
		}
		defer rows.Close()
		var got []string
		for rows.Next() {
			var slug string
			var present bool
			if err := rows.Scan(&slug, &present); err != nil {
				return err
			}
			if present == (name != "ProjectDeleted") {
				got = append(got, slug)
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if len(got) != 1 {
			return fmt.Errorf("%s left the projects %v", name, got)
		}
		_, err = store.New(pool).FindProject(ctx, got[0])
		return err
	}
}

// projectsPool is a migrated database of its own for one handled event.
func projectsPool(t *testing.T) *db.Pool {
	ctx := context.Background()
	open := func(dsn string) (*db.Pool, error) {
		cfg, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			return nil, err
		}
		return db.Open(ctx, cfg)
	}
	dsn := pgtest.Database(t, func(ctx context.Context, dsn string) error {
		pool, err := open(dsn)
		if err != nil {
			return err
		}
		defer pool.Close()
		_, err = db.Migrate(ctx, pool, migrations.FS, db.MigrateOptions{})
		return err
	})
	pool, err := open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}
