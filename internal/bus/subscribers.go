package bus

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// Durable consumer IDs matching qits-deployments-service.
const (
	ConsumerSoftwareReleased   = "pd-software-released"
	ConsumerRepositoryRenamed  = "pd-repository-rename"
	ConsumerCertificateRollout = "pd-certificate-rollout"
	ConsumerAutoResolve        = "pd-auto-resolve"
)

// ReleaseReceiver receives SoftwareRelease events from the bus when Go is active.
type ReleaseReceiver interface {
	HandleSoftwareRelease(ctx context.Context, eventID string, payload SoftwareReleasePayload) error
}

// SoftwareReleasePayload matches Java's SoftwareReleasePayload.
type SoftwareReleasePayload struct {
	RepoID                    string  `json:"repoId"`
	ProjectID                 *string `json:"projectId"`
	RepoName                  *string `json:"repoName"`
	Version                   string  `json:"version"`
	PackageType               string  `json:"packageType"`
	PackageName               string  `json:"packageName"`
	Priority                  *string `json:"priority"`
	DeployHold                *bool   `json:"deployHold"`
	ReleaseRequestQualifiedID *string `json:"releaseRequestQualifiedId"`
}

// RepositoryRenamedPayload is what is read of a RepositoryRenamed: which repository it is. Its name is
// the one the git host has when the event is handled.
type RepositoryRenamedPayload struct {
	ProjectID    string `json:"projectId"`
	RepositoryID string `json:"repositoryId"`
}

// RepositoryNames corrects the stored names of a renamed repository.
type RepositoryNames interface {
	Renamed(ctx context.Context, project, repoID string) error
}

// ReleaseRequestStateChangedPayload is what is read of qits-release's event: which request it is. Its
// state is asked for.
type ReleaseRequestStateChangedPayload struct {
	QualifiedID string `json:"releaseRequestQualifiedId"`
}

// ToggleChangedPayload is what is read of qits-toggles' event: which toggle it is. Its value is asked for.
type ToggleChangedPayload struct {
	Slug string `json:"slug"`
}

// CriteriaReceiver is told what may have changed of the things that held deployments wait for
// (qits-5209). It only plans to look, so its error is the database's, and the event comes again.
type CriteriaReceiver interface {
	ReleaseRequestChanged(ctx context.Context, qualifiedID string) error
	ToggleChanged(ctx context.Context, slug string) error
}

// IsPublicIngressDaemon reports whether a SoftwareRelease payload is a standalone
// public-ingress daemon binary (e.g. "public-ingress-linux-amd64" or "public-ingress-linux-arm64").
func IsPublicIngressDaemon(p SoftwareReleasePayload) bool {
	if !strings.EqualFold(strings.TrimSpace(p.PackageType), "daemon") {
		return false
	}
	arch, ok := strings.CutPrefix(strings.TrimSpace(p.PackageName), "public-ingress-linux-")
	return ok && arch != "" && !strings.HasSuffix(arch, ".sig")
}

// Subscribers constructs the 5 durable eventstream listeners.
func Subscribers(
	pool *db.Pool,
	releases ReleaseReceiver,
	names RepositoryNames,
	certMgr *certs.Manager,
	criteria CriteriaReceiver,
	log *slog.Logger,
) []eventstream.Listener {
	if log == nil {
		log = slog.Default()
	}
	return []eventstream.Listener{
		{
			ConsumerID:      ConsumerSoftwareReleased,
			Names:           []string{"SoftwareRelease"},
			ReplayFromEpoch: false,
			Selects: func(f eventstream.Frame) bool {
				var p SoftwareReleasePayload
				if json.Unmarshal([]byte(f.Payload), &p) != nil {
					return false
				}
				return strings.EqualFold(strings.TrimSpace(p.PackageType), "docker") || IsPublicIngressDaemon(p)
			},
			Handle: func(ctx context.Context, _ pgx.Tx, f eventstream.Frame) error {
				if releases == nil {
					return nil
				}
				var p SoftwareReleasePayload
				if err := json.Unmarshal([]byte(f.Payload), &p); err != nil {
					log.Warn("ignoring malformed SoftwareRelease payload", "eventId", f.ID, "error", err)
					return nil
				}
				return releases.HandleSoftwareRelease(ctx, f.ID, p)
			},
		},
		{
			ConsumerID:      ConsumerRepositoryRenamed,
			Names:           []string{"RepositoryRenamed"},
			ReplayFromEpoch: true,
			Handle: func(ctx context.Context, _ pgx.Tx, f eventstream.Frame) error {
				var p RepositoryRenamedPayload
				if err := json.Unmarshal([]byte(f.Payload), &p); err != nil {
					log.Warn("ignoring malformed RepositoryRenamed payload", "eventId", f.ID, "error", err)
					return nil
				}
				if names == nil || strings.TrimSpace(p.RepositoryID) == "" {
					return nil
				}
				return names.Renamed(ctx, strings.TrimSpace(p.ProjectID), strings.TrimSpace(p.RepositoryID))
			},
		},
		projects.Listener(pool, log),
		{
			ConsumerID:      ConsumerCertificateRollout,
			Names:           []string{"CertificateIssued", "CertificateExpiring"},
			ReplayFromEpoch: false,
			Handle: func(ctx context.Context, _ pgx.Tx, f eventstream.Frame) error {
				if certMgr == nil {
					return nil
				}
				switch f.Name {
				case "CertificateIssued":
					var p certs.CertificateIssuedPayload
					if json.Unmarshal([]byte(f.Payload), &p) == nil {
						certMgr.OnIssued(ctx, p)
					}
				case "CertificateExpiring":
					var p certs.CertificateExpiringPayload
					if json.Unmarshal([]byte(f.Payload), &p) == nil {
						certMgr.OnExpiring(ctx, p)
					}
				}
				return nil
			},
		},
		{
			// A new consumer starts at the head. It misses nothing: there is no criterion yet, and each
			// start of the service reads them all.
			ConsumerID:      ConsumerAutoResolve,
			Names:           []string{"ReleaseRequestStateChanged", "ToggleChanged"},
			ReplayFromEpoch: false,
			Handle: func(ctx context.Context, _ pgx.Tx, f eventstream.Frame) error {
				if criteria == nil {
					return nil
				}
				var err error
				switch f.Name {
				case "ReleaseRequestStateChanged":
					var p ReleaseRequestStateChangedPayload
					if err = json.Unmarshal([]byte(f.Payload), &p); err == nil && p.QualifiedID != "" {
						return criteria.ReleaseRequestChanged(ctx, p.QualifiedID)
					}
				case "ToggleChanged":
					var p ToggleChangedPayload
					if err = json.Unmarshal([]byte(f.Payload), &p); err == nil && p.Slug != "" {
						return criteria.ToggleChanged(ctx, p.Slug)
					}
				}
				if err != nil {
					log.Warn("ignoring malformed "+f.Name+" payload", "eventId", f.ID, "error", err)
				}
				return nil
			},
		},
	}
}

var _ = peers.RepositoryRef{}
