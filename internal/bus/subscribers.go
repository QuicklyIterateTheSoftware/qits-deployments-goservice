package bus

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/toggle"
	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// Durable consumer IDs matching qits-deployments-service.
const (
	ConsumerSoftwareReleased   = "pd-software-released"
	ConsumerRepositoryRenamed  = "pd-repository-rename"
	ConsumerCertificateRollout = "pd-certificate-rollout"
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

// RepositoryRenamedPayload matches Java's RepositoryRenamedPayload.
type RepositoryRenamedPayload struct {
	ProjectID    string `json:"projectId"`
	RepositoryID string `json:"repositoryId"`
	OldName      string `json:"oldName"`
	NewName      string `json:"newName"`
}

// Subscribers constructs the 3 durable eventstream listeners, each gated on toggle.GoActive.
func Subscribers(
	pool *db.Pool,
	tog toggle.Reader,
	releases ReleaseReceiver,
	certMgr *certs.Manager,
	log *slog.Logger,
) []eventstream.Listener {
	if log == nil {
		log = slog.Default()
	}
	active := func(ctx context.Context) bool {
		return tog != nil && tog.GoActive(ctx)
	}
	return []eventstream.Listener{
		{
			ConsumerID:      ConsumerSoftwareReleased,
			Names:           []string{"SoftwareRelease"},
			ReplayFromEpoch: false,
			Selects: func(f eventstream.Frame) bool {
				var p SoftwareReleasePayload
				return json.Unmarshal([]byte(f.Payload), &p) == nil && strings.EqualFold(strings.TrimSpace(p.PackageType), "docker")
			},
			Handle: func(ctx context.Context, _ pgx.Tx, f eventstream.Frame) error {
				if !active(ctx) || releases == nil {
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
				if !active(ctx) {
					return nil
				}
				var p RepositoryRenamedPayload
				if err := json.Unmarshal([]byte(f.Payload), &p); err != nil {
					log.Warn("ignoring malformed RepositoryRenamed payload", "eventId", f.ID, "error", err)
					return nil
				}
				if strings.TrimSpace(p.RepositoryID) == "" || strings.TrimSpace(p.NewName) == "" {
					return nil
				}
				newName := strings.TrimSpace(p.NewName)
				return store.New(pool).RenameOwedReleaseRepository(ctx, store.RenameOwedReleaseRepositoryParams{
					RepoID:   &p.RepositoryID,
					RepoName: &newName,
					Column3:  strings.TrimSpace(p.ProjectID),
				})
			},
		},
		{
			ConsumerID:      ConsumerCertificateRollout,
			Names:           []string{"CertificateIssued", "CertificateExpiring"},
			ReplayFromEpoch: false,
			Handle: func(ctx context.Context, _ pgx.Tx, f eventstream.Frame) error {
				if !active(ctx) || certMgr == nil {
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
	}
}

var _ = peers.RepositoryRef{}
