package domain

import "time"

// Event payload structs matching qits-deployments-service's CanonicalJson wire format (NON_NULL).
// Go's encoding/json sorts struct fields by declaration order or map keys; we declare fields in
// alphabetical order where canonical order matters, and use omitempty for nullable fields to match
// Jackson's NON_NULL inclusion rule.

type EnvironmentCreatedEvent struct {
	CreatedAt       time.Time `json:"createdAt"`
	Designated      bool      `json:"designated"`
	EnvironmentID   string    `json:"environmentId"`
	EnvironmentName string    `json:"environmentName"`
}

type EnvironmentChangedEvent struct {
	ChangedAt       time.Time `json:"changedAt"`
	Designated      bool      `json:"designated"`
	EnvironmentID   string    `json:"environmentId"`
	EnvironmentName string    `json:"environmentName"`
}

type EnvironmentDeletedEvent struct {
	DeletedAt       time.Time `json:"deletedAt"`
	EnvironmentID   string    `json:"environmentId"`
	EnvironmentName string    `json:"environmentName"`
}

type DeploymentQueuedEvent struct {
	ApplicationName string    `json:"applicationName"`
	CommitSha       *string   `json:"commitSha,omitempty"`
	DeploymentID    string    `json:"deploymentId"`
	EnvironmentID   *string   `json:"environmentId,omitempty"`
	EnvironmentName *string   `json:"environmentName,omitempty"`
	ProjectID       *string   `json:"projectId,omitempty"`
	QueuedAt        time.Time `json:"queuedAt"`
	RunID           *string   `json:"runId,omitempty"`
	Version         string    `json:"version"`
}

type DeploymentStartedEvent struct {
	ApplicationName string    `json:"applicationName"`
	CommitSha       *string   `json:"commitSha,omitempty"`
	DeploymentID    string    `json:"deploymentId"`
	EnvironmentID   *string   `json:"environmentId,omitempty"`
	EnvironmentName *string   `json:"environmentName,omitempty"`
	ProjectID       *string   `json:"projectId,omitempty"`
	RunID           *string   `json:"runId,omitempty"`
	StartedAt       time.Time `json:"startedAt"`
	Version         string    `json:"version"`
}

type NavigationEntryEvent struct {
	Label    string  `json:"label"`
	Position int     `json:"position"`
	Slot     string  `json:"slot"`
	Subpath  *string `json:"subpath,omitempty"`
}

type DeploymentEndpointEvent struct {
	Path         string `json:"path"`
	UpstreamHost string `json:"upstreamHost"`
	UpstreamPort int    `json:"upstreamPort"`
}

type DeploymentActiveEvent struct {
	ApiDocsPath     *string                   `json:"apiDocsPath,omitempty"`
	ApplicationName string                    `json:"applicationName"`
	BrowserHost     *string                   `json:"browserHost,omitempty"`
	CommitSha       *string                   `json:"commitSha,omitempty"`
	ContainerName   string                    `json:"containerName"`
	DeploymentID    string                    `json:"deploymentId"`
	Endpoints       []DeploymentEndpointEvent `json:"endpoints"`
	EnvironmentID   *string                   `json:"environmentId,omitempty"`
	EnvironmentName *string                   `json:"environmentName,omitempty"`
	Exposure        string                    `json:"exposure"`
	FinishedAt      time.Time                 `json:"finishedAt"`
	Ingress         *string                   `json:"ingress,omitempty"`
	Navigation      []NavigationEntryEvent    `json:"navigation"`
	ProjectID       *string                   `json:"projectId,omitempty"`
	PublicName      *bool                     `json:"publicName,omitempty"`
	RunID           *string                   `json:"runId,omitempty"`
	Variant         *string                   `json:"variant,omitempty"`
	Version         *string                   `json:"version,omitempty"`

	// EventID and OccurredAt are the event's own, for one that may be sent twice. They are not part of the
	// payload.
	EventID    string    `json:"-"`
	OccurredAt time.Time `json:"-"`
}

type DeploymentFailedEvent struct {
	ApplicationName string    `json:"applicationName"`
	CommitSha       *string   `json:"commitSha,omitempty"`
	DeploymentID    *string   `json:"deploymentId,omitempty"`
	Detail          *string   `json:"detail,omitempty"`
	EnvironmentID   *string   `json:"environmentId,omitempty"`
	EnvironmentName *string   `json:"environmentName,omitempty"`
	FinishedAt      time.Time `json:"finishedAt"`
	ProjectID       *string   `json:"projectId,omitempty"`
	RunID           *string   `json:"runId,omitempty"`
	Status          string    `json:"status"`
	Variant         *string   `json:"variant,omitempty"`
	Version         string    `json:"version"`

	// EventID and OccurredAt are the event's own, for one that may be sent twice. They are not part of the
	// payload.
	EventID    string    `json:"-"`
	OccurredAt time.Time `json:"-"`
}

// DeploymentSkippedEvent is a release that was not deployed on purpose. Detail is the reason.
type DeploymentSkippedEvent struct {
	ApplicationName string    `json:"applicationName"`
	CommitSha       *string   `json:"commitSha,omitempty"`
	DeploymentID    string    `json:"deploymentId"`
	Detail          string    `json:"detail"`
	EnvironmentID   *string   `json:"environmentId,omitempty"`
	EnvironmentName *string   `json:"environmentName,omitempty"`
	FinishedAt      time.Time `json:"finishedAt"`
	ProjectID       *string   `json:"projectId,omitempty"`
	RunID           *string   `json:"runId,omitempty"`
	Variant         *string   `json:"variant,omitempty"`
	Version         string    `json:"version"`

	// EventID and OccurredAt are the event's own, for one that may be sent twice. They are not part of the
	// payload.
	EventID    string    `json:"-"`
	OccurredAt time.Time `json:"-"`
}

type DeploymentRequestDeclinedEvent struct {
	AppName                   string    `json:"appName"`
	DeclinedAt                time.Time `json:"declinedAt"`
	DeclinedBy                *string   `json:"declinedBy,omitempty"`
	DeploymentRequestID       string    `json:"deploymentRequestId"`
	Environment               string    `json:"environment"`
	Note                      *string   `json:"note,omitempty"`
	ProjectID                 *string   `json:"projectId,omitempty"`
	ReleaseRequestQualifiedID string    `json:"releaseRequestQualifiedId"`
	Version                   string    `json:"version"`
}

type ApplicationRollbackRequestedEvent struct {
	ApplicationName string    `json:"applicationName"`
	DeploymentID    string    `json:"deploymentId"`
	EnvironmentID   string    `json:"environmentId"`
	EnvironmentName string    `json:"environmentName"`
	FromVersion     string    `json:"fromVersion"`
	ProjectID       *string   `json:"projectId,omitempty"`
	Reason          string    `json:"reason"`
	RequestedAt     time.Time `json:"requestedAt"`
	RequestedBy     *string   `json:"requestedBy,omitempty"`
	ToVersion       string    `json:"toVersion"`

	// EventID is the event's own id, which the rollback's deployment names as its cause. It is not
	// part of the payload.
	EventID string `json:"-"`
}
