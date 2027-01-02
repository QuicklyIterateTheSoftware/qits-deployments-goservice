package contracts_test

import (
	"testing"

	"qits.wohlben.eu/qits-integrations-golib/contracts"
	"qits.wohlben.eu/qits-integrations-golib/entitydocs"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

// entityDocs are this service's entity docs: the ER diagram of its database and
// the entity exposure map, from the migrations and the sqlc models.
// .config/qits/release.yml declares the files (contracts.entities,
// contracts.database), so the release publishes them.
var entityDocs = entitydocs.Options{
	Units:   []entitydocs.Unit{{Name: "deployments", Schema: "migrations"}},
	OpenAPI: contracts.OpenAPIFile,
	Tables: map[string]entitydocs.Marking{
		"pd_auto_resolve":         entitydocs.Domain("setAutoResolve", "removeAutoResolve", "listDeploymentRequests", "getDeploymentRequest", "approveDeploymentRequest", "declineDeploymentRequest", "listToggleClaims"),
		"pd_decommission":         entitydocs.Domain("decommissionApplication", "listDecommissions"),
		"pd_deployment":           entitydocs.Domain("listDeployments", "listApplications", "getEnvironment", "getDeploymentRequest", "approveDeploymentRequest", "declineDeploymentRequest", "setAutoResolve", "removeAutoResolve", "listPins", "getRepositoryActiveDeployments", "listNames", "getBackupPlan", "streamDeployments", "scaleApplication", "restartApplication", "startApplication", "redeployApplication", "rollbackApplication", "retireApplication", "decommissionApplication"),
		"pd_deployment_access":    entitydocs.Domain("listNames", "listEndpoints"),
		"pd_deployment_request":   entitydocs.Domain("listDeploymentRequests", "getDeploymentRequest", "approveDeploymentRequest", "declineDeploymentRequest", "setAutoResolve", "removeAutoResolve", "getRepositoryActiveDeployments", "softwareReleased"),
		"pd_egress_declaration":   entitydocs.Domain("getEgressGrants"),
		"pd_egress_grant_table":   entitydocs.Domain("getEgressGrants"),
		"pd_endpoint":             entitydocs.Domain("listEndpoints", "getPublicEdge", "listPublicNames"),
		"pd_endpoint_decision":    entitydocs.Technical("Retired endpoint approval/refusal decisions (qits-5278); nothing reads or writes it anymore, retained only for rollback safety"),
		"pd_endpoint_declaration": entitydocs.Domain("listEndpoints"),
		"pd_environment":          entitydocs.Domain("listEnvironments", "createEnvironment", "getEnvironment", "updateEnvironment", "deleteEnvironment", "listEnvironmentLinks"),
		"pd_move":                 entitydocs.Domain("moveApplication", "listMoves"),
		"pd_nodes_wait":           entitydocs.Technical("Bookkeeping of in-flight waits on nodes-control so restarts neither reset wait timers nor file duplicate alerts; no API hands it out"),
		"pd_owed_release":         entitydocs.Technical("Durable work-queue of incoming SoftwareRelease events and manual asks awaiting request creation and retry bookkeeping; no API hands it out"),
		"pd_pending_verdict":      entitydocs.Technical("Transactional outbox of unsettled deployment verdict events and post-verdict cleanup actions for crash recovery; no API hands it out"),
		"pd_prepared_spec":        entitydocs.Technical("Cached parsed deployments.yml spec snapshot stored during hand-started service takeovers and rename swaps for crash recovery; no API hands it out"),
		"pd_project":              entitydocs.Projection("qits-projects:Project"),
		"pd_public_claim_table":   entitydocs.Technical("Retired legacy public claim table from the pre-Go schema (replaced by certificate-based public ingress and pd_endpoint); no Go code or API reads or writes it"),
		"pd_public_declaration":   entitydocs.Technical("Retired legacy public claim declarations from the pre-Go schema (superseded by pd_endpoint_declaration); no Go code or API reads or writes it"),
		"pd_public_ingress_node":  entitydocs.Domain("listPublicNames", "getPublicEdge", "moveApplication"),
		"pd_publish_owner":        entitydocs.Technical("Legacy published-port ownership records cleaned up on retire and decommission; superseded by pd_endpoint and no API hands it out"),
		"pd_rename_swap":          entitydocs.Technical("In-flight crash-recovery state for rename swaps stopping a predecessor before starting its successor (qits-5967); deleted on settlement and no API hands it out"),
		"pd_repository_component": entitydocs.Projection("qits-githost:Repository"),
		"pd_resource":             entitydocs.Domain("listDatabaseClaims", "listIdpClientClaims", "getBackupPlan", "createBackupDatabaseAccess", "deleteBackupDatabaseAccess"),
		// Returned in RetireResponse.databases with dropAfter/keptBecause; no standalone GET list endpoint.
		"pd_resource_drop": entitydocs.Domain("retireApplication"),
		"pd_service":       entitydocs.Domain("listServices", "upsertService", "deleteService", "listApplications", "getEnvironment", "listEnvironmentLinks"),
		"pd_service_home":  entitydocs.Domain("listServiceHomes", "compareServiceHome", "moveServiceHome"),
		"pd_service_link":  entitydocs.Domain("listEnvironmentLinks", "listServices", "upsertService", "deleteService", "listApplications", "getEnvironment"),
		"pd_setting":       entitydocs.Domain("listSettings", "putSetting", "deleteSetting", "previewSettings"),
	},
}

// TestEntityDiagram keeps docs/database/deployments.md current. The entity-diagram
// automation runs it with QITS_GOLDEN_UPDATE=true.
func TestEntityDiagram(t *testing.T) {
	o := entityDocs
	o.DSN = pgtest.DSN(t)
	entitydocs.CheckDiagrams(t, o)
}

// TestEntityExposure keeps docs/entities.json current and every table marked.
// The entity-exposure automation runs it with QITS_GOLDEN_UPDATE=true.
func TestEntityExposure(t *testing.T) {
	o := entityDocs
	o.DSN = pgtest.DSN(t)
	entitydocs.CheckExposure(t, o)
}
