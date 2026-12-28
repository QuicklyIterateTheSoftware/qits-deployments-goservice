package store

import (
	"context"
	"testing"
)

// TestEveryQueryFailsOnAClosedPool calls each generated method against a pool that is shut, so the
// error return after Query/QueryRow/Exec runs for all of them. Nothing is seeded: the call must
// fail before it matters.
func TestEveryQueryFailsOnAClosedPool(t *testing.T) {
	pool := open(t)
	pool.Close()
	q := New(pool)
	ctx := context.Background()

	calls := map[string]func() error{
		// core_reads
		"DeleteSetting":               func() error { _, e := q.DeleteSetting(ctx, DeleteSettingParams{}); return e },
		"GetSetting":                  func() error { _, e := q.GetSetting(ctx, GetSettingParams{}); return e },
		"ListAllDeploymentsDesc":      func() error { _, e := q.ListAllDeploymentsDesc(ctx); return e },
		"ListAppNamesForRepoFromOwed": func() error { _, e := q.ListAppNamesForRepoFromOwed(ctx, nil); return e },
		"ListAppNamesForRepoFromRequests": func() error {
			_, e := q.ListAppNamesForRepoFromRequests(ctx, ListAppNamesForRepoFromRequestsParams{})
			return e
		},
		"ListDatabaseClaims": func() error { _, e := q.ListDatabaseClaims(ctx); return e },
		"ListDecommissionsByAppAndEnv": func() error {
			_, e := q.ListDecommissionsByAppAndEnv(ctx, ListDecommissionsByAppAndEnvParams{})
			return e
		},
		"GetLatestDecommissionAt": func() error {
			_, e := q.GetLatestDecommissionAt(ctx, GetLatestDecommissionAtParams{})
			return e
		},
		"ListLatestDecommissions":               func() error { _, e := q.ListLatestDecommissions(ctx); return e },
		"ListDeploymentsByApplicationNamesDesc": func() error { _, e := q.ListDeploymentsByApplicationNamesDesc(ctx, nil); return e },
		"ListDeploymentsByEnvironment":          func() error { _, e := q.ListDeploymentsByEnvironment(ctx, nil); return e },
		"ListDeploymentsByIDs":                  func() error { _, e := q.ListDeploymentsByIDs(ctx, nil); return e },
		"ListIdpClientClaims":                   func() error { _, e := q.ListIdpClientClaims(ctx); return e },
		"ListPendingRequestsForRepo":            func() error { _, e := q.ListPendingRequestsForRepo(ctx, ListPendingRequestsForRepoParams{}); return e },
		"ListRepoIDsByRepoNameFromOwed":         func() error { _, e := q.ListRepoIDsByRepoNameFromOwed(ctx, nil); return e },
		"ListRepoIDsByRepoNameFromRequests":     func() error { _, e := q.ListRepoIDsByRepoNameFromRequests(ctx, nil); return e },
		"ListResourcesForAppAndEnv":             func() error { _, e := q.ListResourcesForAppAndEnv(ctx, ListResourcesForAppAndEnvParams{}); return e },
		"ListSettings":                          func() error { _, e := q.ListSettings(ctx, ListSettingsParams{}); return e },
		"UpsertSetting":                         func() error { _, e := q.UpsertSetting(ctx, UpsertSettingParams{}); return e },
		// deployments
		"ApproveDeploymentRequestRow": func() error { return q.ApproveDeploymentRequestRow(ctx, ApproveDeploymentRequestRowParams{}) },
		"BeginOwedAttempt":            func() error { _, e := q.BeginOwedAttempt(ctx, ""); return e },
		"UncountOwedAttempt":          func() error { return q.UncountOwedAttempt(ctx, "") },
		"ExplainOwedAttempt":          func() error { return q.ExplainOwedAttempt(ctx, ExplainOwedAttemptParams{}) },
		"ListRequestsOfRelease":       func() error { _, e := q.ListRequestsOfRelease(ctx, ListRequestsOfReleaseParams{}); return e },
		"DeclineDeploymentRequestRow": func() error { return q.DeclineDeploymentRequestRow(ctx, DeclineDeploymentRequestRowParams{}) },
		"DecommissionActiveDeploymentsForPlace": func() error {
			return q.DecommissionActiveDeploymentsForPlace(ctx, DecommissionActiveDeploymentsForPlaceParams{})
		},
		"DeleteSettingsForPlace": func() error { return q.DeleteSettingsForPlace(ctx, DeleteSettingsForPlaceParams{}) },
		"FindApprovedDeploymentRequest": func() error {
			_, e := q.FindApprovedDeploymentRequest(ctx, FindApprovedDeploymentRequestParams{})
			return e
		},
		"FindDeploymentRequestByDeploymentID": func() error { _, e := q.FindDeploymentRequestByDeploymentID(ctx, nil); return e },
		"FindNewestDeploymentRequestForAppVersion": func() error {
			_, e := q.FindNewestDeploymentRequestForAppVersion(ctx, FindNewestDeploymentRequestForAppVersionParams{})
			return e
		},
		"GetDeploymentByID":                 func() error { _, e := q.GetDeploymentByID(ctx, ""); return e },
		"GetDeploymentRequestByID":          func() error { _, e := q.GetDeploymentRequestByID(ctx, ""); return e },
		"GetDeploymentRequestByIDForUpdate": func() error { _, e := q.GetDeploymentRequestByIDForUpdate(ctx, ""); return e },
		"InsertDecommission":                func() error { return q.InsertDecommission(ctx, InsertDecommissionParams{}) },
		"InsertDeployment":                  func() error { _, e := q.InsertDeployment(ctx, InsertDeploymentParams{}); return e },
		"InsertDeploymentRequest":           func() error { _, e := q.InsertDeploymentRequest(ctx, InsertDeploymentRequestParams{}); return e },
		"ListActiveAndDeployingDeployments": func() error { _, e := q.ListActiveAndDeployingDeployments(ctx); return e },
		"ListActiveDeployments":             func() error { _, e := q.ListActiveDeployments(ctx); return e },
		"ListDeploymentRequestsByEnvironment": func() error {
			_, e := q.ListDeploymentRequestsByEnvironment(ctx, ListDeploymentRequestsByEnvironmentParams{})
			return e
		},
		"ListDeploymentRequestsByProjects": func() error { _, e := q.ListDeploymentRequestsByProjects(ctx, nil); return e },
		"ListDeploymentRequestsByReleaseQualifiedIDForUpdate": func() error {
			_, e := q.ListDeploymentRequestsByReleaseQualifiedIDForUpdate(ctx, nil)
			return e
		},
		"ListDeploymentRequestsByRepoVersion": func() error {
			_, e := q.ListDeploymentRequestsByRepoVersion(ctx, ListDeploymentRequestsByRepoVersionParams{})
			return e
		},
		"ListDeploymentRequestsByReposVersion": func() error {
			_, e := q.ListDeploymentRequestsByReposVersion(ctx, ListDeploymentRequestsByReposVersionParams{})
			return e
		},
		"ListHeldDeploymentRequests": func() error { _, e := q.ListHeldDeploymentRequests(ctx, ""); return e },
		"ListKnownRepositories":      func() error { _, e := q.ListKnownRepositories(ctx, nil); return e },
		"ListApplicationRepositories": func() error {
			_, e := q.ListApplicationRepositories(ctx, ListApplicationRepositoriesParams{})
			return e
		},
		"ListApplicationRollbackFloors": func() error {
			_, e := q.ListApplicationRollbackFloors(ctx, ListApplicationRollbackFloorsParams{})
			return e
		},
		"IsProjectOfReleases":              func() error { _, e := q.IsProjectOfReleases(ctx, ""); return e },
		"ListProjects":                     func() error { _, e := q.ListProjects(ctx); return e },
		"ListDeploymentsByApplicationDesc": func() error { _, e := q.ListDeploymentsByApplicationDesc(ctx, ""); return e },
		"ListDeploymentsForPlaceDesc": func() error {
			_, e := q.ListDeploymentsForPlaceDesc(ctx, ListDeploymentsForPlaceDescParams{})
			return e
		},
		"ListDistinctVersionsForApplication": func() error { _, e := q.ListDistinctVersionsForApplication(ctx, ""); return e },
		"ListHeldRequestsNeedingIssue":       func() error { _, e := q.ListHeldRequestsNeedingIssue(ctx); return e },
		"ListHeldSpecDeployments":            func() error { _, e := q.ListHeldSpecDeployments(ctx); return e },
		"ListInFlightDeployments":            func() error { _, e := q.ListInFlightDeployments(ctx); return e },
		"ListLatestObservableDeployments":    func() error { _, e := q.ListLatestObservableDeployments(ctx); return e },
		"ListNonSecretSettingReferences": func() error {
			_, e := q.ListNonSecretSettingReferences(ctx, ListNonSecretSettingReferencesParams{})
			return e
		},
		"ListOpenHoldIssues":                    func() error { _, e := q.ListOpenHoldIssues(ctx); return e },
		"ListOrphanedOwedReleases":              func() error { _, e := q.ListOrphanedOwedReleases(ctx, nil); return e },
		"ListProjectsOfVersion":                 func() error { _, e := q.ListProjectsOfVersion(ctx, ListProjectsOfVersionParams{}); return e },
		"ListRepositoryNamesForPackage":         func() error { _, e := q.ListRepositoryNamesForPackage(ctx, nil); return e },
		"ListUnsettledDeploymentRequestsForApp": func() error { _, e := q.ListUnsettledDeploymentRequestsForApp(ctx, ""); return e },
		"FillOwedReleaseProject":                func() error { return q.FillOwedReleaseProject(ctx, FillOwedReleaseProjectParams{}) },
		"ListStoredRepositoryNames":             func() error { _, e := q.ListStoredRepositoryNames(ctx, ""); return e },
		"ReplaceRepositoryName":                 func() error { _, e := q.ReplaceRepositoryName(ctx, ReplaceRepositoryNameParams{}); return e },
		"ResolveDeploymentRequestHoldIssue": func() error {
			return q.ResolveDeploymentRequestHoldIssue(ctx, ResolveDeploymentRequestHoldIssueParams{})
		},
		"SetDeploymentRequestHoldIssue":   func() error { return q.SetDeploymentRequestHoldIssue(ctx, SetDeploymentRequestHoldIssueParams{}) },
		"SettleOwedRelease":               func() error { return q.SettleOwedRelease(ctx, SettleOwedReleaseParams{}) },
		"UpdateDeploymentContainerName":   func() error { return q.UpdateDeploymentContainerName(ctx, UpdateDeploymentContainerNameParams{}) },
		"UpdateDeploymentDetailOnly":      func() error { return q.UpdateDeploymentDetailOnly(ctx, UpdateDeploymentDetailOnlyParams{}) },
		"SetDeploymentSpec":               func() error { return q.SetDeploymentSpec(ctx, SetDeploymentSpecParams{}) },
		"UpdateDeploymentRetiredSettings": func() error { return q.UpdateDeploymentRetiredSettings(ctx, UpdateDeploymentRetiredSettingsParams{}) },
		"UpdateDeploymentStatus":          func() error { return q.UpdateDeploymentStatus(ctx, UpdateDeploymentStatusParams{}) },
		"UpsertOwedRelease":               func() error { _, e := q.UpsertOwedRelease(ctx, UpsertOwedReleaseParams{}); return e },
		// egress_public
		"DeletePublishOwnerByID":         func() error { return q.DeletePublishOwnerByID(ctx, "") },
		"GetEgressDeclaration":           func() error { _, e := q.GetEgressDeclaration(ctx, ""); return e },
		"GetEgressGrantTable":            func() error { _, e := q.GetEgressGrantTable(ctx); return e },
		"GetPublicClaimTable":            func() error { _, e := q.GetPublicClaimTable(ctx); return e },
		"GetPublicDeclaration":           func() error { _, e := q.GetPublicDeclaration(ctx, ""); return e },
		"ListEgressDeclarationsByIDs":    func() error { _, e := q.ListEgressDeclarationsByIDs(ctx, nil); return e },
		"ListPublicDeclarationsByIDs":    func() error { _, e := q.ListPublicDeclarationsByIDs(ctx, nil); return e },
		"ListPublishOwnersByEnvironment": func() error { _, e := q.ListPublishOwnersByEnvironment(ctx, ""); return e },
		"UpsertEgressDeclaration":        func() error { return q.UpsertEgressDeclaration(ctx, UpsertEgressDeclarationParams{}) },
		"UpsertEgressGrantTable":         func() error { return q.UpsertEgressGrantTable(ctx, UpsertEgressGrantTableParams{}) },
		"UpsertPublicClaimTable":         func() error { return q.UpsertPublicClaimTable(ctx, UpsertPublicClaimTableParams{}) },
		"UpsertPublicDeclaration":        func() error { return q.UpsertPublicDeclaration(ctx, UpsertPublicDeclarationParams{}) },
		"UpsertPublishOwner":             func() error { return q.UpsertPublishOwner(ctx, UpsertPublishOwnerParams{}) },
		// endpoints
		"DeleteEndpoints": func() error { return q.DeleteEndpoints(ctx, nil) },
		"GetEndpointDeclaration": func() error {
			_, e := q.GetEndpointDeclaration(ctx, GetEndpointDeclarationParams{})
			return e
		},
		"ListEndpointPlaces":              func() error { _, e := q.ListEndpointPlaces(ctx); return e },
		"ListEndpoints":                   func() error { _, e := q.ListEndpoints(ctx); return e },
		"ListRefusedEndpointDeclarations": func() error { _, e := q.ListRefusedEndpointDeclarations(ctx); return e },
		"LockEndpoints":                   func() error { return q.LockEndpoints(ctx) },
		"UpsertEndpoint":                  func() error { return q.UpsertEndpoint(ctx, UpsertEndpointParams{}) },
		"UpsertEndpointDeclaration":       func() error { return q.UpsertEndpointDeclaration(ctx, UpsertEndpointDeclarationParams{}) },
		// environments
		"ClearDesignatedEnvironments":     func() error { return q.ClearDesignatedEnvironments(ctx, "") },
		"DeleteDeploymentsByEnvironment":  func() error { return q.DeleteDeploymentsByEnvironment(ctx, nil) },
		"DeleteEnvironment":               func() error { return q.DeleteEnvironment(ctx, "") },
		"DeleteServiceByID":               func() error { return q.DeleteServiceByID(ctx, "") },
		"DeleteServiceLinksByEnvironment": func() error { return q.DeleteServiceLinksByEnvironment(ctx, "") },
		"DeleteServiceLinksByService":     func() error { return q.DeleteServiceLinksByService(ctx, "") },
		"GetDesignatedEnvironment":        func() error { _, e := q.GetDesignatedEnvironment(ctx); return e },
		"GetEnvironmentByID":              func() error { _, e := q.GetEnvironmentByID(ctx, ""); return e },
		"GetEnvironmentByName":            func() error { _, e := q.GetEnvironmentByName(ctx, ""); return e },
		"GetServiceByName":                func() error { _, e := q.GetServiceByName(ctx, ""); return e },
		"InsertEnvironment":               func() error { _, e := q.InsertEnvironment(ctx, InsertEnvironmentParams{}); return e },
		"InsertService":                   func() error { _, e := q.InsertService(ctx, InsertServiceParams{}); return e },
		"InsertServiceLink":               func() error { return q.InsertServiceLink(ctx, InsertServiceLinkParams{}) },
		"ListAllServiceLinks":             func() error { _, e := q.ListAllServiceLinks(ctx); return e },
		"ListEnvironments":                func() error { _, e := q.ListEnvironments(ctx); return e },
		"ListServiceLinksByEnvironment":   func() error { _, e := q.ListServiceLinksByEnvironment(ctx, ""); return e },
		"ListServiceLinksByService":       func() error { _, e := q.ListServiceLinksByService(ctx, ""); return e },
		"ListServices":                    func() error { _, e := q.ListServices(ctx); return e },
		"UpdateEnvironment":               func() error { _, e := q.UpdateEnvironment(ctx, UpdateEnvironmentParams{}); return e },
		"UpdateService":                   func() error { _, e := q.UpdateService(ctx, UpdateServiceParams{}); return e },
		// resources
		"DeleteResourceByID":          func() error { return q.DeleteResourceByID(ctx, "") },
		"GetResourceOne":              func() error { _, e := q.GetResourceOne(ctx, GetResourceOneParams{}); return e },
		"InsertResource":              func() error { _, e := q.InsertResource(ctx, InsertResourceParams{}); return e },
		"ListResourcesByClientID":     func() error { _, e := q.ListResourcesByClientID(ctx, nil); return e },
		"ListResourcesByDatabase":     func() error { _, e := q.ListResourcesByDatabase(ctx, nil); return e },
		"ListResourcesByRole":         func() error { _, e := q.ListResourcesByRole(ctx, nil); return e },
		"TransferResourceApplication": func() error { return q.TransferResourceApplication(ctx, TransferResourceApplicationParams{}) },
		"UpdateResourceBoot":          func() error { return q.UpdateResourceBoot(ctx, UpdateResourceBootParams{}) },
		"UpdateResourceProvisioned":   func() error { return q.UpdateResourceProvisioned(ctx, UpdateResourceProvisionedParams{}) },
		// resource_drops
		"ClearResourceDrop":         func() error { _, e := q.ClearResourceDrop(ctx, ""); return e },
		"DeleteOrphanResourceDrops": func() error { _, e := q.DeleteOrphanResourceDrops(ctx); return e },
		"GetResourceDrop":           func() error { _, e := q.GetResourceDrop(ctx, ""); return e },
		"IsDroppingResourcesOf": func() error {
			_, e := q.IsDroppingResourcesOf(ctx, IsDroppingResourcesOfParams{})
			return e
		},
		"ClaimResourceDrop":        func() error { _, e := q.ClaimResourceDrop(ctx, ClaimResourceDropParams{}); return e },
		"UnclaimResourceDrop":      func() error { return q.UnclaimResourceDrop(ctx, UnclaimResourceDropParams{}) },
		"ClearResourceDropDate":    func() error { _, e := q.ClearResourceDropDate(ctx, ""); return e },
		"ClearResourceDropDatesOf": func() error { return q.ClearResourceDropDatesOf(ctx, ClearResourceDropDatesOfParams{}) },
		"RenewResourceDropHolds":   func() error { return q.RenewResourceDropHolds(ctx, RenewResourceDropHoldsParams{}) },
		"HoldResourceDrops":        func() error { return q.HoldResourceDrops(ctx, HoldResourceDropsParams{}) },
		"ReleaseResourceDropHolds": func() error { return q.ReleaseResourceDropHolds(ctx, ReleaseResourceDropHoldsParams{}) },
		"ListResourceDropsOfApplication": func() error {
			_, e := q.ListResourceDropsOfApplication(ctx, ListResourceDropsOfApplicationParams{})
			return e
		},
		"ListDueResourceDrops":       func() error { _, e := q.ListDueResourceDrops(ctx, at(0)); return e },
		"ListResourcesInEnvironment": func() error { _, e := q.ListResourcesInEnvironment(ctx, nil); return e },
		"MarkResourcesForDrop":       func() error { _, e := q.MarkResourcesForDrop(ctx, MarkResourcesForDropParams{}); return e },
		"MarkRetiredResourcesForDrop": func() error {
			_, e := q.MarkRetiredResourcesForDrop(ctx, MarkRetiredResourcesForDropParams{})
			return e
		},
		// auto_resolve
		"SetAutoResolve":          func() error { return q.SetAutoResolve(ctx, SetAutoResolveParams{}) },
		"DeleteAutoResolve":       func() error { return q.DeleteAutoResolve(ctx, "") },
		"ListAutoResolves":        func() error { _, e := q.ListAutoResolves(ctx, nil); return e },
		"GetWaitingAutoResolve":   func() error { _, e := q.GetWaitingAutoResolve(ctx, ""); return e },
		"ListWaitingAutoResolves": func() error { _, e := q.ListWaitingAutoResolves(ctx, ListWaitingAutoResolvesParams{}); return e },
		"MeetAutoResolve":         func() error { _, e := q.MeetAutoResolve(ctx, MeetAutoResolveParams{}); return e },
		"EndAutoResolve":          func() error { _, e := q.EndAutoResolve(ctx, EndAutoResolveParams{}); return e },
		"NoteAutoResolve":         func() error { return q.NoteAutoResolve(ctx, NoteAutoResolveParams{}) },
		"ExplainAutoResolve":      func() error { return q.ExplainAutoResolve(ctx, ExplainAutoResolveParams{}) },
		"ListHeldReleaseRequests": func() error { _, e := q.ListHeldReleaseRequests(ctx); return e },
		"ListToggleWaits":         func() error { _, e := q.ListToggleWaits(ctx); return e },
		"ForgetHoldIssue":         func() error { return q.ForgetHoldIssue(ctx, ForgetHoldIssueParams{}) },
		"SetAutoResolveIssue":     func() error { return q.SetAutoResolveIssue(ctx, SetAutoResolveIssueParams{}) },
		"UnmarkLiveResourceDrops": func() error { _, e := q.UnmarkLiveResourceDrops(ctx); return e },
	}
	if len(calls) != 154 {
		t.Fatalf("expected one entry per generated method (154), have %d", len(calls))
	}
	for name, call := range calls {
		if err := call(); err == nil {
			t.Errorf("%s: expected an error from a closed pool", name)
		}
	}
}
