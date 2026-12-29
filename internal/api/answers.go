package api

import (
	"cmp"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/egress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/names"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/reads"
)

// What the services answer, as docs/openapi.yml has it. A stored value that its enum lacks is an
// error, so a new one goes into the document first.

// each converts a list. It stays null when it was.
func each[From, To any](in []From, convert func(From) (To, error)) ([]To, error) {
	if in == nil {
		return nil, nil
	}
	out := make([]To, 0, len(in))
	for _, v := range in {
		c, err := convert(v)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

func deploymentOf(d reads.DeploymentDTO) (apigen.PdDeploymentDto, error) {
	status, err := apigen.ParsePdDeploymentStatus(d.Status)
	return apigen.PdDeploymentDto{
		ID: d.ID, ApplicationName: d.ApplicationName, EnvironmentName: d.EnvironmentName,
		Version: d.Version, CommitSha: d.CommitSha, RunID: d.RunID, Status: status, ContainerName: d.ContainerName,
		Detail: d.Detail, CreatedAt: d.CreatedAt, FinishedAt: d.FinishedAt, RetiredSettings: d.RetiredSettings,
	}, err
}

func requestOf(r deploy.DeploymentRequestDTO) (none apigen.PdDeploymentRequestDto, _ error) {
	gate, err := apigen.ParsePdQualityGate(r.QualityGate)
	if err != nil {
		return none, err
	}
	var status *apigen.PdDeploymentStatus
	if r.DeploymentStatus != nil {
		s, err := apigen.ParsePdDeploymentStatus(*r.DeploymentStatus)
		if err != nil {
			return none, err
		}
		status = &s
	}
	var auto *apigen.PdAutoResolveDto
	if a := r.AutoResolve; a != nil {
		state, err := apigen.ParsePdAutoResolveState(a.State)
		if err != nil {
			return none, err
		}
		auto = &apigen.PdAutoResolveDto{
			ReleaseRequest: a.ReleaseRequest, ReleaseRequestProjectSlug: a.ProjectSlug, Follows: a.Follows,
			Toggle: a.Toggle, Value: a.Value, State: state, Detail: a.Detail, SetBy: a.SetBy, SetAt: a.SetAt, EndedAt: a.EndedAt,
		}
	}
	return apigen.PdDeploymentRequestDto{
		ID: r.ID, ApplicationName: r.ApplicationName, Variant: r.Variant, Variants: r.Variants, Version: r.Version,
		EnvironmentName: r.EnvironmentName, PackageName: r.PackageName, Priority: r.Priority,
		RepositoryName: r.RepositoryName, ProjectSlug: r.ProjectSlug, QualityGate: gate, GateDetail: r.GateDetail,
		DeploymentID: r.DeploymentID, CreatedAt: r.CreatedAt, GateSettledAt: r.GateSettledAt, DeploymentStatus: status,
		DeployHold: r.DeployHold, ReleaseRequestQualifiedID: r.ReleaseRequestQualifiedID,
		ApprovedBy: r.ApprovedBy, ApprovedAt: r.ApprovedAt, DeclinedBy: r.DeclinedBy, DeclinedAt: r.DeclinedAt,
		AutoResolve: auto,
	}, nil
}

func requestDetailOf(d deploy.DeploymentRequestDetailResponse) (out apigen.DeploymentRequestResponse, err error) {
	if out.DeploymentRequest, err = requestOf(d.DeploymentRequest); err != nil || d.Deployment == nil {
		return out, err
	}
	deployment, err := deploymentOf(*d.Deployment)
	out.Deployment = &deployment
	return out, err
}

func decommissionOf(d reads.DecommissionDTO) (none apigen.PdDecommissionDto, _ error) {
	outcome, err := apigen.ParsePurgeOutcome(d.PurgeOutcome)
	if err != nil {
		return none, err
	}
	removed, _ := each(d.Removed, func(a reads.RemovedArtifactDTO) (apigen.RemovedArtifact, error) {
		return apigen.RemovedArtifact(a), nil
	})
	return apigen.PdDecommissionDto{
		ID: d.ID, ApplicationName: d.ApplicationName, EnvironmentName: d.EnvironmentName, Actor: d.Actor, DecommissionedAt: d.DecommissionedAt,
		Repositories: d.Repositories, PurgeOutcome: outcome, Removed: removed, FailureDetail: d.FailureDetail,
	}, nil
}

func retirementOf(d deploy.DecommissionResponse) apigen.RetirementResponse {
	out := apigen.RetirementResponse{
		ApplicationName: d.ApplicationName, EnvironmentName: d.EnvironmentName,
		CurrentDeploymentID: d.CurrentDeploymentID, PreviousStatus: d.PreviousStatus, DecommissionedIds: d.DecommissionedIDs,
		RemovedArtifacts: nil,
	}
	if d.RemovedArtifacts != nil {
		out.RemovedArtifacts = []apigen.RemovedArtifact{}
	}
	for _, a := range d.RemovedArtifacts {
		out.RemovedArtifacts = append(out.RemovedArtifacts, apigen.RemovedArtifact(a))
	}
	return out
}

func egressTableOf(t egress.ShownTable) apigen.EgressGrantTableDto {
	routes, _ := each(t.Routes, func(r egress.ShownRoute) (apigen.Route, error) {
		var tok *apigen.TokenMetadata
		if r.Token != nil {
			tok = &apigen.TokenMetadata{
				Provider:    r.Token.Provider,
				Owner:       r.Token.Owner,
				Name:        r.Token.Name,
				Description: r.Token.Description,
				ExpiresIn:   r.Token.ExpiresIn,
				Permissions: r.Token.Permissions,
				URL:         r.Token.URL,
				Note:        r.Token.Note,
			}
		}
		return apigen.Route{
			Application: r.Application, Environment: r.Environment, DeployedVersion: r.DeployedVersion,
			Name: r.Name, Target: r.Target, Secret: r.Secret, Inject: r.Inject, Methods: r.Methods,
			ProjectSlug: r.ProjectSlug, Probe: r.Probe, Token: tok,
		}, nil
	})
	refused, _ := each(t.Refused, func(r egress.ShownRefused) (apigen.Refused, error) {
		return apigen.Refused{
			Application: r.Application, DeployedVersion: r.DeployedVersion, Reason: r.Reason, ProjectSlug: r.ProjectSlug,
		}, nil
	})
	return apigen.EgressGrantTableDto{Version: t.Version, Routes: routes, Refused: refused, RefusedText: t.RefusedText}
}

func claimTableOf(t publicclaims.ClaimTableDTO) (apigen.PublicClaimTableDto, error) {
	claims, err := each(t.Claims, func(c publicclaims.GrantedClaim) (apigen.Claim, error) {
		access, err := apigen.ParseClaimAccess(cmp.Or(c.Access, publicclaims.AccessOpen))
		return apigen.Claim{
			Principal: c.Principal, Application: c.Application, Environment: c.Environment, DeployedVersion: c.DeployedVersion,
			Prefix: c.Prefix, Cookies: c.Cookies, Access: access,
		}, err
	})
	if err != nil {
		return apigen.PublicClaimTableDto{}, err
	}
	refused, _ := each(t.Refused, func(r publicclaims.RefusedClaim) (apigen.Refused1, error) { return apigen.Refused1(r), nil })
	issuers := t.Issuers
	if issuers == nil {
		issuers = []string{}
	}
	return apigen.PublicClaimTableDto{Version: t.Version, Claims: claims, Refused: refused, Issuers: issuers}, nil
}

func endpointOf(e endpoints.Shown) (none apigen.DeclaredEndpoint, _ error) {
	kind, err := apigen.ParseDeclaredEndpointKind(e.Kind)
	if err != nil {
		return none, err
	}
	var containerPort *int32
	if e.ContainerPort != nil {
		port := int32(*e.ContainerPort)
		containerPort = &port
	}
	return apigen.DeclaredEndpoint{
		ID: e.ID, EnvironmentName: e.EnvironmentName, ProjectSlug: e.ProjectSlug, ApplicationName: e.ApplicationName, Kind: kind,
		Target: e.Target, Cookies: e.Cookies, ContainerPort: containerPort, Deployed: e.Deployed, Open: e.Open,
		StillServed: e.StillServed, State: e.State, Refused: e.Refused,
		Note: e.Note, DeclaredAt: e.DeclaredAt,
	}, nil
}

func nameListOf(l names.List) (apigen.NameList, error) {
	out := apigen.NameList{Project: l.Project, Names: make([]apigen.SourcedName, 0, len(l.Names))}
	for _, n := range l.Names {
		out.Names = append(out.Names, apigen.SourcedName{Name: n.Name, Exposure: n.Exposure, Target: apigen.NameTarget{Addresses: n.Target.Addresses, Service: n.Target.Service, Cname: n.Target.CNAME}})
	}
	return out, nil
}
