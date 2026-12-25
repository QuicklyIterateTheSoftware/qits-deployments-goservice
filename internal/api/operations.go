package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/names"
	"qits.wohlben.eu/qits-integrations-golib/apicall"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
)

// The operations of docs/openapi.yml, in the order of rules.

func (h *Handlers) ListEnvironments(ctx context.Context, _ apigen.ListEnvironmentsCall) (apigen.ListEnvironmentsAnswer, error) {
	return patiently(ctx, h, apigen.OpListEnvironments, func() (apigen.ListEnvironmentsAnswer, error) {
		res, err := h.Topology.ListEnvironments(ctx)
		if err != nil {
			return apigen.ListEnvironmentsAnswer{}, err
		}
		return apigen.ListEnvironments200(apigen.ListEnvironmentsResponse{Environments: res}), nil
	})
}

func (h *Handlers) CreateEnvironment(ctx context.Context, call apigen.CreateEnvironmentCall) (apigen.CreateEnvironmentAnswer, error) {
	refused := refusals[apigen.CreateEnvironmentAnswer]{400: apigen.CreateEnvironment400, 409: apigen.CreateEnvironment409}
	req, err := call.Body(maxBody)
	if err != nil {
		return refuse(unreadable(err, "topology.CreateEnvironmentRequest"), refused)
	}
	env, err := h.Topology.CreateEnvironment(ctx, req)
	if err != nil {
		return refuse(err, refused)
	}
	return apigen.CreateEnvironment201(apigen.EnvironmentResponse{Environment: env.PdEnvironmentDto}), nil
}

func (h *Handlers) GetEnvironment(ctx context.Context, call apigen.GetEnvironmentCall) (apigen.GetEnvironmentAnswer, error) {
	return patiently(ctx, h, apigen.OpGetEnvironment, func() (apigen.GetEnvironmentAnswer, error) {
		id, err := h.environmentID(ctx, call.EnvironmentID())
		if err != nil {
			return apigen.GetEnvironmentAnswer{}, err
		}
		res, err := h.Topology.GetEnvironment(ctx, id)
		if err != nil {
			return refuse(err, refusals[apigen.GetEnvironmentAnswer]{404: apigen.GetEnvironment404})
		}
		return apigen.GetEnvironment200(apigen.EnvironmentResponse{Environment: res.PdEnvironmentDto}), nil
	})
}

func (h *Handlers) UpdateEnvironment(ctx context.Context, call apigen.UpdateEnvironmentCall) (apigen.UpdateEnvironmentAnswer, error) {
	refused := refusals[apigen.UpdateEnvironmentAnswer]{400: apigen.UpdateEnvironment400, 404: apigen.UpdateEnvironment404, 409: apigen.UpdateEnvironment409, 502: apigen.UpdateEnvironment502}
	req, err := call.Body(maxBody)
	if err != nil {
		return refuse(unreadable(err, "topology.UpdateEnvironmentRequest"), refused)
	}
	id, err := h.environmentID(ctx, call.EnvironmentID())
	if err != nil {
		return refuse(err, refused)
	}
	env, err := h.Topology.UpdateEnvironment(ctx, id, orZero(req))
	if err != nil {
		return refuse(err, refused)
	}
	return apigen.UpdateEnvironment200(apigen.EnvironmentResponse{Environment: env.PdEnvironmentDto}), nil
}

func (h *Handlers) DeleteEnvironment(ctx context.Context, call apigen.DeleteEnvironmentCall) (apigen.DeleteEnvironmentAnswer, error) {
	id, err := h.environmentID(ctx, call.EnvironmentID())
	if err == nil {
		err = h.Topology.DeleteEnvironment(ctx, id)
	}
	if err != nil {
		return refuse(err, refusals[apigen.DeleteEnvironmentAnswer]{404: apigen.DeleteEnvironment404, 409: apigen.DeleteEnvironment409, 502: apigen.DeleteEnvironment502})
	}
	return apigen.DeleteEnvironment204(), nil
}

func (h *Handlers) ListEnvironmentLinks(ctx context.Context, call apigen.ListEnvironmentLinksCall) (apigen.ListEnvironmentLinksAnswer, error) {
	return patiently(ctx, h, apigen.OpListEnvironmentLinks, func() (apigen.ListEnvironmentLinksAnswer, error) {
		id, err := h.environmentID(ctx, call.EnvironmentID())
		if err != nil {
			return apigen.ListEnvironmentLinksAnswer{}, err
		}
		res, err := h.Topology.ListEnvironmentLinks(ctx, id)
		if err != nil {
			return refuse(err, refusals[apigen.ListEnvironmentLinksAnswer]{404: apigen.ListEnvironmentLinks404})
		}
		return apigen.ListEnvironmentLinks200(apigen.ListLinksResponse{Services: res}), nil
	})
}

func (h *Handlers) ListServices(ctx context.Context, _ apigen.ListServicesCall) (apigen.ListServicesAnswer, error) {
	return patiently(ctx, h, apigen.OpListServices, func() (apigen.ListServicesAnswer, error) {
		res, err := h.Topology.ListServices(ctx)
		if err != nil {
			return apigen.ListServicesAnswer{}, err
		}
		return apigen.ListServices200(apigen.ListServicesResponse{Services: res}), nil
	})
}

func (h *Handlers) UpsertService(ctx context.Context, call apigen.UpsertServiceCall) (apigen.UpsertServiceAnswer, error) {
	refused := refusals[apigen.UpsertServiceAnswer]{400: apigen.UpsertService400, 404: apigen.UpsertService404}
	req, err := call.Body(maxBody)
	if err != nil {
		return refuse(unreadable(err, "topology.UpsertServiceRequest"), refused)
	}
	service := orZero(req)
	for i, ref := range service.EnvironmentIds {
		if service.EnvironmentIds[i], err = h.environmentID(ctx, ref); err != nil {
			return apigen.UpsertServiceAnswer{}, err
		}
	}
	svc, created, err := h.Topology.UpsertService(ctx, call.Name(), service)
	if err != nil {
		return refuse(err, refused)
	}
	if created {
		return apigen.UpsertService201(apigen.ServiceResponse{Service: svc}), nil
	}
	return apigen.UpsertService200(apigen.ServiceResponse{Service: svc}), nil
}

func (h *Handlers) DeleteService(ctx context.Context, call apigen.DeleteServiceCall) (apigen.DeleteServiceAnswer, error) {
	if err := h.Topology.DeleteService(ctx, call.Name()); err != nil {
		return refuse(err, refusals[apigen.DeleteServiceAnswer]{404: apigen.DeleteService404})
	}
	return apigen.DeleteService204(), nil
}

func (h *Handlers) ListSettings(ctx context.Context, call apigen.ListSettingsCall) (apigen.ListSettingsAnswer, error) {
	return patiently(ctx, h, apigen.OpListSettings, func() (apigen.ListSettingsAnswer, error) {
		res, err := h.Settings.List(ctx, call.Application(), call.Environment())
		if err != nil {
			return refuse(err, refusals[apigen.ListSettingsAnswer]{400: apigen.ListSettings400})
		}
		return apigen.ListSettings200(apigen.ListSettingsResponse{Settings: res}), nil
	})
}

func (h *Handlers) PutSetting(ctx context.Context, call apigen.PutSettingCall) (apigen.PutSettingAnswer, error) {
	refused := refusals[apigen.PutSettingAnswer]{400: apigen.PutSetting400}
	req, err := call.Body(maxBody)
	if err != nil {
		return refuse(unreadable(err, "settings.PutSettingRequest"), refused)
	}
	dto, err := h.Settings.Put(ctx, call.Application(), call.Environment(), call.Key(), &req, actorFrom(ctx))
	if err != nil {
		return refuse(err, refused)
	}
	return apigen.PutSetting200(dto), nil
}

func (h *Handlers) DeleteSetting(ctx context.Context, call apigen.DeleteSettingCall) (apigen.DeleteSettingAnswer, error) {
	if err := h.Settings.Delete(ctx, call.Application(), call.Environment(), call.Key()); err != nil {
		return refuse(err, refusals[apigen.DeleteSettingAnswer]{400: apigen.DeleteSetting400, 404: apigen.DeleteSetting404})
	}
	return apigen.DeleteSetting204(), nil
}

func (h *Handlers) PreviewSettings(ctx context.Context, call apigen.PreviewSettingsCall) (apigen.PreviewSettingsAnswer, error) {
	return patiently(ctx, h, apigen.OpPreviewSettings, func() (apigen.PreviewSettingsAnswer, error) {
		extras := call.Extras()
		include, err := call.IncludeExtras()
		var wrong *apicall.ParameterError
		if errors.As(err, &wrong) && wrong.Value != "" {
			return apigen.PreviewSettings400(apigen.Message{Message: "includeExtras is true or false, not '" + wrong.Value + "'"}), nil
		}
		if include != nil && *include {
			extras = "include"
		}
		res, err := h.Settings.Preview(ctx, call.Application(), call.Environment(), extras)
		if err != nil {
			return refuse(err, refusals[apigen.PreviewSettingsAnswer]{400: apigen.PreviewSettings400, 404: apigen.PreviewSettings404, 409: apigen.PreviewSettings409})
		}
		return apigen.PreviewSettings200(res), nil
	})
}

func (h *Handlers) ListApplications(ctx context.Context, _ apigen.ListApplicationsCall) (apigen.ListApplicationsAnswer, error) {
	return patiently(ctx, h, apigen.OpListApplications, func() (apigen.ListApplicationsAnswer, error) {
		res, err := h.Topology.AllApplications(ctx)
		if err != nil {
			return apigen.ListApplicationsAnswer{}, err
		}
		return apigen.ListApplications200(apigen.ListApplicationsResponse{Applications: res}), nil
	})
}

func (h *Handlers) ListDeployments(ctx context.Context, call apigen.ListDeploymentsCall) (apigen.ListDeploymentsAnswer, error) {
	return patiently(ctx, h, apigen.OpListDeployments, func() (apigen.ListDeploymentsAnswer, error) {
		id, err := h.environmentID(ctx, strings.TrimSpace(call.EnvironmentID()))
		if err != nil {
			return apigen.ListDeploymentsAnswer{}, err
		}
		res, err := h.Reads.ListDeployments(ctx, id)
		if err != nil {
			return refuse(err, refusals[apigen.ListDeploymentsAnswer]{400: apigen.ListDeployments400, 404: apigen.ListDeployments404})
		}
		list, err := each(res, deploymentOf)
		if err != nil {
			return apigen.ListDeploymentsAnswer{}, err
		}
		return apigen.ListDeployments200(apigen.ListDeploymentsResponse{Deployments: list}), nil
	})
}

func (h *Handlers) ListDecommissions(ctx context.Context, call apigen.ListDecommissionsCall) (apigen.ListDecommissionsAnswer, error) {
	return patiently(ctx, h, apigen.OpListDecommissions, func() (apigen.ListDecommissionsAnswer, error) {
		id, err := h.applicationID(ctx, call.ApplicationID())
		if err != nil {
			return refuse(err, refusals[apigen.ListDecommissionsAnswer]{400: apigen.ListDecommissions400, 404: apigen.ListDecommissions404})
		}
		res, err := h.Reads.ListDecommissions(ctx, id)
		if err != nil {
			return apigen.ListDecommissionsAnswer{}, err
		}
		list, err := each(res, decommissionOf)
		if err != nil {
			return apigen.ListDecommissionsAnswer{}, err
		}
		return apigen.ListDecommissions200(apigen.ListDecommissionsResponse{Decommissions: list}), nil
	})
}

func (h *Handlers) ListDatabaseClaims(ctx context.Context, _ apigen.ListDatabaseClaimsCall) (apigen.ListDatabaseClaimsAnswer, error) {
	return patiently(ctx, h, apigen.OpListDatabaseClaims, func() (apigen.ListDatabaseClaimsAnswer, error) {
		res, err := h.Reads.ListDatabaseClaims(ctx)
		if err != nil {
			return apigen.ListDatabaseClaimsAnswer{}, err
		}
		return apigen.ListDatabaseClaims200(apigen.ListDatabaseClaimsResponse{Claims: res}), nil
	})
}

func (h *Handlers) ListIdpClientClaims(ctx context.Context, _ apigen.ListIdpClientClaimsCall) (apigen.ListIdpClientClaimsAnswer, error) {
	return patiently(ctx, h, apigen.OpListIdpClientClaims, func() (apigen.ListIdpClientClaimsAnswer, error) {
		res, err := h.Reads.ListIdpClientClaims(ctx)
		if err != nil {
			return apigen.ListIdpClientClaimsAnswer{}, err
		}
		return apigen.ListIdpClientClaims200(apigen.ListIdpClientClaimsResponse{Claims: res}), nil
	})
}

func (h *Handlers) ListToggleClaims(ctx context.Context, _ apigen.ListToggleClaimsCall) (apigen.ListToggleClaimsAnswer, error) {
	return patiently(ctx, h, apigen.OpListToggleClaims, func() (apigen.ListToggleClaimsAnswer, error) {
		res, err := h.Deploy.AutoResolve.ToggleClaims(ctx)
		if err != nil {
			return apigen.ListToggleClaimsAnswer{}, err
		}
		claims, _ := each(res, func(c deploy.ToggleClaim) (apigen.PdToggleClaimDto, error) { return apigen.PdToggleClaimDto(c), nil })
		return apigen.ListToggleClaims200(apigen.ListToggleClaimsResponse{Claims: claims}), nil
	})
}

func (h *Handlers) ListPins(ctx context.Context, _ apigen.ListPinsCall) (apigen.ListPinsAnswer, error) {
	return patiently(ctx, h, apigen.OpListPins, func() (apigen.ListPinsAnswer, error) {
		res, err := h.Reads.ListPins(ctx)
		if err != nil {
			return apigen.ListPinsAnswer{}, err
		}
		return apigen.ListPins200(apigen.ListPinsResponse{Pins: res}), nil
	})
}

func (h *Handlers) GetRepositoryActiveDeployments(ctx context.Context, call apigen.GetRepositoryActiveDeploymentsCall) (apigen.GetRepositoryActiveDeploymentsAnswer, error) {
	return patiently(ctx, h, apigen.OpGetRepositoryActiveDeployments, func() (apigen.GetRepositoryActiveDeploymentsAnswer, error) {
		var project *string
		if call.HasProject() {
			named := call.Project()
			project = &named
		}
		res, err := h.Reads.GetRepositoryActiveDeployments(ctx, call.RepositoryName(), project)
		if err != nil {
			return refuse(err, refusals[apigen.GetRepositoryActiveDeploymentsAnswer]{400: apigen.GetRepositoryActiveDeployments400})
		}
		return apigen.GetRepositoryActiveDeployments200(res), nil
	})
}

func (h *Handlers) CheckHostClaims(ctx context.Context, call apigen.CheckHostClaimsCall) (apigen.CheckHostClaimsAnswer, error) {
	req, err := call.Body(maxBody)
	if err != nil || req.Repository == nil || strings.TrimSpace(*req.Repository) == "" || req.Declaration == nil {
		return apigen.CheckHostClaims400(apigen.Message{Message: `the body must be {"repository":"<name>","declaration":"<deployments.yml>"}`}), nil
	}
	res, err := h.HostChecker.Check(ctx, strings.TrimSpace(*req.Repository), strings.TrimSpace(req.Project), *req.Declaration)
	if err != nil {
		return refuse(err, refusals[apigen.CheckHostClaimsAnswer]{400: apigen.CheckHostClaims400, 503: apigen.CheckHostClaims503})
	}
	return apigen.CheckHostClaims200(res), nil
}

func (h *Handlers) GetSplitCheck(ctx context.Context, _ apigen.GetSplitCheckCall) (apigen.GetSplitCheckAnswer, error) {
	return patiently(ctx, h, apigen.OpGetSplitCheck, func() (apigen.GetSplitCheckAnswer, error) {
		res, err := h.SplitChecker.Latest()
		if err != nil {
			return refuse(err, refusals[apigen.GetSplitCheckAnswer]{503: apigen.GetSplitCheck503})
		}
		return apigen.GetSplitCheck200(res), nil
	})
}

func (h *Handlers) SoftwareReleased(ctx context.Context, call apigen.SoftwareReleasedCall) (apigen.SoftwareReleasedAnswer, error) {
	refused := refusals[apigen.SoftwareReleasedAnswer]{400: apigen.SoftwareReleased400}
	req, err := call.Body(maxBody)
	if err != nil {
		return refuse(unreadable(err, "deploy.SoftwareReleasedRequest"), refused)
	}
	in, err := deploy.ValidateSoftwareReleased(req)
	if err != nil {
		return refuse(err, refused)
	}
	if c := strings.TrimSpace(httpx.From(ctx).CausationID); c != "" {
		in.CausationID = &c
	}
	h.Deploy.Announce(ctx, in)
	return apigen.SoftwareReleased202(), nil
}

func (h *Handlers) ListDeploymentRequests(ctx context.Context, call apigen.ListDeploymentRequestsCall) (apigen.ListDeploymentRequestsAnswer, error) {
	return patiently(ctx, h, apigen.OpListDeploymentRequests, func() (apigen.ListDeploymentRequestsAnswer, error) {
		// Any case of true, and nothing else, as before.
		variants := strings.EqualFold(queryOf(ctx).Get("includeVariants"), "true")
		id, err := h.environmentID(ctx, strings.TrimSpace(call.EnvironmentID()))
		if err != nil {
			return apigen.ListDeploymentRequestsAnswer{}, err
		}
		res, err := h.Deploy.ListRequests(ctx, id, call.ApplicationName(), call.ProjectID(), call.RepoID(), call.Version(), variants)
		if err != nil {
			return refuse(err, refusals[apigen.ListDeploymentRequestsAnswer]{400: apigen.ListDeploymentRequests400, 404: apigen.ListDeploymentRequests404, 409: apigen.ListDeploymentRequests409})
		}
		list, err := each(res, requestOf)
		if err != nil {
			return apigen.ListDeploymentRequestsAnswer{}, err
		}
		return apigen.ListDeploymentRequests200(apigen.ListDeploymentRequestsResponse{DeploymentRequests: list}), nil
	})
}

func (h *Handlers) GetDeploymentRequest(ctx context.Context, call apigen.GetDeploymentRequestCall) (apigen.GetDeploymentRequestAnswer, error) {
	return patiently(ctx, h, apigen.OpGetDeploymentRequest, func() (apigen.GetDeploymentRequestAnswer, error) {
		res, err := h.Deploy.GetRequest(ctx, call.ID())
		if err != nil {
			return refuse(err, refusals[apigen.GetDeploymentRequestAnswer]{404: apigen.GetDeploymentRequest404})
		}
		body, err := requestDetailOf(res)
		if err != nil {
			return apigen.GetDeploymentRequestAnswer{}, err
		}
		return apigen.GetDeploymentRequest200(body), nil
	})
}

func (h *Handlers) ApproveDeploymentRequest(ctx context.Context, call apigen.ApproveDeploymentRequestCall) (apigen.ApproveDeploymentRequestAnswer, error) {
	res, err := h.Deploy.ApproveRequest(ctx, call.ID(), actorStr(ctx))
	if err != nil {
		return refuse(err, refusals[apigen.ApproveDeploymentRequestAnswer]{403: apigen.ApproveDeploymentRequest403, 404: apigen.ApproveDeploymentRequest404, 409: apigen.ApproveDeploymentRequest409, 502: apigen.ApproveDeploymentRequest502})
	}
	body, err := requestDetailOf(res)
	if err != nil {
		return apigen.ApproveDeploymentRequestAnswer{}, err
	}
	return apigen.ApproveDeploymentRequest200(body), nil
}

func (h *Handlers) DeclineDeploymentRequest(ctx context.Context, call apigen.DeclineDeploymentRequestCall) (apigen.DeclineDeploymentRequestAnswer, error) {
	req, err := call.Body(maxBody)
	if err != nil {
		return apigen.DeclineDeploymentRequest400(apigen.Message{Message: `the decline body must be {"note":"<text>"} or absent: ` + unreadable(err, `struct { Note *string "json:\"note\"" }`).Error()}), nil
	}
	note := ""
	if req != nil && req.Note != nil {
		note = *req.Note
	}
	res, err := h.Deploy.DeclineRequest(ctx, call.ID(), note, actorStr(ctx))
	if err != nil {
		return refuse(err, refusals[apigen.DeclineDeploymentRequestAnswer]{403: apigen.DeclineDeploymentRequest403, 404: apigen.DeclineDeploymentRequest404, 409: apigen.DeclineDeploymentRequest409})
	}
	body, err := requestDetailOf(res)
	if err != nil {
		return apigen.DeclineDeploymentRequestAnswer{}, err
	}
	return apigen.DeclineDeploymentRequest200(body), nil
}

func (h *Handlers) SetAutoResolve(ctx context.Context, call apigen.SetAutoResolveCall) (apigen.SetAutoResolveAnswer, error) {
	refused := refusals[apigen.SetAutoResolveAnswer]{400: apigen.SetAutoResolve400, 404: apigen.SetAutoResolve404, 409: apigen.SetAutoResolve409, 503: apigen.SetAutoResolve503}
	req, err := call.Body(maxBody)
	if err != nil {
		return refuse(unreadable(err, "deploy.AutoResolveRequest"), refused)
	}
	res, err := h.Deploy.AutoResolve.Set(ctx, call.ID(), deploy.AutoResolveCriterion{
		ReleaseRequest: orZero(req.ReleaseRequest), Toggle: orZero(req.Toggle), Value: req.Value,
	}, actorStr(ctx))
	if err != nil {
		return refuse(err, refused)
	}
	body, err := requestDetailOf(res)
	if err != nil {
		return apigen.SetAutoResolveAnswer{}, err
	}
	return apigen.SetAutoResolve200(body), nil
}

func (h *Handlers) RemoveAutoResolve(ctx context.Context, call apigen.RemoveAutoResolveCall) (apigen.RemoveAutoResolveAnswer, error) {
	res, err := h.Deploy.AutoResolve.Remove(ctx, call.ID())
	if err != nil {
		return refuse(err, refusals[apigen.RemoveAutoResolveAnswer]{404: apigen.RemoveAutoResolve404, 409: apigen.RemoveAutoResolve409})
	}
	body, err := requestDetailOf(res)
	if err != nil {
		return apigen.RemoveAutoResolveAnswer{}, err
	}
	return apigen.RemoveAutoResolve200(body), nil
}

func (h *Handlers) ScaleApplication(ctx context.Context, call apigen.ScaleApplicationCall) (apigen.ScaleApplicationAnswer, error) {
	refused := refusals[apigen.ScaleApplicationAnswer]{400: apigen.ScaleApplication400, 404: apigen.ScaleApplication404, 409: apigen.ScaleApplication409, 502: apigen.ScaleApplication502}
	req, err := call.Body(maxBody)
	if err != nil {
		return apigen.ScaleApplication400(apigen.Message{Message: "replicas is required"}), nil
	}
	var replicas *int
	if req.Replicas != nil {
		n := int(*req.Replicas)
		replicas = &n
	}
	id, err := h.applicationID(ctx, call.ApplicationID())
	if err != nil {
		return refuse(err, refused)
	}
	res, err := h.Deploy.Scale(ctx, id, replicas, actorStr(ctx))
	if err != nil {
		return refuse(err, refused)
	}
	return apigen.ScaleApplication202(res), nil
}

func (h *Handlers) RestartApplication(ctx context.Context, call apigen.RestartApplicationCall) (apigen.RestartApplicationAnswer, error) {
	refused := refusals[apigen.RestartApplicationAnswer]{400: apigen.RestartApplication400, 404: apigen.RestartApplication404, 409: apigen.RestartApplication409, 502: apigen.RestartApplication502}
	id, err := h.applicationID(ctx, call.ApplicationID())
	if err != nil {
		return refuse(err, refused)
	}
	res, err := h.Deploy.Restart(ctx, id, actorStr(ctx))
	if err != nil {
		return refuse(err, refused)
	}
	return apigen.RestartApplication202(res), nil
}

func (h *Handlers) StartApplication(ctx context.Context, call apigen.StartApplicationCall) (apigen.StartApplicationAnswer, error) {
	refused := refusals[apigen.StartApplicationAnswer]{400: apigen.StartApplication400, 404: apigen.StartApplication404, 409: apigen.StartApplication409}
	id, err := h.applicationID(ctx, call.ApplicationID())
	if err != nil {
		return refuse(err, refused)
	}
	res, err := h.Deploy.Start(ctx, id)
	if err != nil {
		return refuse(err, refused)
	}
	return apigen.StartApplication202(res), nil
}

func (h *Handlers) RedeployApplication(ctx context.Context, call apigen.RedeployApplicationCall) (apigen.RedeployApplicationAnswer, error) {
	refused := refusals[apigen.RedeployApplicationAnswer]{400: apigen.RedeployApplication400, 404: apigen.RedeployApplication404, 409: apigen.RedeployApplication409}
	id, err := h.applicationID(ctx, call.ApplicationID())
	if err != nil {
		return refuse(err, refused)
	}
	res, err := h.Deploy.Redeploy(ctx, id)
	if err != nil {
		return refuse(err, refused)
	}
	return apigen.RedeployApplication202(res), nil
}

func (h *Handlers) RollbackApplication(ctx context.Context, call apigen.RollbackApplicationCall) (apigen.RollbackApplicationAnswer, error) {
	refused := refusals[apigen.RollbackApplicationAnswer]{400: apigen.RollbackApplication400, 404: apigen.RollbackApplication404, 409: apigen.RollbackApplication409, 502: apigen.RollbackApplication502}
	req, err := call.Body(maxBody)
	if err != nil {
		return apigen.RollbackApplication400(apigen.Message{Message: `the rollback body must be {"version":"<version>","reason":"<why>"}`}), nil
	}
	id, err := h.applicationID(ctx, call.ApplicationID())
	if err != nil {
		return refuse(err, refused)
	}
	res, err := h.Deploy.Rollback(ctx, id, &req, actorStr(ctx))
	if err != nil {
		return refuse(err, refused)
	}
	return apigen.RollbackApplication202(res), nil
}

func (h *Handlers) RetireApplication(ctx context.Context, call apigen.RetireApplicationCall) (apigen.RetireApplicationAnswer, error) {
	refused := refusals[apigen.RetireApplicationAnswer]{400: apigen.RetireApplication400, 404: apigen.RetireApplication404, 409: apigen.RetireApplication409, 502: apigen.RetireApplication502}
	id, err := h.applicationID(ctx, call.ApplicationID())
	if err != nil {
		return refuse(err, refused)
	}
	res, err := h.Deploy.Retire(ctx, id, actorStr(ctx))
	if err != nil {
		return refuse(err, refused)
	}
	return apigen.RetireApplication202(res), nil
}

func (h *Handlers) DecommissionApplication(ctx context.Context, call apigen.DecommissionApplicationCall) (apigen.DecommissionApplicationAnswer, error) {
	refused := refusals[apigen.DecommissionApplicationAnswer]{400: apigen.DecommissionApplication400, 404: apigen.DecommissionApplication404, 409: apigen.DecommissionApplication409, 502: apigen.DecommissionApplication502}
	req, err := call.Body(maxBody)
	if err != nil {
		return apigen.DecommissionApplication400(apigen.Message{Message: `the decommission body must be {"project":"<project>","repositories":["<repository>",…]} or absent: ` + unreadable(err, `struct { Project *string "json:\"project\""; Repositories []string "json:\"repositories\"" }`).Error()}), nil
	}
	repositories := orZero(req).Repositories
	// An empty list is a name that got lost on the way. What a decommission deletes is gone for good.
	if repositories != nil && len(repositories) == 0 {
		return apigen.DecommissionApplication400(apigen.Message{Message: "repositories is empty: name a repository, or leave the field out"}), nil
	}
	id, err := h.decommissionID(ctx, call.ApplicationID())
	if err != nil {
		return refuse(err, refused)
	}
	res, err := h.Deploy.Decommission(ctx, id, orZero(req).Project, repositories, actorStr(ctx))
	if err != nil {
		return refuse(err, refused)
	}
	return apigen.DecommissionApplication200(retirementOf(res)), nil
}

func (h *Handlers) GetEgressGrants(ctx context.Context, call apigen.GetEgressGrantsCall) (apigen.GetEgressGrantsAnswer, error) {
	return patiently(ctx, h, apigen.OpGetEgressGrants, func() (apigen.GetEgressGrantsAnswer, error) {
		principal, err := grantPrincipal(call.Principal(), call.Application())
		if err != nil {
			return refuse(err, refusals[apigen.GetEgressGrantsAnswer]{400: apigen.GetEgressGrants400})
		}
		res, err := h.Egress.Shown(ctx, principal)
		if err != nil {
			return apigen.GetEgressGrantsAnswer{}, err
		}
		return apigen.GetEgressGrants200(egressTableOf(res)), nil
	})
}

func (h *Handlers) GetPublicClaims(ctx context.Context, call apigen.GetPublicClaimsCall) (apigen.GetPublicClaimsAnswer, error) {
	return patiently(ctx, h, apigen.OpGetPublicClaims, func() (apigen.GetPublicClaimsAnswer, error) {
		res, err := h.PublicClaims.Current(ctx)
		if err != nil {
			return apigen.GetPublicClaimsAnswer{}, err
		}
		version := strconv.FormatInt(res.Version, 10)
		if ifNoneMatchMatches(call.IfNoneMatch(), version) {
			return apigen.GetPublicClaims304().With("ETag", `"`+version+`"`), nil
		}
		table, err := claimTableOf(res)
		if err != nil {
			return apigen.GetPublicClaimsAnswer{}, err
		}
		return apigen.GetPublicClaims200(table).With("ETag", `"`+version+`"`), nil
	})
}

func (h *Handlers) ListEndpoints(ctx context.Context, _ apigen.ListEndpointsCall) (apigen.ListEndpointsAnswer, error) {
	return patiently(ctx, h, apigen.OpListEndpoints, func() (apigen.ListEndpointsAnswer, error) {
		res, err := h.Endpoints.List(ctx)
		if err != nil {
			return apigen.ListEndpointsAnswer{}, err
		}
		shown, err := each(res.Endpoints, endpointOf)
		if err != nil {
			return apigen.ListEndpointsAnswer{}, err
		}
		refused, _ := each(res.Refused, func(f endpoints.RefusedFile) (apigen.RefusedEndpointFile, error) {
			return apigen.RefusedEndpointFile(f), nil
		})
		return apigen.ListEndpoints200(apigen.EndpointList{Endpoints: shown, RefusedFiles: refused, OpenPortsKnown: res.OpenPortsKnown}), nil
	})
}

func (h *Handlers) GetPublicEdge(ctx context.Context, _ apigen.GetPublicEdgeCall) (apigen.GetPublicEdgeAnswer, error) {
	return patiently(ctx, h, apigen.OpGetPublicEdge, func() (apigen.GetPublicEdgeAnswer, error) {
		res, err := h.PublicEdge.Answer(ctx)
		if err != nil {
			return apigen.GetPublicEdgeAnswer{}, err
		}
		return apigen.GetPublicEdge200(res), nil
	})
}

func (h *Handlers) ApproveEndpoint(ctx context.Context, call apigen.ApproveEndpointCall) (apigen.ApproveEndpointAnswer, error) {
	res, err := h.decide(ctx, call.ID(), true)
	if err != nil {
		return refuse(err, refusals[apigen.ApproveEndpointAnswer]{404: apigen.ApproveEndpoint404, 409: apigen.ApproveEndpoint409})
	}
	return apigen.ApproveEndpoint200(res), nil
}

func (h *Handlers) RefuseEndpoint(ctx context.Context, call apigen.RefuseEndpointCall) (apigen.RefuseEndpointAnswer, error) {
	res, err := h.decide(ctx, call.ID(), false)
	if err != nil {
		return refuse(err, refusals[apigen.RefuseEndpointAnswer]{404: apigen.RefuseEndpoint404, 409: apigen.RefuseEndpoint409})
	}
	return apigen.RefuseEndpoint200(res), nil
}

// decide records a person's answer to an endpoint; the gate has seen to it that it is one.
func (h *Handlers) decide(ctx context.Context, id string, approve bool) (apigen.DeclaredEndpoint, error) {
	res, err := h.Endpoints.Decide(ctx, id, approve, actorStr(ctx))
	if err != nil {
		return apigen.DeclaredEndpoint{}, err
	}
	if h.Deploy != nil {
		h.Deploy.Enqueue(h.Deploy.SettleAnswer)
	}
	return endpointOf(res)
}

func (h *Handlers) GetResolverDrift(ctx context.Context, _ apigen.GetResolverDriftCall) (apigen.GetResolverDriftAnswer, error) {
	dto, ok := h.Driver.ResolverDrift(ctx)
	if !ok {
		return apigen.GetResolverDrift503(apigen.Message{Message: "This runtime hands out no resolvers to compare"}), nil
	}
	return apigen.GetResolverDrift200(dto), nil
}

func (h *Handlers) AlignResolvers(ctx context.Context, _ apigen.AlignResolversCall) (apigen.AlignResolversAnswer, error) {
	dto, ok := h.Driver.ResolverDrift(ctx)
	if !ok {
		return apigen.AlignResolvers503(apigen.Message{Message: "This runtime hands out no resolvers to align"}), nil
	}
	if _, err := h.Driver.SelfServiceName(ctx); err != nil {
		return apigen.AlignResolvers502(apigen.Message{Message: "One of the services may be this deployer's own, so none is aligned: " + err.Error() + "; try again"}), nil
	}
	if h.Deploy != nil {
		h.Deploy.Enqueue(func(wctx context.Context) {
			h.Driver.AlignResolvers(wctx)
		})
	}
	return apigen.AlignResolvers202(dto), nil
}

func (h *Handlers) ListNames(ctx context.Context, _ apigen.ListNamesCall) (apigen.ListNamesAnswer, error) {
	list, refused := h.namesOf(ctx, apigen.OpListNames, h.Names.List)
	if refused == nil {
		return stated(apigen.ListNames200(list), list), nil
	}
	answer := apigen.ListNames503
	switch refused.Code {
	case apigen.NameSourceErrorCodeInvalidRequest:
		answer = apigen.ListNames400
	case apigen.NameSourceErrorCodeUnknownProject:
		answer = apigen.ListNames404
	}
	return stated(answer(*refused), *refused), nil
}

func (h *Handlers) ListPublicNames(ctx context.Context, _ apigen.ListPublicNamesCall) (apigen.ListPublicNamesAnswer, error) {
	list, refused := h.namesOf(ctx, apigen.OpListPublicNames, h.PublicNames.List)
	if refused == nil {
		return stated(apigen.ListPublicNames200(list), list), nil
	}
	answer := apigen.ListPublicNames503
	switch refused.Code {
	case apigen.NameSourceErrorCodeInvalidRequest:
		answer = apigen.ListPublicNames400
	case apigen.NameSourceErrorCodeUnknownProject:
		answer = apigen.ListPublicNames404
	}
	return stated(answer(*refused), *refused), nil
}

// namesOf answers the format of docs/name-sources.md, errors included: a caller keeps the names it has
// on every answer that is not a whole list.
func (h *Handlers) namesOf(ctx context.Context, op apicall.Operation, source func(ctx context.Context, project string) (names.List, error)) (apigen.NameList, *apigen.NameSourceError) {
	list, err := patiently(ctx, h, op, func() (apigen.NameList, error) {
		asked := queryOf(ctx)["project"]
		if len(asked) != 1 {
			return apigen.NameList{}, &names.Error{Code: apigen.NameSourceErrorCodeInvalidRequest, Message: "give one project, by its slug: ?project=qits"}
		}
		list, err := source(ctx, asked[0])
		if err != nil {
			return apigen.NameList{}, err
		}
		return nameListOf(list)
	})
	if err == nil {
		return list, nil
	}
	var refused *names.Error
	if !errors.As(err, &refused) {
		refused = &names.Error{Code: apigen.NameSourceErrorCodeUnavailable, Message: "the names could not be read"}
	}
	if refused.Code == apigen.NameSourceErrorCodeUnavailable {
		log := h.Log
		if log == nil {
			log = slog.Default()
		}
		log.Warn("the names of a project cannot be answered; qits-dns keeps the ones it has", "error", err)
	}
	return list, &apigen.NameSourceError{Code: refused.Code, Message: refused.Message}
}

// stated says how long an answer of a name source is, so that one cut short is seen as one, and that
// nobody keeps it.
func stated[A interface{ With(name, value string) A }](a A, body any) A {
	raw, err := json.Marshal(body)
	if err != nil {
		return a // it cannot be written either, which is a 500
	}
	return a.With("Content-Length", strconv.Itoa(len(raw))).With("Cache-Control", "no-store")
}

func orZero[T any](v *T) T {
	if v == nil {
		var none T
		return none
	}
	return *v
}
