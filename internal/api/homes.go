package api

// The two homes of a service (qits-5343).

import (
	"context"
	"errors"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
)

func (h *Handlers) ListServiceHomes(ctx context.Context, _ apigen.ListServiceHomesCall) (apigen.ListServiceHomesAnswer, error) {
	list, err := h.Deploy.Homes(ctx)
	if err != nil {
		return refuse(err, refusals[apigen.ListServiceHomesAnswer]{502: apigen.ListServiceHomes502})
	}
	return apigen.ListServiceHomes200(apigen.ServiceHomeList{Services: list}), nil
}

func (h *Handlers) CompareServiceHome(ctx context.Context, call apigen.CompareServiceHomeCall) (apigen.CompareServiceHomeAnswer, error) {
	refused := refusals[apigen.CompareServiceHomeAnswer]{400: apigen.CompareServiceHome400, 404: apigen.CompareServiceHome404, 409: apigen.CompareServiceHome409, 502: apigen.CompareServiceHome502}
	id, err := h.applicationID(ctx, call.ApplicationID())
	if err != nil {
		return refuse(err, refused)
	}
	res, err := h.Deploy.CompareHome(ctx, id)
	if err != nil {
		return refuse(err, refused)
	}
	return apigen.CompareServiceHome200(res), nil
}

func (h *Handlers) MoveServiceHome(ctx context.Context, call apigen.MoveServiceHomeCall) (apigen.MoveServiceHomeAnswer, error) {
	refused := refusals[apigen.MoveServiceHomeAnswer]{400: apigen.MoveServiceHome400, 404: apigen.MoveServiceHome404, 502: apigen.MoveServiceHome502, 503: apigen.MoveServiceHome503,
		409: func(m apigen.Message) apigen.MoveServiceHomeAnswer {
			return apigen.MoveServiceHome409(apigen.HomeRefused{Message: m.Message, Comparison: nil})
		}}
	req, err := call.Body(maxBody)
	if err != nil {
		return apigen.MoveServiceHome400(apigen.Message{Message: `the body must be {"home":"nodes"} or {"home":"docker"}`}), nil
	}
	id, err := h.applicationID(ctx, call.ApplicationID())
	if err != nil {
		return refuse(err, refused)
	}
	res, err := h.Deploy.MoveHome(ctx, id, homes.State(req.Home.String()), actorStr(ctx))
	var blocked deploy.HomeBlocked
	if errors.As(err, &blocked) {
		return apigen.MoveServiceHome409(apigen.HomeRefused{Message: blocked.Why, Comparison: &blocked.Comparison}), nil
	}
	if err != nil {
		return refuse(err, refused)
	}
	return apigen.MoveServiceHome202(res), nil
}
