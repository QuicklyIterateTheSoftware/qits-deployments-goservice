package api

// The move of a service to another node (qits-5939).

import (
	"context"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
)

func (h *Handlers) MoveApplication(ctx context.Context, call apigen.MoveApplicationCall) (apigen.MoveApplicationAnswer, error) {
	refused := refusals[apigen.MoveApplicationAnswer]{400: apigen.MoveApplication400, 404: apigen.MoveApplication404, 409: apigen.MoveApplication409,
		502: apigen.MoveApplication502, 503: apigen.MoveApplication503}
	req, err := call.Body(maxBody)
	if err != nil || strings.TrimSpace(req.Node) == "" {
		return apigen.MoveApplication400(apigen.Message{Message: `the body must be {"node":"<name or id>"}, with "check":true to change nothing`}), nil
	}
	id, err := h.applicationID(ctx, call.ApplicationID())
	if err != nil {
		return refuse(err, refused)
	}
	move, began, err := h.Deploy.Move(ctx, id, req.Node, req.Check != nil && *req.Check, actorStr(ctx))
	if err != nil {
		return refuse(err, refused)
	}
	if !began {
		return apigen.MoveApplication200(move), nil
	}
	return apigen.MoveApplication202(move), nil
}

func (h *Handlers) ListMoves(ctx context.Context, _ apigen.ListMovesCall) (apigen.ListMovesAnswer, error) {
	moves, err := h.Deploy.Moves(ctx)
	if err != nil {
		return refuse(err, refusals[apigen.ListMovesAnswer]{})
	}
	return apigen.ListMoves200(apigen.ServiceMoveList{Moves: moves}), nil
}
