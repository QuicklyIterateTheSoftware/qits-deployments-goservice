package api

import (
	"context"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
)

func (h *Handlers) GetBackupPlan(ctx context.Context, _ apigen.GetBackupPlanCall) (apigen.GetBackupPlanAnswer, error) {
	return patiently(ctx, h, apigen.OpGetBackupPlan, func() (apigen.GetBackupPlanAnswer, error) {
		plan, err := h.Backups.Plan(ctx)
		if err != nil {
			return apigen.GetBackupPlanAnswer{}, err
		}
		return apigen.GetBackupPlan200(plan), nil
	})
}

func (h *Handlers) CreateBackupDatabaseAccess(ctx context.Context, call apigen.CreateBackupDatabaseAccessCall) (apigen.CreateBackupDatabaseAccessAnswer, error) {
	refused := refusals[apigen.CreateBackupDatabaseAccessAnswer]{
		400: apigen.CreateBackupDatabaseAccess400,
		404: apigen.CreateBackupDatabaseAccess404,
		503: apigen.CreateBackupDatabaseAccess503,
	}
	req, err := call.Body(maxBody)
	if err != nil {
		return refuse(unreadable(err, "BackupDatabaseAccessRequest"), refused)
	}
	grant, err := h.Backups.CreateDatabaseAccess(ctx, req)
	if err != nil {
		return refuse(err, refused)
	}
	return apigen.CreateBackupDatabaseAccess201(grant), nil
}

func (h *Handlers) DeleteBackupDatabaseAccess(ctx context.Context, call apigen.DeleteBackupDatabaseAccessCall) (apigen.DeleteBackupDatabaseAccessAnswer, error) {
	refused := refusals[apigen.DeleteBackupDatabaseAccessAnswer]{
		400: apigen.DeleteBackupDatabaseAccess400,
		503: apigen.DeleteBackupDatabaseAccess503,
	}
	if err := h.Backups.RevokeDatabaseAccess(ctx, call.GrantID(), call.Environment()); err != nil {
		return refuse(err, refused)
	}
	return apigen.DeleteBackupDatabaseAccess204(), nil
}
