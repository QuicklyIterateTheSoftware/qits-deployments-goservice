package api

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/live"
)

// StreamDeployments answers GET /deployments/api/live: which applications of a project changed.
func (h *Handlers) StreamDeployments(w http.ResponseWriter, r *http.Request) {
	project := strings.TrimSpace(r.URL.Query().Get("project"))
	if project == "" {
		domain.WriteError(w, domain.BadRequest("project is required: the slug of a project"))
		return
	}
	var until time.Time
	if c := auth.ClaimsFrom(r.Context()); c != nil && c.ExpiresAt != nil {
		until = c.ExpiresAt.Time
	}
	err := h.Live.Serve(w, r, project, until)
	if errors.Is(err, live.ErrTooMany) || errors.Is(err, live.ErrClosed) {
		err = &domain.HTTPError{Status: http.StatusServiceUnavailable,
			Message: "No live stream now: " + strings.TrimPrefix(err.Error(), "live: ") + ". Dial again."}
	}
	if err != nil {
		domain.WriteError(w, err)
	}
}
