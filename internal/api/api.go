// Package api registers the REST endpoints of qits-deployments-goservice under /deployments/api,
// enforces role and machine-auth guards matching qits-deployments-service, and wires them into the
// strangler front door.
package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/reads"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-integrations-golib/auth"
)

// Role groups matching qits-deployments-service's @RolesAllowed annotations.
var (
	RolesSystemOnly = []string{"qits:system"}
	RolesOps        = []string{"qits:admin", "qits:admin-agent", "qits:desk-admin", "qits:desk"}
	RolesOpsAgent   = []string{"qits:admin", "qits:admin-agent", "qits:desk-admin", "qits:desk", "qits:agent"}
	RolesOpsAgentSy = []string{"qits:admin", "qits:admin-agent", "qits:desk-admin", "qits:desk", "qits:agent", "qits:system"}
	RolesSettingsRd = []string{"qits:admin", "qits:admin-agent", "qits:desk-admin", "qits:system", "qits:agent"}
	RolesSettingsWr = []string{"qits:admin", "qits:system"}
	RolesClaims     = []string{"qits:system", "qits:agent"}
)

// HostChecker checks host claims for POST /deployments/api/host-claims/check.
type HostChecker interface {
	Check(ctx context.Context, repository, declaration string) (HostCheckResponse, error)
}

// HostCheckResponse matches Java's HostCheckResponse.
type HostCheckResponse struct {
	Application string   `json:"application"`
	Problems    []string `json:"problems"`
}

// SplitChecker returns the latest cached split check result for GET /deployments/api/split-check.
type SplitChecker interface {
	Latest() (any, error)
}

// Handlers groups all service dependencies for the REST surface.
type Handlers struct {
	Validator    *auth.Validator
	DisableAuth  bool // for unit tests that inject claims directly via auth.WithClaims
	Topology     *topology.Service
	Settings     *settings.Service
	Reads        *reads.Service
	HostChecker  HostChecker
	SplitChecker SplitChecker
}

// RouteSet builds an http.ServeMux containing all currently implemented Go routes and a matcher
// function telling the strangler proxy which requests Go implements.
func (h *Handlers) RouteSet() (http.Handler, func(*http.Request) bool) {
	mux := http.NewServeMux()
	implemented := map[string]bool{}

	reg := func(pattern string, roles []string, machineOnly bool, fn func(http.ResponseWriter, *http.Request) error) {
		implemented[pattern] = true
		var handler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := h.checkRoles(r, roles, machineOnly); err != nil {
				domain.WriteError(w, err)
				return
			}
			if err := fn(w, r); err != nil {
				domain.WriteError(w, err)
			}
		})
		if !h.DisableAuth && h.Validator != nil {
			handler = h.Validator.Middleware(roles...)(handler)
		}
		mux.Handle(pattern, handler)
	}

	// --- Environments (6 ops) ---
	reg("GET /deployments/api/environments", RolesOpsAgent, false, func(w http.ResponseWriter, r *http.Request) error {
		envs, err := h.Topology.ListEnvironments(r.Context())
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, map[string]any{"environments": envs})
		return nil
	})

	reg("POST /deployments/api/environments", RolesSystemOnly, true, func(w http.ResponseWriter, r *http.Request) error {
		var req topology.CreateEnvironmentRequest
		if err := decodeJSON(r, &req, false); err != nil {
			return err
		}
		env, err := h.Topology.CreateEnvironment(r.Context(), req)
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusCreated, map[string]any{"environment": env})
		return nil
	})

	reg("GET /deployments/api/environments/{environmentId}", RolesOpsAgent, false, func(w http.ResponseWriter, r *http.Request) error {
		env, err := h.Topology.GetEnvironment(r.Context(), r.PathValue("environmentId"))
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, map[string]any{"environment": env})
		return nil
	})

	reg("PATCH /deployments/api/environments/{environmentId}", RolesSystemOnly, true, func(w http.ResponseWriter, r *http.Request) error {
		var req topology.UpdateEnvironmentRequest
		if err := decodeJSON(r, &req, true); err != nil {
			return err
		}
		env, err := h.Topology.UpdateEnvironment(r.Context(), r.PathValue("environmentId"), req)
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, map[string]any{"environment": env})
		return nil
	})

	reg("DELETE /deployments/api/environments/{environmentId}", RolesSystemOnly, true, func(w http.ResponseWriter, r *http.Request) error {
		if err := h.Topology.DeleteEnvironment(r.Context(), r.PathValue("environmentId")); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	})

	reg("GET /deployments/api/environments/{environmentId}/links", RolesOpsAgent, false, func(w http.ResponseWriter, r *http.Request) error {
		links, err := h.Topology.ListEnvironmentLinks(r.Context(), r.PathValue("environmentId"))
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, map[string]any{"services": links})
		return nil
	})

	// --- Services (3 ops) ---
	reg("GET /deployments/api/services", RolesOpsAgent, false, func(w http.ResponseWriter, r *http.Request) error {
		svcs, err := h.Topology.ListServices(r.Context())
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, map[string]any{"services": svcs})
		return nil
	})

	reg("PUT /deployments/api/services/{name}", RolesSystemOnly, true, func(w http.ResponseWriter, r *http.Request) error {
		var req topology.UpsertServiceRequest
		if err := decodeJSON(r, &req, true); err != nil {
			return err
		}
		svc, created, err := h.Topology.UpsertService(r.Context(), r.PathValue("name"), req)
		if err != nil {
			return err
		}
		status := http.StatusOK
		if created {
			status = http.StatusCreated
		}
		domain.WriteJSON(w, status, map[string]any{"service": svc})
		return nil
	})

	reg("DELETE /deployments/api/services/{name}", RolesSystemOnly, true, func(w http.ResponseWriter, r *http.Request) error {
		if err := h.Topology.DeleteService(r.Context(), r.PathValue("name")); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	})

	// --- Settings (4 ops) ---
	reg("GET /deployments/api/settings", RolesSettingsRd, false, func(w http.ResponseWriter, r *http.Request) error {
		q := r.URL.Query()
		list, err := h.Settings.List(r.Context(), q.Get("application"), q.Get("environment"))
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, map[string]any{"settings": list})
		return nil
	})

	reg("PUT /deployments/api/settings/{application}/{environment}/{key}", RolesSettingsWr, false, func(w http.ResponseWriter, r *http.Request) error {
		var req settings.PutSettingRequest
		if err := decodeJSON(r, &req, false); err != nil {
			return err
		}
		dto, err := h.Settings.Put(r.Context(), r.PathValue("application"), r.PathValue("environment"), r.PathValue("key"), &req, actorFrom(r.Context()))
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, dto)
		return nil
	})

	reg("DELETE /deployments/api/settings/{application}/{environment}/{key}", RolesSettingsWr, false, func(w http.ResponseWriter, r *http.Request) error {
		if err := h.Settings.Delete(r.Context(), r.PathValue("application"), r.PathValue("environment"), r.PathValue("key")); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	})

	reg("GET /deployments/api/settings/preview/{application}/{environment}", RolesSettingsRd, false, func(w http.ResponseWriter, r *http.Request) error {
		dto, err := h.Settings.Preview(r.Context(), r.PathValue("application"), r.PathValue("environment"), r.URL.Query().Get("extras"))
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, dto)
		return nil
	})

	// --- Applications, Deployments, Decommissions, Claims, Pins, Repo Active ---
	reg("GET /deployments/api/applications", RolesOpsAgent, false, func(w http.ResponseWriter, r *http.Request) error {
		apps, err := h.Topology.AllApplications(r.Context())
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, map[string]any{"applications": apps})
		return nil
	})

	reg("GET /deployments/api/deployments", RolesOpsAgent, false, func(w http.ResponseWriter, r *http.Request) error {
		deps, err := h.Reads.ListDeployments(r.Context(), r.URL.Query().Get("environmentId"))
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, map[string]any{"deployments": deps})
		return nil
	})

	reg("GET /deployments/api/applications/{applicationId}/decommissions", RolesOpsAgent, false, func(w http.ResponseWriter, r *http.Request) error {
		list, err := h.Reads.ListDecommissions(r.Context(), r.PathValue("applicationId"))
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, map[string]any{"decommissions": list})
		return nil
	})

	reg("GET /deployments/api/claims/databases", RolesClaims, false, func(w http.ResponseWriter, r *http.Request) error {
		claims, err := h.Reads.ListDatabaseClaims(r.Context())
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, map[string]any{"claims": claims})
		return nil
	})

	reg("GET /deployments/api/claims/idp-clients", RolesClaims, false, func(w http.ResponseWriter, r *http.Request) error {
		claims, err := h.Reads.ListIdpClientClaims(r.Context())
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, map[string]any{"claims": claims})
		return nil
	})

	reg("GET /deployments/api/pins", RolesClaims, false, func(w http.ResponseWriter, r *http.Request) error {
		pins, err := h.Reads.ListPins(r.Context())
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, map[string]any{"pins": pins})
		return nil
	})

	reg("GET /deployments/api/repositories/{repositoryName}/active", RolesOpsAgentSy, false, func(w http.ResponseWriter, r *http.Request) error {
		dto, err := h.Reads.GetRepositoryActiveDeployments(r.Context(), r.PathValue("repositoryName"))
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, dto)
		return nil
	})

	if h.HostChecker != nil {
		reg("POST /deployments/api/host-claims/check", RolesOpsAgentSy, false, func(w http.ResponseWriter, r *http.Request) error {
			var req struct {
				Repository  *string `json:"repository"`
				Declaration *string `json:"declaration"`
			}
			if err := decodeJSON(r, &req, false); err != nil {
				return domain.BadRequest(`the body must be {"repository":"<name>","declaration":"<deployments.yml>"}`)
			}
			if req.Repository == nil || strings.TrimSpace(*req.Repository) == "" || req.Declaration == nil {
				return domain.BadRequest(`the body must be {"repository":"<name>","declaration":"<deployments.yml>"}`)
			}
			resp, err := h.HostChecker.Check(r.Context(), strings.TrimSpace(*req.Repository), *req.Declaration)
			if err != nil {
				return err
			}
			domain.WriteJSON(w, http.StatusOK, resp)
			return nil
		})
	}

	if h.SplitChecker != nil {
		reg("GET /deployments/api/split-check", RolesOpsAgent, false, func(w http.ResponseWriter, r *http.Request) error {
			dto, err := h.SplitChecker.Latest()
			if err != nil {
				return err
			}
			domain.WriteJSON(w, http.StatusOK, dto)
			return nil
		})
	}

	isImplemented := func(r *http.Request) bool {
		_, pat := mux.Handler(r)
		return implemented[pat]
	}
	return mux, isImplemented
}

func (h *Handlers) checkRoles(r *http.Request, allowed []string, machineOnly bool) error {
	claims := auth.ClaimsFrom(r.Context())
	if claims == nil {
		if h.DisableAuth {
			return nil
		}
		return &domain.HTTPError{Status: http.StatusUnauthorized, Message: "authentication required"}
	}
	if machineOnly && !claims.HasRole("qits:system") {
		return &domain.HTTPError{Status: http.StatusForbidden, Message: "qits:system role required"}
	}
	for _, role := range allowed {
		if claims.HasRole(role) {
			return nil
		}
	}
	// Per platform rule (qits-3092), qits:system is admitted everywhere unless explicitly restricted.
	if claims.HasRole("qits:system") {
		return nil
	}
	return &domain.HTTPError{Status: http.StatusForbidden, Message: "forbidden"}
}

func actorFrom(ctx context.Context) *string {
	claims := auth.ClaimsFrom(ctx)
	if claims == nil || strings.TrimSpace(claims.Subject) == "" {
		return nil
	}
	sub := claims.Subject
	return &sub
}

func decodeJSON(r *http.Request, dst any, allowEmpty bool) error {
	if r.Body == nil {
		if allowEmpty {
			return nil
		}
		return domain.BadRequest("request body is required")
	}
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		return domain.BadRequest("could not read request body: " + err.Error())
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		if allowEmpty {
			return nil
		}
		return domain.BadRequest("request body is required")
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return domain.BadRequest("invalid JSON body: " + err.Error())
	}
	return nil
}
