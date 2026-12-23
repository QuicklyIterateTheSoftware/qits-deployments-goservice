// Package api registers the REST endpoints of qits-deployments-goservice under /deployments/api,
// enforces role and machine-auth guards matching qits-deployments-service, and wires them into the
// strangler front door.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/egress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/hostclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/names"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/reads"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
)

// Role groups matching qits-deployments-service's @RolesAllowed annotations.
var (
	RolesSystemOnly = []string{"qits:system"}
	RolesOps        = []string{"qits:admin", "qits:admin-agent", "qits:desk-admin", "qits:desk"}
	RolesOpsSy      = []string{"qits:admin", "qits:admin-agent", "qits:desk-admin", "qits:desk", "qits:system"}
	RolesOpsAgent   = []string{"qits:admin", "qits:admin-agent", "qits:desk-admin", "qits:desk", "qits:agent"}
	RolesOpsAgentSy = []string{"qits:admin", "qits:admin-agent", "qits:desk-admin", "qits:desk", "qits:agent", "qits:system"}
	RolesPerson     = []string{"qits:admin", "qits:admin-agent"} // and requirePerson
	RolesSettingsRd = []string{"qits:admin", "qits:admin-agent", "qits:desk-admin", "qits:system", "qits:agent"}
	RolesSettingsWr = []string{"qits:admin", "qits:system"}
	RolesClaims     = []string{"qits:system", "qits:agent"}
	RolesTables     = []string{"qits:system", "qits:admin", "qits:agent"}
)

// HostChecker checks host claims for POST /deployments/api/host-claims/check.
type HostChecker interface {
	Check(ctx context.Context, repository, project, declaration string) (hostclaims.CheckResponse, error)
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
	Deploy       *deploy.Engine
	Egress       *egress.Service
	PublicClaims *publicclaims.Service
	Endpoints    *endpoints.Service
	Driver       *swarm.Driver
	Names        *names.Deployed
	PublicNames  *publicingress.Service
	// ReadPatience bounds how long a GET route repeats a read that lost its database connection.
	ReadPatience ReadPatience
	Log          *slog.Logger
}

// RouteMux is the minimal interface implemented by *http.ServeMux and contracts.Mux.
type RouteMux interface {
	Handle(pattern string, handler http.Handler)
}

// RouteSet builds an http.ServeMux containing all currently implemented Go routes and a matcher
// function telling the strangler proxy which requests Go implements.
func (h *Handlers) RouteSet() (http.Handler, func(*http.Request) bool) {
	mux := http.NewServeMux()
	implemented := h.Register(mux)
	isImplemented := func(r *http.Request) bool {
		_, pat := mux.Handler(r)
		return implemented[pat]
	}
	return mux, isImplemented
}

// Register mounts all currently implemented Go routes onto mux and returns the set of patterns.
func (h *Handlers) Register(mux RouteMux) map[string]bool {
	implemented := map[string]bool{}

	reg := func(pattern string, roles []string, machineOnly bool, fn func(http.ResponseWriter, *http.Request) error) {
		implemented[pattern] = true
		if strings.HasPrefix(pattern, "GET ") {
			fn = h.patient(fn)
		}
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

	// --- Name source: open, see ingress.OpenPaths ---
	if h.Names != nil {
		implemented["GET "+names.Path] = true
		mux.Handle("GET "+names.Path, h.listNames(h.Names.List))
	}
	if h.PublicNames != nil {
		implemented["GET "+names.PublicPath] = true
		mux.Handle("GET "+names.PublicPath, h.listNames(h.PublicNames.List))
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
		id, err := h.environmentID(r.Context(), r.PathValue("environmentId"))
		if err != nil {
			return err
		}
		env, err := h.Topology.GetEnvironment(r.Context(), id)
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
		id, err := h.environmentID(r.Context(), r.PathValue("environmentId"))
		if err != nil {
			return err
		}
		env, err := h.Topology.UpdateEnvironment(r.Context(), id, req)
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, map[string]any{"environment": env})
		return nil
	})

	reg("DELETE /deployments/api/environments/{environmentId}", RolesSystemOnly, true, func(w http.ResponseWriter, r *http.Request) error {
		id, err := h.environmentID(r.Context(), r.PathValue("environmentId"))
		if err != nil {
			return err
		}
		if err := h.Topology.DeleteEnvironment(r.Context(), id); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	})

	reg("GET /deployments/api/environments/{environmentId}/links", RolesOpsAgent, false, func(w http.ResponseWriter, r *http.Request) error {
		id, err := h.environmentID(r.Context(), r.PathValue("environmentId"))
		if err != nil {
			return err
		}
		links, err := h.Topology.ListEnvironmentLinks(r.Context(), id)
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
		q := r.URL.Query()
		extras := q.Get("extras")
		if raw := q.Get("includeExtras"); raw != "" {
			include, err := strconv.ParseBool(raw)
			if err != nil {
				return domain.BadRequestf("includeExtras is true or false, not '%s'", raw)
			}
			if include {
				extras = "include"
			}
		}
		dto, err := h.Settings.Preview(r.Context(), r.PathValue("application"), r.PathValue("environment"), extras)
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
		id, err := h.environmentID(r.Context(), strings.TrimSpace(r.URL.Query().Get("environmentId")))
		if err != nil {
			return err
		}
		deps, err := h.Reads.ListDeployments(r.Context(), id)
		if err != nil {
			return err
		}
		domain.WriteJSON(w, http.StatusOK, map[string]any{"deployments": deps})
		return nil
	})

	reg("GET /deployments/api/applications/{applicationId}/decommissions", RolesOpsAgent, false, func(w http.ResponseWriter, r *http.Request) error {
		id, err := h.applicationID(r)
		if err != nil {
			return err
		}
		list, err := h.Reads.ListDecommissions(r.Context(), id)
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
				Project     string  `json:"project"`
				Declaration *string `json:"declaration"`
			}
			if err := decodeJSON(r, &req, false); err != nil {
				return domain.BadRequest(`the body must be {"repository":"<name>","declaration":"<deployments.yml>"}`)
			}
			if req.Repository == nil || strings.TrimSpace(*req.Repository) == "" || req.Declaration == nil {
				return domain.BadRequest(`the body must be {"repository":"<name>","declaration":"<deployments.yml>"}`)
			}
			resp, err := h.HostChecker.Check(r.Context(), strings.TrimSpace(*req.Repository), strings.TrimSpace(req.Project), *req.Declaration)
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

	// --- Feature 4: Deployments Intake, Deployment Requests, Operator Levers (12 ops) ---
	if h.Deploy != nil {
		reg("POST /deployments/api/events/software-released", RolesSystemOnly, true, func(w http.ResponseWriter, r *http.Request) error {
			var req deploy.SoftwareReleasedRequest
			if err := decodeJSON(r, &req, false); err != nil {
				return err
			}
			in, err := deploy.ValidateSoftwareReleased(req)
			if err != nil {
				return err
			}
			if c := strings.TrimSpace(httpx.From(r.Context()).CausationID); c != "" {
				in.CausationID = &c
			}
			h.Deploy.Announce(r.Context(), in)
			w.WriteHeader(http.StatusAccepted)
			return nil
		})

		reg("GET /deployments/api/deployment-requests", RolesOpsAgentSy, false, func(w http.ResponseWriter, r *http.Request) error {
			q := r.URL.Query()
			incVar := strings.EqualFold(q.Get("includeVariants"), "true")
			environmentID, err := h.environmentID(r.Context(), strings.TrimSpace(q.Get("environmentId")))
			if err != nil {
				return err
			}
			list, err := h.Deploy.ListRequests(r.Context(), environmentID, q.Get("applicationName"), q.Get("projectId"), q.Get("repoId"), q.Get("version"), incVar)
			if err != nil {
				return err
			}
			domain.WriteJSON(w, http.StatusOK, map[string]any{"deploymentRequests": list})
			return nil
		})

		reg("GET /deployments/api/deployment-requests/{id}", RolesOpsAgentSy, false, func(w http.ResponseWriter, r *http.Request) error {
			res, err := h.Deploy.GetRequest(r.Context(), r.PathValue("id"))
			if err != nil {
				return err
			}
			domain.WriteJSON(w, http.StatusOK, res)
			return nil
		})

		reg("POST /deployments/api/deployment-requests/{id}/approve", RolesOpsAgent, false, func(w http.ResponseWriter, r *http.Request) error {
			res, err := h.Deploy.ApproveRequest(r.Context(), r.PathValue("id"), deciderFrom(r.Context()))
			if err != nil {
				return err
			}
			domain.WriteJSON(w, http.StatusOK, res)
			return nil
		})

		reg("POST /deployments/api/deployment-requests/{id}/decline", RolesOpsAgent, false, func(w http.ResponseWriter, r *http.Request) error {
			var body struct {
				Note *string `json:"note"`
			}
			if err := decodeJSON(r, &body, true); err != nil {
				return domain.BadRequest(`the decline body must be {"note":"<text>"} or absent: ` + err.Error())
			}
			note := ""
			if body.Note != nil {
				note = *body.Note
			}
			res, err := h.Deploy.DeclineRequest(r.Context(), r.PathValue("id"), note, deciderFrom(r.Context()))
			if err != nil {
				return err
			}
			domain.WriteJSON(w, http.StatusOK, res)
			return nil
		})

		reg("POST /deployments/api/applications/{applicationId}/scale", RolesOps, false, func(w http.ResponseWriter, r *http.Request) error {
			var body struct {
				Replicas *int `json:"replicas"`
			}
			if err := decodeJSON(r, &body, false); err != nil {
				return domain.BadRequest("replicas is required")
			}
			id, err := h.applicationID(r)
			if err != nil {
				return err
			}
			res, err := h.Deploy.Scale(r.Context(), id, body.Replicas, actorStr(r.Context()))
			if err != nil {
				return err
			}
			domain.WriteJSON(w, http.StatusAccepted, res)
			return nil
		})

		reg("POST /deployments/api/applications/{applicationId}/restart", RolesOps, false, func(w http.ResponseWriter, r *http.Request) error {
			id, err := h.applicationID(r)
			if err != nil {
				return err
			}
			res, err := h.Deploy.Restart(r.Context(), id, actorStr(r.Context()))
			if err != nil {
				return err
			}
			domain.WriteJSON(w, http.StatusAccepted, res)
			return nil
		})

		reg("POST /deployments/api/applications/{applicationId}/start", RolesOps, false, func(w http.ResponseWriter, r *http.Request) error {
			id, err := h.applicationID(r)
			if err != nil {
				return err
			}
			res, err := h.Deploy.Start(r.Context(), id)
			if err != nil {
				return err
			}
			domain.WriteJSON(w, http.StatusAccepted, res)
			return nil
		})

		reg("POST /deployments/api/applications/{applicationId}/redeploy", RolesOps, false, func(w http.ResponseWriter, r *http.Request) error {
			id, err := h.applicationID(r)
			if err != nil {
				return err
			}
			res, err := h.Deploy.Redeploy(r.Context(), id)
			if err != nil {
				return err
			}
			domain.WriteJSON(w, http.StatusAccepted, res)
			return nil
		})

		reg("POST /deployments/api/applications/{applicationId}/rollback", RolesOps, false, func(w http.ResponseWriter, r *http.Request) error {
			var body deploy.RollbackRequest
			if err := decodeJSON(r, &body, false); err != nil {
				return domain.BadRequest(`the rollback body must be {"version":"<version>","reason":"<why>"}`)
			}
			id, err := h.applicationID(r)
			if err != nil {
				return err
			}
			res, err := h.Deploy.Rollback(r.Context(), id, &body, actorStr(r.Context()))
			if err != nil {
				return err
			}
			domain.WriteJSON(w, http.StatusAccepted, res)
			return nil
		})

		reg("POST /deployments/api/applications/{applicationId}/retire", RolesOps, false, func(w http.ResponseWriter, r *http.Request) error {
			id, err := h.applicationID(r)
			if err != nil {
				return err
			}
			res, err := h.Deploy.Retire(r.Context(), id, actorStr(r.Context()))
			if err != nil {
				return err
			}
			domain.WriteJSON(w, http.StatusAccepted, res)
			return nil
		})

		reg("POST /deployments/api/applications/{applicationId}/decommission", RolesOps, false, func(w http.ResponseWriter, r *http.Request) error {
			var body struct {
				Repositories []string `json:"repositories"`
			}
			if err := decodeJSON(r, &body, true); err != nil {
				return domain.BadRequest(`the decommission body must be {"repositories":["<repository>",…]} or absent: ` + err.Error())
			}
			// An empty list is a name that got lost on the way. What a decommission deletes is gone for good.
			if body.Repositories != nil && len(body.Repositories) == 0 {
				return domain.BadRequest("repositories is empty: name a repository, or leave the field out")
			}
			id, err := h.applicationID(r)
			if err != nil {
				return err
			}
			res, err := h.Deploy.Decommission(r.Context(), id, body.Repositories, actorStr(r.Context()))
			if err != nil {
				return err
			}
			domain.WriteJSON(w, http.StatusOK, res)
			return nil
		})
	}

	// --- Feature 6: Egress Grants, Public Claims, Resolver Drift (4 ops) ---
	if h.Egress != nil {
		reg("GET /deployments/api/egress-grants", RolesTables, false, func(w http.ResponseWriter, r *http.Request) error {
			q := r.URL.Query()
			principal, err := grantPrincipal(q.Get("principal"), q.Get("application"))
			if err != nil {
				return err
			}
			tbl, err := h.Egress.Shown(r.Context(), principal)
			if err != nil {
				return err
			}
			domain.WriteJSON(w, http.StatusOK, tbl)
			return nil
		})
	}

	if h.PublicClaims != nil {
		reg("GET /deployments/api/public-claims", RolesTables, false, func(w http.ResponseWriter, r *http.Request) error {
			tbl, err := h.PublicClaims.Current(r.Context())
			if err != nil {
				return err
			}
			etag := strconv.FormatInt(tbl.Version, 10)
			w.Header().Set("ETag", `"`+etag+`"`)
			if ifNoneMatchMatches(r.Header.Get("If-None-Match"), etag) {
				w.WriteHeader(http.StatusNotModified)
				return nil
			}
			domain.WriteJSON(w, http.StatusOK, tbl)
			return nil
		})
	}

	if h.Endpoints != nil {
		reg("GET /deployments/api/endpoints", RolesOpsAgentSy, false, func(w http.ResponseWriter, r *http.Request) error {
			list, err := h.Endpoints.List(r.Context())
			if err != nil {
				return err
			}
			domain.WriteJSON(w, http.StatusOK, list)
			return nil
		})

		for verb, approve := range map[string]bool{"approve": true, "refuse": false} {
			reg("POST /deployments/api/endpoints/{id}/"+verb, RolesPerson, false, func(w http.ResponseWriter, r *http.Request) error {
				if err := requirePerson(r.Context()); err != nil {
					return err
				}
				res, err := h.Endpoints.Decide(r.Context(), r.PathValue("id"), approve, actorStr(r.Context()))
				if err != nil {
					return err
				}
				if h.Deploy != nil {
					h.Deploy.Enqueue(h.Deploy.SettlePortHolds)
				}
				domain.WriteJSON(w, http.StatusOK, res)
				return nil
			})
		}
	}

	if h.Driver != nil {
		reg("GET /deployments/api/resolver-drift", RolesOpsAgent, false, func(w http.ResponseWriter, r *http.Request) error {
			dto, ok := h.Driver.ResolverDrift(r.Context())
			if !ok {
				return domain.ServiceUnavailable("This runtime hands out no resolvers to compare")
			}
			domain.WriteJSON(w, http.StatusOK, dto)
			return nil
		})

		reg("POST /deployments/api/resolver-drift/align", RolesOpsSy, false, func(w http.ResponseWriter, r *http.Request) error {
			dto, ok := h.Driver.ResolverDrift(r.Context())
			if !ok {
				return domain.ServiceUnavailable("This runtime hands out no resolvers to align")
			}
			if _, err := h.Driver.SelfServiceName(r.Context()); err != nil {
				return domain.BadGateway("One of the services may be this deployer's own, so none is aligned: " + err.Error() + "; try again")
			}
			if h.Deploy != nil {
				h.Deploy.Enqueue(func(wctx context.Context) {
					h.Driver.AlignResolvers(wctx)
				})
			}
			domain.WriteJSON(w, http.StatusAccepted, dto)
			return nil
		})
	}

	return implemented
}

// listNames answers the format of docs/name-sources.md, errors included: a caller keeps the names it
// has on every answer that is not a whole list.
func (h *Handlers) listNames(source func(ctx context.Context, project string) (names.List, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { h.answerNames(w, r, source) }
}

func (h *Handlers) answerNames(w http.ResponseWriter, r *http.Request, source func(ctx context.Context, project string) (names.List, error)) {
	err := h.patient(func(w http.ResponseWriter, r *http.Request) error {
		asked := r.URL.Query()["project"]
		if len(asked) != 1 {
			return &names.Error{Code: names.CodeInvalidRequest, Message: "give one project, by its slug: ?project=qits"}
		}
		list, err := source(r.Context(), asked[0])
		if err != nil {
			return err
		}
		names.WriteList(w, list)
		return nil
	})(w, r)
	if err == nil {
		return
	}
	var answer *names.Error
	if !errors.As(err, &answer) {
		answer = &names.Error{Code: names.CodeUnavailable, Message: "the names could not be read"}
	}
	if answer.Code == names.CodeUnavailable {
		log := h.Log
		if log == nil {
			log = slog.Default()
		}
		log.Warn("the names of a project cannot be answered; qits-dns keeps the ones it has", "error", err)
	}
	names.WriteError(w, answer)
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

func actorStr(ctx context.Context) string {
	if a := actorFrom(ctx); a != nil {
		return *a
	}
	return "an operator"
}

func ifNoneMatchMatches(header, version string) bool {
	if strings.TrimSpace(header) == "" {
		return false
	}
	for _, part := range strings.Split(header, ",") {
		p := strings.TrimSpace(part)
		if p == "*" {
			return true
		}
		p = strings.TrimPrefix(p, "W/")
		p = strings.Trim(p, `"`)
		if p == version {
			return true
		}
	}
	return false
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
