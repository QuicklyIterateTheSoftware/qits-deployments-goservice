package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// environmentID is the id of the environment that ref names. What has the form of an id is only ever
// an id, so an environment named like another one's id never stands for it. An id, and a ref that
// names nothing, comes back as it is: the service that takes it answers 404 with it.
func (h *Handlers) environmentID(ctx context.Context, ref string) (string, error) {
	if store.IsUUID(ref) {
		return ref, nil
	}
	if _, err := domain.RequireName(ref, "environment"); err != nil {
		return ref, nil
	}
	env, err := store.New(h.Topology.Pool).GetEnvironmentByName(ctx, ref)
	if errors.Is(err, pgx.ErrNoRows) {
		return ref, nil
	}
	return env.ID, err
}

// applicationID is the id <environmentId>:<name> of the application that a request names: by its
// name with the query parameter environment, or by the id alone. A name stands for one application
// that the deployer has or had, or the request is refused: retire and decommission delete for good.
func (h *Handlers) applicationID(ctx context.Context, ref string) (string, error) {
	given := queryOf(ctx)["environment"]
	if len(given) > 1 {
		return "", domain.BadRequest("environment is given more than once")
	}
	environment := ""
	if len(given) == 1 {
		environment = strings.TrimSpace(given[0])
	}
	if strings.Contains(ref, ":") {
		if environment != "" {
			return "", domain.BadRequestf("'%s' is an application id, which names its environment: leave environment out, or give the application's name", ref)
		}
		return ref, nil
	}
	name, err := domain.RequireName(ref, "application name")
	if err != nil {
		return "", err
	}
	if environment != "" && !store.IsUUID(environment) {
		if _, err := domain.RequireName(environment, "environment"); err != nil {
			return "", domain.NotFound("No such environment: " + environment)
		}
	}
	in, err := store.New(h.Topology.Pool).ListEnvironmentsOfApplication(ctx, name)
	if err != nil {
		return "", err
	}
	names := make([]string, 0, len(in))
	for _, env := range in {
		if environment != "" && (environment == env.ID || (environment == env.Name && !store.IsUUID(environment))) {
			return domain.ApplicationKeyOf(&env.ID, name), nil
		}
		names = append(names, env.Name)
	}
	known := "the deployer knows it in no environment"
	if len(names) > 0 {
		known = "it is in " + strings.Join(names, ", ")
	}
	if environment == "" {
		return "", domain.BadRequest(fmt.Sprintf("%s is an application's name, so name its environment too (%s)", name, known))
	}
	return "", domain.NotFound(fmt.Sprintf("No application %s in the environment %s: %s", name, environment, known))
}

// movableID is applicationID for a move to the other home. That one also takes a service that was started by hand,
// before its first deployment (qits-5899): only the swarm knows it, by its name and its label. No other operation takes
// it, since there is nothing of the deployer's yet that it could work on.
func (h *Handlers) movableID(ctx context.Context, ref string) (string, error) {
	id, err := h.applicationID(ctx, ref)
	var unknown *domain.HTTPError
	if !errors.As(err, &unknown) || unknown.Status != http.StatusNotFound {
		return id, err
	}
	environment, lookup := h.environmentID(ctx, strings.TrimSpace(queryOf(ctx).Get("environment")))
	if lookup != nil {
		return "", lookup
	}
	if !store.IsUUID(environment) {
		return "", err
	}
	id = domain.ApplicationKeyOf(&environment, ref)
	if found, lookup := h.Deploy.HandStarted(ctx, id); lookup != nil {
		return "", lookup
	} else if !found {
		return "", err
	}
	return id, nil
}

// decommissionID is applicationID for a decommission. That one also takes a name the deployer never
// had, since its packages may be there all the same: only as <environment>:<name>, with the
// environment's exact name or its id, so that a mistyped name beside an environment purges nothing.
func (h *Handlers) decommissionID(ctx context.Context, ref string) (string, error) {
	id, err := h.applicationID(ctx, ref)
	environment, name, whole := strings.Cut(ref, ":")
	if err != nil || !whole || environment == "platform" { // platform:<name> is on no environment
		return id, err
	}
	environment, err = h.environmentID(ctx, environment)
	return environment + ":" + name, err
}

// grantPrincipal is the principal whose egress grants are asked for; "" asks for all.
func grantPrincipal(principal, application string) (string, error) {
	principal, application = strings.TrimSpace(principal), strings.TrimSpace(application)
	if application == "" {
		return principal, nil
	}
	if principal != "" {
		return "", domain.BadRequest("principal and application cannot both be given")
	}
	return "application:" + application, nil
}
