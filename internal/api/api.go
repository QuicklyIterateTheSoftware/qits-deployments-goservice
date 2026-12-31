// Package api registers the REST endpoints of qits-deployments-goservice under /deployments/api,
// enforces role and machine-auth guards matching qits-deployments-service, and wires them into the
// strangler front door.
package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/backups"
	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/egress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/feed"
	"qits.wohlben.eu/qits-deployments-goservice/internal/hostclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/names"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicedge"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/reads"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
	"qits.wohlben.eu/qits-deployments-goservice/internal/splitcheck"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-integrations-golib/apicall"
	"qits.wohlben.eu/qits-integrations-golib/auth"
)

// Role groups matching qits-deployments-service's @RolesAllowed annotations.
var (
	RolesSystemOnly = []string{"qits:system"}
	RolesOps        = []string{"qits:admin", "qits:admin-agent", "qits:desk-admin", "qits:desk"}
	RolesOpsSy      = []string{"qits:admin", "qits:admin-agent", "qits:desk-admin", "qits:desk", "qits:system"}
	RolesOpsAgent   = []string{"qits:admin", "qits:admin-agent", "qits:desk-admin", "qits:desk", "qits:agent"}
	RolesOpsAgentSy = []string{"qits:admin", "qits:admin-agent", "qits:desk-admin", "qits:desk", "qits:agent", "qits:system"}
	RolesSettingsRd = []string{"qits:admin", "qits:admin-agent", "qits:desk-admin", "qits:system", "qits:agent"}
	RolesSettingsWr = []string{"qits:admin", "qits:admin-agent", "qits:system"}
	RolesClaims     = []string{"qits:system", "qits:agent"}
	RolesTables     = []string{"qits:system", "qits:admin", "qits:agent"}
)

// HostChecker checks host claims for POST /deployments/api/host-claims/check.
type HostChecker interface {
	Check(ctx context.Context, repository, project, declaration string) (hostclaims.CheckResponse, error)
}

// SplitChecker returns the latest cached split check result for GET /deployments/api/split-check.
type SplitChecker interface {
	Latest() (splitcheck.Result, error)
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
	Endpoints    *endpoints.Service
	Driver       *swarm.Driver
	Names        *names.Deployed
	PublicNames  *publicingress.Service
	PublicEdge   *publicedge.Service
	Backups      *backups.Service
	// Live is the live stream of the deployments that changed (qits-5603).
	Live *feed.Feed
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

// Register mounts the operations of docs/openapi.yml and returns the patterns of those h serves: an
// operation whose dependency h lacks is a 404.
func (h *Handlers) Register(mux RouteMux) map[string]bool {
	implemented := map[string]bool{}
	gate := func(op apicall.Operation, next http.Handler) http.Handler {
		if h.lacks(op) {
			return http.NotFoundHandler()
		}
		implemented[op.Pattern] = true
		return h.gate(op, next)
	}
	apigen.RegisterPdApplicationController(mux, h, gate, h.failed)
	apigen.RegisterPdBackupController(mux, h, gate, h.failed)
	apigen.RegisterPdDatabaseClaimController(mux, h, gate, h.failed)
	apigen.RegisterPdDeploymentController(mux, h, gate, h.failed)
	apigen.RegisterPdDeploymentRequestController(mux, h, gate, h.failed)
	apigen.RegisterPdEgressGrantController(mux, h, gate, h.failed)
	apigen.RegisterPdEndpointController(mux, h, gate, h.failed)
	apigen.RegisterPdEnvironmentController(mux, h, gate, h.failed)
	apigen.RegisterPdEventController(mux, h, gate, h.failed)
	apigen.RegisterPdHomeController(mux, h, gate, h.failed)
	apigen.RegisterPdHostClaimController(mux, h, gate, h.failed)
	apigen.RegisterPdIdpClientClaimController(mux, h, gate, h.failed)
	apigen.RegisterPdLiveController(mux, h, gate, h.failed)
	apigen.RegisterPdMoveController(mux, h, gate, h.failed)
	apigen.RegisterPdPinController(mux, h, gate, h.failed)
	apigen.RegisterPdPublicEdgeController(mux, h, gate, h.failed)
	apigen.RegisterPdRepositoryController(mux, h, gate, h.failed)
	apigen.RegisterPdResolverDriftController(mux, h, gate, h.failed)
	apigen.RegisterPdServiceController(mux, h, gate, h.failed)
	// includeExtras has always taken 1 and 0 too.
	apigen.RegisterPdSettingController(mux, h, gate, h.failed, apicall.Options{ShortBooleans: true})
	apigen.RegisterPdSplitCheckController(mux, h, gate, h.failed)
	apigen.RegisterPdToggleClaimController(mux, h, gate, h.failed)
	// The name sources end their answers with the JSON.
	apigen.RegisterPdNameSource(mux, h, gate, h.failed, apicall.Options{NoNewline: true})
	return implemented
}

// lacks reports whether the operation needs a dependency that h does not have.
func (h *Handlers) lacks(op apicall.Operation) bool {
	switch op {
	case apigen.OpListNames:
		return h.Names == nil
	case apigen.OpListPublicNames:
		return h.PublicNames == nil
	case apigen.OpCheckHostClaims:
		return h.HostChecker == nil
	case apigen.OpGetSplitCheck:
		return h.SplitChecker == nil
	case apigen.OpGetEgressGrants:
		return h.Egress == nil
	case apigen.OpGetPublicEdge:
		return h.PublicEdge == nil
	case apigen.OpStreamDeployments:
		return h.Live == nil
	case apigen.OpListEndpoints:
		return h.Endpoints == nil
	case apigen.OpGetBackupPlan, apigen.OpCreateBackupDatabaseAccess, apigen.OpDeleteBackupDatabaseAccess:
		return h.Backups == nil
	case apigen.OpGetResolverDrift, apigen.OpAlignResolvers:
		return h.Driver == nil
	case apigen.OpSoftwareReleased, apigen.OpListDeploymentRequests, apigen.OpGetDeploymentRequest,
		apigen.OpApproveDeploymentRequest, apigen.OpDeclineDeploymentRequest,
		apigen.OpSetAutoResolve, apigen.OpRemoveAutoResolve, apigen.OpListToggleClaims,
		apigen.OpScaleApplication, apigen.OpRestartApplication, apigen.OpStartApplication,
		apigen.OpRedeployApplication, apigen.OpRollbackApplication, apigen.OpRetireApplication,
		apigen.OpDecommissionApplication, apigen.OpListServiceHomes, apigen.OpCompareServiceHome, apigen.OpMoveServiceHome,
		apigen.OpMoveApplication, apigen.OpListMoves:
		return h.Deploy == nil
	}
	return false
}

// rule is who may call an operation.
type rule struct {
	roles []string
	// machine asks for qits:system itself.
	machine bool
}

var rules = map[apicall.Operation]rule{
	apigen.OpListEnvironments:     {roles: RolesOpsAgent},
	apigen.OpCreateEnvironment:    {roles: RolesSystemOnly, machine: true},
	apigen.OpGetEnvironment:       {roles: RolesOpsAgent},
	apigen.OpUpdateEnvironment:    {roles: RolesSystemOnly, machine: true},
	apigen.OpDeleteEnvironment:    {roles: RolesSystemOnly, machine: true},
	apigen.OpListEnvironmentLinks: {roles: RolesOpsAgent},

	apigen.OpListServices:  {roles: RolesOpsAgent},
	apigen.OpUpsertService: {roles: RolesSystemOnly, machine: true},
	apigen.OpDeleteService: {roles: RolesSystemOnly, machine: true},

	apigen.OpListSettings:    {roles: RolesSettingsRd},
	apigen.OpPutSetting:      {roles: RolesSettingsWr},
	apigen.OpDeleteSetting:   {roles: RolesSettingsWr},
	apigen.OpPreviewSettings: {roles: RolesSettingsRd},

	apigen.OpListApplications:               {roles: RolesOpsAgent},
	apigen.OpListDeployments:                {roles: RolesOpsAgentSy},
	apigen.OpListDecommissions:              {roles: RolesOpsAgent},
	apigen.OpListDatabaseClaims:             {roles: RolesClaims},
	apigen.OpListIdpClientClaims:            {roles: RolesClaims},
	apigen.OpListToggleClaims:               {roles: RolesClaims},
	apigen.OpListPins:                       {roles: RolesClaims},
	apigen.OpGetRepositoryActiveDeployments: {roles: RolesOpsAgentSy},
	apigen.OpCheckHostClaims:                {roles: RolesOpsAgentSy},
	apigen.OpGetSplitCheck:                  {roles: RolesOpsAgent},

	apigen.OpSoftwareReleased:       {roles: RolesSystemOnly, machine: true},
	apigen.OpListDeploymentRequests: {roles: RolesOpsAgentSy},
	apigen.OpGetDeploymentRequest:   {roles: RolesOpsAgentSy},
	// As listDeploymentRequests, which shows the requests of any project.
	apigen.OpStreamDeployments:        {roles: RolesOpsAgentSy},
	apigen.OpApproveDeploymentRequest: {roles: RolesOpsAgent},
	apigen.OpDeclineDeploymentRequest: {roles: RolesOpsAgent},
	apigen.OpSetAutoResolve:           {roles: RolesOpsAgent},
	apigen.OpRemoveAutoResolve:        {roles: RolesOpsAgent},

	apigen.OpScaleApplication:        {roles: RolesOpsSy},
	apigen.OpRestartApplication:      {roles: RolesOps},
	apigen.OpStartApplication:        {roles: RolesOps},
	apigen.OpRedeployApplication:     {roles: RolesOps},
	apigen.OpRollbackApplication:     {roles: RolesOps},
	apigen.OpRetireApplication:       {roles: RolesOps},
	apigen.OpDecommissionApplication: {roles: RolesOps},

	apigen.OpListServiceHomes:   {roles: RolesOpsAgent},
	apigen.OpCompareServiceHome: {roles: RolesOpsAgent},
	apigen.OpMoveServiceHome:    {roles: RolesOpsSy},
	apigen.OpMoveApplication:    {roles: RolesOps},
	apigen.OpListMoves:          {roles: RolesOpsAgent},

	apigen.OpGetEgressGrants:  {roles: RolesTables},
	apigen.OpListEndpoints:    {roles: RolesOpsAgentSy},
	apigen.OpGetPublicEdge:    {roles: RolesOpsAgentSy},
	apigen.OpGetResolverDrift: {roles: RolesOpsAgent},
	apigen.OpAlignResolvers:   {roles: RolesOpsSy},

	apigen.OpGetBackupPlan:              {roles: RolesOpsAgentSy},
	apigen.OpCreateBackupDatabaseAccess: {roles: RolesSystemOnly, machine: true},
	apigen.OpDeleteBackupDatabaseAccess: {roles: RolesSystemOnly, machine: true},
}

// gate is the token check, unless it is off, and the rule of the operation. The name sources are
// open, see ingress.OpenPaths.
func (h *Handlers) gate(op apicall.Operation, next http.Handler) http.Handler {
	next = withQuery(next)
	if op == apigen.OpListNames || op == apigen.OpListPublicNames {
		return next
	}
	rule, ok := rules[op]
	if !ok {
		panic("the operation " + op.ID + " has no roles")
	}
	var handler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := h.checkRoles(r, rule.roles, rule.machine); err != nil {
			domain.WriteError(w, err)
			return
		}
		next.ServeHTTP(w, r)
	})
	if !h.DisableAuth && h.Validator != nil {
		handler = h.Validator.Middleware(rule.roles...)(handler)
	}
	return handler
}

type queryKey struct{}

// withQuery keeps the query as it was sent: a parameter given twice is refused, which a typed call
// does not show.
func withQuery(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), queryKey{}, r.URL.Query())))
	})
}

func queryOf(ctx context.Context) url.Values {
	q, _ := ctx.Value(queryKey{}).(url.Values)
	return q
}

// failed is the body of a 500. It says the error, as callers are used to.
func (h *Handlers) failed(_ *http.Request, err error) any {
	return apigen.Message{Message: domain.FormatError(err.Error(), http.StatusText(http.StatusInternalServerError))}
}

// refusals are an operation's answers to what the services refuse, by status.
type refusals[A any] map[int]func(apigen.Message) A

// refuse is the answer to err. An error that is no refusal of the operation is a 500.
func refuse[A any](err error, answers refusals[A]) (A, error) {
	var none A
	var he *domain.HTTPError
	if errors.As(err, &he) && answers[he.Status] != nil {
		return answers[he.Status](apigen.Message{Message: domain.FormatError(he.Message, http.StatusText(he.Status))}), nil
	}
	return none, err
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

// settingActor names who writes a setting: agent:<its id> for an admin agent, as qits-idp names it
// (qits-5558), or agent:<its subject> when its token states no id. Else the subject.
func settingActor(ctx context.Context) *string {
	who, claims := actorFrom(ctx), auth.ClaimsFrom(ctx)
	if who == nil || claims.ContextKind != "workspace-admin" || !claims.HasRole("qits:admin-agent") {
		return who
	}
	name := *who
	if parts := strings.Split(claims.Raw, "."); len(parts) == 3 {
		var said struct {
			AgentID string `json:"agent_id"`
		}
		payload, err := base64.RawURLEncoding.DecodeString(parts[1])
		if err == nil && json.Unmarshal(payload, &said) == nil && strings.TrimSpace(said.AgentID) != "" {
			name = strings.TrimSpace(said.AgentID)
		}
	}
	name = "agent:" + name
	return &name
}

// logSetting says who changed which setting, never its value. The row of a deleted setting is gone,
// so this line is all that names who deleted it.
func (h *Handlers) logSetting(ctx context.Context, what, application, environment, key string) {
	log := h.Log
	if log == nil {
		log = slog.Default()
	}
	by := "an operator"
	if who := settingActor(ctx); who != nil {
		by = *who
	}
	log.Info("a setting was "+what, "application", application, "environment", environment, "key", key, "by", by)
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

// maxBody bounds a request's body; the largest is a deployments.yml.
const maxBody = 16 << 20

// unreadable says why a body could not be read. was is the type that the text has always named.
func unreadable(err error, was string) error {
	var wrong *json.UnmarshalTypeError
	switch {
	case err == nil:
		return nil
	case errors.Is(err, io.EOF):
		return domain.BadRequest("request body is required")
	case errors.As(err, &wrong) && wrong.Field == "":
		return domain.BadRequest("invalid JSON body: json: cannot unmarshal " + wrong.Value + " into Go value of type " + was)
	case errors.As(err, &wrong):
		renamed := *wrong
		_, renamed.Struct, _ = strings.Cut(was, ".") // an anonymous struct has no name
		return domain.BadRequest("invalid JSON body: " + renamed.Error())
	case errors.As(err, new(*json.SyntaxError)):
		return domain.BadRequest("invalid JSON body: " + err.Error())
	}
	return domain.BadRequest("could not read request body: " + err.Error())
}
