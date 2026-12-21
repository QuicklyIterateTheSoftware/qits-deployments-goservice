// Package dbmoves implements operator and deployment-driven PostgreSQL database moves
// (in-place rename, streamed cross-server copy, volume copy, MoveSpace check, and SelfMove)
// matching qits-deployments-service's DatabaseMoves, MoveSpace, and SelfMove.
package dbmoves

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

const (
	DefaultRetention    = 7 * 24 * time.Hour
	DefaultTimeout      = time.Hour
	DefaultStopTimeout  = 2 * time.Minute
	DefaultSelfTimeout  = 10 * time.Minute
	DefaultSpaceFactor  = 1.1
	DefaultSpaceReserve = int64(5) * 1024 * 1024 * 1024 // 5 GiB

	labelMoveID   = "qits.platform.deployments.dbmove.move"
	labelKind     = "qits.platform.deployments.dbmove.kind"
	labelSelfMove = "qits.platform.deployments.dbmove.self-move"
)

// MoveDTO matches Java's PdDatabaseMoveDto (all 28 fields) byte-for-byte.
type MoveDTO struct {
	ID              string           `json:"id"`
	BatchID         string           `json:"batchId"`
	ApplicationName string           `json:"applicationName"`
	EnvironmentName string           `json:"environmentName"`
	ResourceName    string           `json:"resourceName"`
	SourceServer    string           `json:"sourceServer"`
	SourceDatabase  string           `json:"sourceDatabase"`
	TargetServer    string           `json:"targetServer"`
	TargetDatabase  string           `json:"targetDatabase"`
	SpecServer      *string          `json:"specServer"`
	SpecDatabase    *string          `json:"specDatabase"`
	KeptDatabase    *string          `json:"keptDatabase"`
	Origin          string           `json:"origin"`
	RequestedBy     *string          `json:"requestedBy"`
	State           string           `json:"state"`
	SourceCounts    map[string]int64 `json:"sourceCounts"`
	TargetCounts    map[string]int64 `json:"targetCounts"`
	SourceRows      *int64           `json:"sourceRows"`
	TargetRows      *int64           `json:"targetRows"`
	SourceBytes     *int64           `json:"sourceBytes"`
	TargetFreeBytes *int64           `json:"targetFreeBytes"`
	VolumeFreeBytes *int64           `json:"volumeFreeBytes"`
	Detail          *string          `json:"detail"`
	CreatedAt       time.Time        `json:"createdAt"`
	StartedAt       *time.Time       `json:"startedAt"`
	FinishedAt      *time.Time       `json:"finishedAt"`
	DropAfter       *time.Time       `json:"dropAfter"`
	DroppedAt       *time.Time       `json:"droppedAt"`
}

// MoveRequest is POST /deployments/api/database-moves.
type MoveRequest struct {
	Application string  `json:"application"`
	Resource    *string `json:"resource"`
	Server      *string `json:"server"`
	Database    *string `json:"database"`
}

// MoveResponse wraps a MoveDTO and optional operator note.
type MoveResponse struct {
	Move MoveDTO `json:"move"`
	Note *string `json:"note"`
}

// PlannedMove represents one validated pending move in a deployment batch.
type PlannedMove struct {
	MoveID         string
	ResourceID     string
	ResourceName   string
	ClaimApp       string
	EnvName        string
	SourceServer   string
	SourceDatabase string
	TargetServer   string
	TargetDatabase string
	Password       string
	InPlace        bool
	OperatorHeld   bool
}

// SelfMoveStep encodes the 14 pipe-separated fields of QITS_RESOURCE_<NAME>_MOVE.
type SelfMoveStep struct {
	ID             string
	Environment    string
	Resource       string
	SourceServer   string
	SourceHost     string
	SourceNetwork  string
	SourceDatabase string
	TargetServer   string
	TargetHost     string
	TargetNetwork  string
	TargetDatabase string
	Image          string
	AdminUser      string
	TimeoutSeconds int64
}

// Encode renders the exact 14-field pipe string.
func (s SelfMoveStep) Encode() string {
	return strings.Join([]string{
		s.ID, s.Environment, s.Resource,
		s.SourceServer, s.SourceHost, s.SourceNetwork, s.SourceDatabase,
		s.TargetServer, s.TargetHost, s.TargetNetwork, s.TargetDatabase,
		s.Image, s.AdminUser, strconv.FormatInt(s.TimeoutSeconds, 10),
	}, "|")
}

// ParseSelfMoveStep parses the 14-field pipe string.
func ParseSelfMoveStep(raw string) (SelfMoveStep, error) {
	parts := strings.Split(raw, "|")
	if len(parts) != 14 {
		return SelfMoveStep{}, fmt.Errorf("invalid self-move step: expected 14 fields, got %d", len(parts))
	}
	secs, err := strconv.ParseInt(parts[13], 10, 64)
	if err != nil {
		return SelfMoveStep{}, fmt.Errorf("invalid self-move timeout %q: %w", parts[13], err)
	}
	return SelfMoveStep{
		ID: parts[0], Environment: parts[1], Resource: parts[2],
		SourceServer: parts[3], SourceHost: parts[4], SourceNetwork: parts[5], SourceDatabase: parts[6],
		TargetServer: parts[7], TargetHost: parts[8], TargetNetwork: parts[9], TargetDatabase: parts[10],
		Image: parts[11], AdminUser: parts[12], TimeoutSeconds: secs,
	}, nil
}

// Service manages pd_database_move lifecycle, operator moves, aborts, and sweeps.
type Service struct {
	Pool           *db.Pool
	Driver         *swarm.Driver
	GitHost        *peers.GitHostClient
	AdminUser      string
	AdminPassword  string
	FlatNetwork    string
	PrivateNetwork string
	Retention      time.Duration
	Timeout        time.Duration
	StopTimeout    time.Duration
	Stream         bool
	SpaceFactor    float64
	SpaceReserve   int64
	EnqueueMove    func(fn func(context.Context))
	RedeployLive   func(ctx context.Context, app, envID string) error
	Log            *slog.Logger

	// DropHold names databases the retired-database sweep never drops (qits-4313).
	DropHold []string
	// DropDelay is how long a retired application's database is kept; zero means DefaultDropDelay.
	DropDelay time.Duration
	// ServerSQL runs admin SQL on a database server; nil means a one-shot psql container.
	ServerSQL ServerSQL

	abortMu   sync.Mutex
	held      map[string]string // app|env|resource -> moveId
	aborts    map[string]string // moveId -> actor
	switching map[string]bool   // moveId -> true once switch starts
}

func (s *Service) log() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.Default()
}

func (s *Service) retention() time.Duration {
	if s.Retention > 0 {
		return s.Retention
	}
	return DefaultRetention
}

func (s *Service) timeout() time.Duration {
	if s.Timeout > 0 {
		return s.Timeout
	}
	return DefaultTimeout
}

func (s *Service) spaceFactor() float64 {
	if s.SpaceFactor > 0 {
		return s.SpaceFactor
	}
	return DefaultSpaceFactor
}

func (s *Service) spaceReserve() int64 {
	if s.SpaceReserve > 0 {
		return s.SpaceReserve
	}
	return DefaultSpaceReserve
}

func (s *Service) networkFor(server string) string {
	if server == resources.ServerPrivate {
		if s.PrivateNetwork != "" {
			return s.PrivateNetwork
		}
		return "qits-private"
	}
	if s.FlatNetwork != "" {
		return s.FlatNetwork
	}
	return "qits-net"
}

func (s *Service) adminUser() string {
	if strings.TrimSpace(s.AdminUser) != "" {
		return s.AdminUser
	}
	return "postgres"
}

// List implements GET /deployments/api/database-moves[?application=<name>].
func (s *Service) List(ctx context.Context, application string) ([]MoveDTO, error) {
	app := strings.TrimSpace(application)
	if app != "" {
		var err error
		app, err = domain.RequireName(app, "application name")
		if err != nil {
			return nil, err
		}
	}
	rows, err := store.New(s.Pool).ListDatabaseMoves(ctx, app)
	if err != nil {
		return nil, err
	}
	out := make([]MoveDTO, 0, len(rows))
	for _, r := range rows {
		out = append(out, toMoveDTO(r))
	}
	return out, nil
}

// Get implements GET /deployments/api/database-moves/{id}.
func (s *Service) Get(ctx context.Context, id string) (MoveResponse, error) {
	row, err := store.New(s.Pool).GetDatabaseMoveByID(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return MoveResponse{}, domain.NotFound("no database move " + id)
	}
	if err != nil {
		return MoveResponse{}, err
	}
	return MoveResponse{Move: toMoveDTO(row), Note: nil}, nil
}

// RequestMove implements POST /deployments/api/database-moves with every Java validation & error message.
func (s *Service) RequestMove(ctx context.Context, req MoveRequest, actor string) (MoveResponse, error) {
	rawApp := strings.TrimSpace(req.Application)
	if rawApp == "" {
		return MoveResponse{}, domain.BadRequest("application is required")
	}
	app, err := domain.RequireName(rawApp, "application name")
	if err != nil {
		return MoveResponse{}, domain.BadRequest("Invalid application name — lowercase letters, digits and inner dashes, max 63 chars")
	}
	var resName string
	if req.Resource != nil && strings.TrimSpace(*req.Resource) != "" {
		resName, err = domain.RequireResourceName(strings.TrimSpace(*req.Resource))
		if err != nil {
			return MoveResponse{}, domain.BadRequest("Invalid resource name — lowercase letters, digits and inner dashes, max 32 chars")
		}
	}
	var targetServer string
	if req.Server != nil && strings.TrimSpace(*req.Server) != "" {
		sv := strings.ToLower(strings.TrimSpace(*req.Server))
		if sv != resources.ServerPublic && sv != resources.ServerPrivate {
			return MoveResponse{}, domain.BadRequest(fmt.Sprintf("`%s` is not a database server — it is public or private", strings.TrimSpace(*req.Server)))
		}
		targetServer = sv
	}
	var targetDB string
	if req.Database != nil && strings.TrimSpace(*req.Database) != "" {
		targetDB, err = domain.RequireDatabaseName(strings.TrimSpace(*req.Database))
		if err != nil {
			return MoveResponse{}, domain.BadRequest("Invalid database name — `qits_` followed by lowercase letters, digits and underscores, max 63 chars")
		}
	}
	if app == "qits-deployments" {
		return MoveResponse{}, domain.Conflict("qits-deployments's own databases move only with its own deployment, when its exposure changes: its successor moves them before it starts (qits-2209)")
	}

	q := store.New(s.Pool)
	envs, err := q.ListEnvironments(ctx)
	if err != nil {
		return MoveResponse{}, err
	}
	var tier *store.PdEnvironment
	for i := range envs {
		if envs[i].Designated {
			tier = &envs[i]
			break
		}
	}
	if tier == nil {
		return MoveResponse{}, domain.Conflict("no environment is designated, so nothing is deployed to move")
	}

	resRows, err := q.ListResourcesForAppAndEnv(ctx, store.ListResourcesForAppAndEnvParams{
		ApplicationName: app,
		EnvironmentName: &tier.Name,
	})
	if err != nil {
		return MoveResponse{}, err
	}
	var pgClaims []store.PdResource
	for _, r := range resRows {
		if r.ResourceType == resources.TypePostgres && r.DatabaseName != nil {
			pgClaims = append(pgClaims, r)
		}
	}
	if len(pgClaims) == 0 {
		return MoveResponse{}, domain.NotFound(fmt.Sprintf("%s holds no database in %s", app, tier.Name))
	}
	var claim *store.PdResource
	if resName == "" {
		if len(pgClaims) > 1 {
			names := make([]string, len(pgClaims))
			for i, c := range pgClaims {
				names[i] = c.ResourceName
			}
			slices.Sort(names)
			return MoveResponse{}, domain.BadRequest(fmt.Sprintf("%s holds %d databases (%s) — name one with `resource`", app, len(pgClaims), strings.Join(names, ", ")))
		}
		claim = &pgClaims[0]
		resName = claim.ResourceName
	} else {
		for i := range pgClaims {
			if pgClaims[i].ResourceName == resName {
				claim = &pgClaims[i]
				break
			}
		}
		if claim == nil {
			return MoveResponse{}, domain.NotFound(fmt.Sprintf("%s holds no database as `%s` in %s", app, resName, tier.Name))
		}
	}

	// Find serving deployment.
	deps, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
		ApplicationName: app,
		EnvironmentID:   &tier.ID,
	})
	if err != nil {
		return MoveResponse{}, err
	}
	var serving *store.PdDeployment
	for i := range deps {
		switch deps[i].Status {
		case "ACTIVE", "SCALED_TO_ZERO":
			serving = &deps[i]
		case "FAILED", "ROLLED_BACK", "IMAGE_MISSING":
			continue
		default:
			break
		}
		if serving != nil {
			break
		}
	}
	if serving == nil {
		return MoveResponse{}, domain.Conflict(fmt.Sprintf("%s has no deployment serving in %s to redeploy against the moved database", app, tier.Name))
	}

	// Find release request coordinates for serving deployment.
	reqRow, err := q.FindDeploymentRequestByDeploymentID(ctx, &serving.ID)
	if errors.Is(err, pgx.ErrNoRows) && serving.Version != nil {
		reqRow, err = q.FindNewestDeploymentRequestForAppVersion(ctx, store.FindNewestDeploymentRequestForAppVersionParams{
			ApplicationName: app,
			Version:         *serving.Version,
		})
	}
	if errors.Is(err, pgx.ErrNoRows) {
		ver := ""
		if serving.Version != nil {
			ver = *serving.Version
		}
		return MoveResponse{}, domain.Conflict(fmt.Sprintf("no release request is on record for %s@%s, so there is nothing to redeploy", app, ver))
	}
	if err != nil {
		return MoveResponse{}, err
	}
	if reqRow.RepoID == nil || *reqRow.RepoID == "" || serving.Version == nil || *serving.Version == "" {
		return MoveResponse{}, domain.Conflict(fmt.Sprintf("%s's live deployment names no released version of a repository", app))
	}

	// Read live spec to determine specServer & specDatabase.
	specServer := resources.ServerPublic
	specDB := *claim.DatabaseName
	if s.GitHost != nil {
		if reqRow.RepoName == nil || *reqRow.RepoName == "" {
			return MoveResponse{}, domain.BadGateway(fmt.Sprintf("could not read the spec of the live version %s: the name of its repository %s is unknown here — no release this deployer accepted names it — and the git host serves a spec by repository id to qits-projects only", *serving.Version, *reqRow.RepoID))
		}
		projID := ""
		if reqRow.ProjectID != nil {
			projID = *reqRow.ProjectID
		}
		blob, blobErr := s.GitHost.ReadBlob(ctx, peers.RepositoryRef{RepoID: *reqRow.RepoID, ProjectID: projID, RepoName: *reqRow.RepoName}, "refs/tags/"+*serving.Version, ".config/qits/deployments.yml")
		if blobErr != nil {
			return MoveResponse{}, domain.BadGateway(fmt.Sprintf("could not read the spec of the live version %s: %v", *serving.Version, blobErr))
		}
		if blob.Found {
			parsed, parseErr := spec.Parse(blob.Content, ".config/qits/deployments.yml of "+*reqRow.RepoName)
			if parseErr != nil {
				return MoveResponse{}, domain.BadGateway(fmt.Sprintf("could not read the spec of the live version %s: %v", *serving.Version, parseErr))
			}
			specServer = resources.ServerForExposure(parsed.Exposure)
			resolved, resErr := resources.Resolve(app, tier.Name, parsed.Resources)
			if resErr != nil {
				return MoveResponse{}, domain.BadGateway(fmt.Sprintf("could not read the spec of the live version %s: %v", *serving.Version, resErr))
			}
			found := false
			for _, r := range resolved {
				if r.Type == spec.ResourcePostgres && r.Name == resName {
					specDB = r.Database
					found = true
					break
				}
			}
			if !found {
				return MoveResponse{}, domain.Conflict(fmt.Sprintf("%s@%s no longer declares `%s`, so a redeploy would not provision it", app, *serving.Version, resName))
			}
		}
	}

	if targetServer == "" {
		targetServer = specServer
	}
	if targetDB == "" {
		targetDB = specDB
	}
	if claim.Server == targetServer && *claim.DatabaseName == targetDB {
		return MoveResponse{}, domain.Conflict(fmt.Sprintf("nothing to move: `%s` of %s already is %s/%s", resName, app, targetServer, targetDB))
	}
	if claim.Server != targetServer && s.Driver != nil {
		host := resources.ServerHost(targetServer, tier.Name)
		if _, ok := s.Driver.RunningImage(ctx, host); !ok {
			return MoveResponse{}, domain.Conflict(fmt.Sprintf("the move of `%s` of %s is deferred: the %s postgres is not deployed in %s", resName, app, targetServer, tier.Name))
		}
	}

	// Check target DB collision in same tier on targetServer.
	byDB, err := q.ListResourcesByDatabase(ctx, &targetDB)
	if err != nil {
		return MoveResponse{}, err
	}
	for _, other := range byDB {
		if other.ID == claim.ID {
			continue
		}
		if (other.EnvironmentName == nil || *other.EnvironmentName == tier.Name) && other.Server == targetServer {
			return MoveResponse{}, domain.Conflict(fmt.Sprintf("`%s` is already provisioned for %s", targetDB, other.ApplicationName))
		}
	}

	if strings.TrimSpace(actor) == "" {
		actor = "an operator"
	}
	moveID := ids.New().String()
	now := time.Now().UTC()
	row, err := q.InsertDatabaseMove(ctx, store.InsertDatabaseMoveParams{
		ID:              moveID,
		BatchID:         moveID,
		ApplicationName: app,
		EnvironmentName: tier.Name,
		ResourceName:    resName,
		SourceServer:    claim.Server,
		SourceDatabase:  *claim.DatabaseName,
		TargetServer:    targetServer,
		TargetDatabase:  targetDB,
		SpecServer:      &specServer,
		SpecDatabase:    &specDB,
		Origin:          "OPERATOR",
		RequestedBy:     &actor,
		State:           "QUEUED",
		CreatedAt:       now,
	})
	if err != nil {
		return MoveResponse{}, err
	}

	var note *string
	if targetServer != specServer || targetDB != specDB {
		n := fmt.Sprintf("this overrides the spec: the next deployment of %s moves it back to %s/%s, which its spec resolves to", app, specServer, specDB)
		note = &n
	}

	if s.EnqueueMove != nil && s.RedeployLive != nil {
		holdKey := app + "|" + tier.Name + "|" + resName
		envID := tier.ID
		ver := *serving.Version
		s.EnqueueMove(func(wctx context.Context) {
			s.abortMu.Lock()
			if s.held == nil {
				s.held = map[string]string{}
			}
			s.held[holdKey] = moveID
			s.abortMu.Unlock()
			defer func() {
				s.abortMu.Lock()
				delete(s.held, holdKey)
				s.abortMu.Unlock()
				s.settleUnconsumed(wctx, moveID, app, ver)
			}()
			if err := s.RedeployLive(wctx, app, envID); err != nil {
				s.log().Warn("operator database move redeploy failed", "moveId", moveID, "error", err)
			}
		})
	}

	return MoveResponse{Move: toMoveDTO(row), Note: note}, nil
}

// Abort implements POST /deployments/api/database-moves/{id}/abort.
func (s *Service) Abort(ctx context.Context, id, actor string) (MoveResponse, error) {
	if strings.TrimSpace(actor) == "" {
		actor = "an operator"
	}
	q := store.New(s.Pool)
	row, err := q.GetDatabaseMoveByID(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return MoveResponse{}, domain.NotFound("no database move " + id)
	}
	if err != nil {
		return MoveResponse{}, err
	}

	var memberIDs []string
	s.abortMu.Lock()
	switch row.State {
	case "QUEUED":
		s.abortMu.Unlock()
		return MoveResponse{}, domain.Conflict(fmt.Sprintf("the move %s is still QUEUED behind its redeploy: nothing of it runs yet to abort", id))
	case "MOVED", "ABORTED", "REFUSED":
		s.abortMu.Unlock()
		return MoveResponse{}, domain.Conflict(fmt.Sprintf("the move %s is already %s", id, row.State))
	case "SWITCHING", "SWITCHED", "ROLLING_BACK":
		s.abortMu.Unlock()
		return MoveResponse{}, domain.Conflict(fmt.Sprintf("the move %s is past its switch: the claim already points at the target, so an abort would strand it — it finishes with its deployment, or is rolled back when that does not go live", id))
	}
	if s.switching[id] {
		s.abortMu.Unlock()
		return MoveResponse{}, domain.Conflict(fmt.Sprintf("the move %s is past its switch: the claim already points at the target, so an abort would strand it — it finishes with its deployment, or is rolled back when that does not go live", id))
	}
	if s.aborts == nil {
		s.aborts = map[string]string{}
	}
	s.aborts[id] = actor
	s.abortMu.Unlock()

	batchRows, err := q.ListDatabaseMovesByBatch(ctx, row.BatchID)
	if err == nil {
		for _, m := range batchRows {
			memberIDs = append(memberIDs, m.ID)
		}
	} else {
		memberIDs = []string{id}
	}

	if s.Driver != nil {
		for _, mid := range memberIDs {
			res, err := s.Driver.Runner.Run(ctx, s.Driver.Cfg.Credentials.ChildEnv(), "", s.Driver.Cfg.Binary,
				"ps", "-aq", "--filter", "label="+labelMoveID+"="+mid)
			if err == nil && res.ExitCode == 0 {
				if cids := strings.Fields(res.Stdout); len(cids) > 0 {
					args := append([]string{"rm", "-f"}, cids...)
					_, _ = s.Driver.Runner.Run(ctx, s.Driver.Cfg.Credentials.ChildEnv(), "", s.Driver.Cfg.Binary, args...)
				}
			}
		}
	}

	note := "the abort is asked for; the move ends ABORTED once its running step is killed"
	return MoveResponse{Move: toMoveDTO(row), Note: &note}, nil
}

// Confirm transitions SWITCHED moves for deploymentID to MOVED and sets drop_after.
func (s *Service) Confirm(ctx context.Context, deploymentID string) error {
	now := time.Now().UTC()
	dropAfter := now.Add(s.retention())
	return store.New(s.Pool).ConfirmDatabaseMovesForDeployment(ctx, store.ConfirmDatabaseMovesForDeploymentParams{
		DeploymentID: &deploymentID,
		FinishedAt:   &now,
		DropAfter:    &dropAfter,
	})
}

// SweepExpired drops kept_database copies whose retention window has passed.
func (s *Service) SweepExpired(ctx context.Context) {
	if s.Driver == nil || strings.TrimSpace(s.AdminPassword) == "" {
		return
	}
	now := time.Now().UTC()
	expired, err := store.New(s.Pool).ListExpiredKeptDatabaseMoves(ctx, &now)
	if err != nil {
		return
	}
	for _, m := range expired {
		if m.KeptDatabase == nil || *m.KeptDatabase == "" {
			continue
		}
		host := resources.ServerHost(m.SourceServer, m.EnvironmentName)
		info, ok := s.Driver.RunningImage(ctx, host)
		if !ok || info.Image == "" {
			continue
		}
		script := fmt.Sprintf(`set -eu
psql -v ON_ERROR_STOP=1 -h "$PGHOST" -p 5432 -U "$PGUSER" -d postgres -c "DROP DATABASE IF EXISTS %s;"
`, *m.KeptDatabase)
		if err := s.runScript(ctx, m.SourceServer, host, info.Image, "drop-kept", m.ID, script); err != nil {
			s.log().Warn("failed dropping expired kept database", "moveId", m.ID, "kept", *m.KeptDatabase, "error", err)
			continue
		}
		dropped := time.Now().UTC()
		_ = store.New(s.Pool).UpdateDatabaseMoveState(ctx, store.UpdateDatabaseMoveStateParams{
			ID:        m.ID,
			State:     m.State,
			DroppedAt: &dropped,
		})
	}
}

func (s *Service) settleUnconsumed(ctx context.Context, moveID, app, version string) {
	q := store.New(s.Pool)
	row, err := q.GetDatabaseMoveByID(ctx, moveID)
	if err != nil || row.State != "QUEUED" {
		return
	}
	now := time.Now().UTC()
	detail := fmt.Sprintf("the redeploy of %s@%s never reached its provisioning — no deployment", app, version)
	_ = q.UpdateDatabaseMoveState(ctx, store.UpdateDatabaseMoveStateParams{
		ID:         moveID,
		State:      "REFUSED",
		Detail:     &detail,
		FinishedAt: &now,
	})
}

func (s *Service) runScript(ctx context.Context, server, pgHost, image, purpose, moveID, script string) error {
	_, err := s.runScriptOutput(ctx, server, pgHost, image, purpose, moveID, script, false)
	return err
}

// runScriptOutput runs script in a one-shot container on the server's network. With
// wantOutput it returns the container's standard output once the script succeeds.
func (s *Service) runScriptOutput(ctx context.Context, server, pgHost, image, purpose, moveID, script string, wantOutput bool) (string, error) {
	var b [6]byte
	_, _ = rand.Read(b[:])
	cname := fmt.Sprintf("qits-dbmove-%s-%s", purpose, hex.EncodeToString(b[:]))
	env := append(s.Driver.Cfg.Credentials.ChildEnv(), "PGPASSWORD="+s.AdminPassword)
	args := []string{
		"run", "-d",
		"--name", cname,
		"--pull", "never",
		"--network", s.networkFor(server),
		"--label", labelMoveID + "=" + moveID,
		"-e", "PGHOST=" + pgHost,
		"-e", "PGUSER=" + s.adminUser(),
		"-e", "PGPASSWORD",
		"--entrypoint", "sh",
		image, "-c", script,
	}
	res, err := s.Driver.Runner.Run(ctx, env, "", s.Driver.Cfg.Binary, args...)
	if err != nil {
		return "", err
	}
	if res.ExitCode != 0 {
		return "", fmt.Errorf("docker run failed: %s", strings.ReplaceAll(res.Combined(), s.AdminPassword, "***"))
	}
	defer func() {
		rmCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = s.Driver.Runner.Run(rmCtx, s.Driver.Cfg.Credentials.ChildEnv(), "", s.Driver.Cfg.Binary, "rm", "-f", cname)
	}()
	wRes, err := s.Driver.Runner.Run(ctx, s.Driver.Cfg.Credentials.ChildEnv(), "", s.Driver.Cfg.Binary, "wait", cname)
	if err != nil {
		return "", err
	}
	if wRes.ExitCode != 0 || strings.TrimSpace(wRes.Stdout) != "0" {
		lRes, _ := s.Driver.Runner.Run(ctx, s.Driver.Cfg.Credentials.ChildEnv(), "", s.Driver.Cfg.Binary, "logs", "--tail", "500", cname)
		return "", fmt.Errorf("dbmove container exited %s: %s", strings.TrimSpace(wRes.Stdout), strings.ReplaceAll(lRes.Combined(), s.AdminPassword, "***"))
	}
	if !wantOutput {
		return "", nil
	}
	oRes, err := s.Driver.Runner.Run(ctx, s.Driver.Cfg.Credentials.ChildEnv(), "", s.Driver.Cfg.Binary, "logs", cname)
	if err != nil {
		return "", err
	}
	if oRes.ExitCode != 0 {
		return "", fmt.Errorf("reading the output of %s failed: %s", cname, strings.ReplaceAll(oRes.Combined(), s.AdminPassword, "***"))
	}
	return oRes.Stdout, nil
}

// CheckMoveSpace computes whether a batch of copying moves fits within free disk space + reserve.
func CheckMoveSpace(sourceBytes, targetFreeBytes int64, factor float64, reserve int64, streamed bool) error {
	copyBytes := int64(math.Ceil(float64(sourceBytes) * factor))
	needed := copyBytes
	if !streamed {
		needed = 2 * copyBytes
	}
	if targetFreeBytes < needed+reserve {
		return fmt.Errorf("insufficient disk space for database move: need %d bytes (+ %d reserve), only %d bytes free", needed, reserve, targetFreeBytes)
	}
	return nil
}

func toMoveDTO(r store.PdDatabaseMove) MoveDTO {
	var srcCounts, dstCounts map[string]int64
	var srcRows, dstRows *int64
	if len(r.SourceCounts) > 0 && string(r.SourceCounts) != "null" {
		if json.Unmarshal(r.SourceCounts, &srcCounts) == nil && srcCounts != nil {
			var sum int64
			for _, v := range srcCounts {
				sum += v
			}
			srcRows = &sum
		}
	}
	if len(r.TargetCounts) > 0 && string(r.TargetCounts) != "null" {
		if json.Unmarshal(r.TargetCounts, &dstCounts) == nil && dstCounts != nil {
			var sum int64
			for _, v := range dstCounts {
				sum += v
			}
			dstRows = &sum
		}
	}
	return MoveDTO{
		ID:              r.ID,
		BatchID:         r.BatchID,
		ApplicationName: r.ApplicationName,
		EnvironmentName: r.EnvironmentName,
		ResourceName:    r.ResourceName,
		SourceServer:    r.SourceServer,
		SourceDatabase:  r.SourceDatabase,
		TargetServer:    r.TargetServer,
		TargetDatabase:  r.TargetDatabase,
		SpecServer:      r.SpecServer,
		SpecDatabase:    r.SpecDatabase,
		KeptDatabase:    r.KeptDatabase,
		Origin:          r.Origin,
		RequestedBy:     r.RequestedBy,
		State:           r.State,
		SourceCounts:    srcCounts,
		TargetCounts:    dstCounts,
		SourceRows:      srcRows,
		TargetRows:      dstRows,
		SourceBytes:     r.SourceBytes,
		TargetFreeBytes: r.TargetFreeBytes,
		VolumeFreeBytes: r.VolumeFreeBytes,
		Detail:          r.Detail,
		CreatedAt:       r.CreatedAt.UTC(),
		StartedAt:       r.StartedAt,
		FinishedAt:      r.FinishedAt,
		DropAfter:       r.DropAfter,
		DroppedAt:       r.DroppedAt,
	}
}
