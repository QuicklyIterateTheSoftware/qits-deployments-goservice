package deploy

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/dbdrops"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/egress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/hostclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projectslugs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicmgmt"
	"qits.wohlben.eu/qits-deployments-goservice/internal/reads"
	"qits.wohlben.eu/qits-deployments-goservice/internal/resources"
	"qits.wohlben.eu/qits-deployments-goservice/internal/settings"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/splitcheck"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

const (
	ProjectCompletedLimit = 10
	MaxOwedAttempts       = 5
	SpecRetryDeadline     = 60 * time.Minute
	// RedeployRetryDeadline bounds how long a redeploy waits for a git host that does not answer.
	// It is short: the row is QUEUED meanwhile, which holds other levers of the place back.
	RedeployRetryDeadline = 10 * time.Minute
	// redeployRetryBudget bounds the time one tick spends on held redeploys, so that a git host
	// that times out does not keep the worker from other deployments.
	redeployRetryBudget = 15 * time.Second
	// restartPatience is the least time that a file which was not readable before a start is asked for
	// after it.
	restartPatience = 10 * time.Minute
	// defaultAdoptedGoneGrace is how long an adopted healthy rename successor must remain continuously
	// absent before it is treated as gone and undone.
	defaultAdoptedGoneGrace = 2 * time.Minute
)

var (
	reRunID   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	reRefID   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9-]{0,63}$`)
	reVersion = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]{0,63}$`)
)

// Door distinguishes manual HTTP intake from bus event intake.
type Door string

const (
	DoorManual       Door = "MANUAL"
	DoorReleaseEvent Door = "RELEASE_EVENT"
)

// The shapes of the API, as docs/openapi.yml has them.
type (
	SoftwareReleasedRequest = apigen.SoftwareReleasedEvent
)

// DeploymentRequestDTO is what PdDeploymentRequestDto is made from.
type DeploymentRequestDTO struct {
	ID                        string     `json:"id"`
	ApplicationName           string     `json:"applicationName"`
	Variant                   *string    `json:"variant"`
	Variants                  []string   `json:"variants"`
	Version                   string     `json:"version"`
	EnvironmentID             *string    `json:"-"` // finds the name
	EnvironmentName           *string    `json:"environmentName"`
	PackageName               *string    `json:"packageName"`
	Priority                  *string    `json:"priority"`
	RepoID                    *string    `json:"-"` // finds the name
	RepositoryName            *string    `json:"repositoryName"`
	ProjectID                 *string    `json:"-"` // finds the slug
	ProjectSlug               *string    `json:"projectSlug"`
	QualityGate               string     `json:"qualityGate"`
	GateDetail                *string    `json:"gateDetail"`
	DeploymentID              *string    `json:"deploymentId"`
	CreatedAt                 time.Time  `json:"createdAt"`
	GateSettledAt             *time.Time `json:"gateSettledAt"`
	DeploymentStatus          *string    `json:"deploymentStatus"`
	DeployHold                bool       `json:"deployHold"`
	ReleaseRequestQualifiedID *string    `json:"releaseRequestQualifiedId"`
	ApprovedBy                *string    `json:"approvedBy"`
	ApprovedAt                *time.Time `json:"approvedAt"`
	DeclinedBy                *string    `json:"declinedBy"`
	DeclinedAt                *time.Time `json:"declinedAt"`
	// AutoResolve is what the request waits for, or nil.
	AutoResolve *AutoResolveDTO `json:"autoResolve"`
}

// DeploymentRequestDetailResponse is returned by GET /approve /decline.
type DeploymentRequestDetailResponse struct {
	DeploymentRequest DeploymentRequestDTO `json:"deploymentRequest"`
	Deployment        *reads.DeploymentDTO `json:"deployment"`
}

// ReleaseInput is an internal release announcement queued onto the worker.
type ReleaseInput struct {
	EventID                   string // pd_owed_release.event_id: of the bus, or askPrefix and the ask's key
	OwedID                    string
	RunID                     *string
	Repo                      peers.RepositoryRef
	ApplicationName           string
	Version                   string
	PackageName               *string
	Priority                  *string
	DeployHold                bool
	ReleaseRequestQualifiedID *string
	CausationID               *string
	Door                      Door

	state *releaseState // what came of it so far; set once it runs
	begun *begun        // what the interrupted deployment that it goes on with began with
}

// specRetry is a release that waits, for a file or for the tables (owed.go).
type specRetry struct {
	input    ReleaseInput
	heldRows map[string]string // the rows that say so, by environment
	firstAt  time.Time
	// forMain: the main file did not answer. forVariant: it did, and a variant's did not.
	forMain, forVariant bool
	// variants are the only ones that wait, by name, since the main application was dealt with; nil
	// is the whole release.
	variants []string
}

// Engine is the single-worker deployment orchestrator matching DeployService.java.
type Engine struct {
	Pool       *db.Pool
	Driver     *swarm.Driver
	Topology   *topology.Service
	Settings   *settings.Service
	HostClaims *hostclaims.Checker
	SplitCheck *splitcheck.Checker
	Resources  *resources.Provisioner
	DBDrops    *dbdrops.Service
	Egress     *egress.Service
	// PublicIngress is nil where no public ingress can run.
	PublicIngress *publicingress.Service
	Endpoints     *endpoints.Service
	Certs         *certs.Manager
	Announcer     *bus.Announcer
	GitHost       *peers.GitHostClient
	Artifacts     *peers.ArtifactsClient
	Projects      *peers.ProjectsClient
	// ProjectSlugs asks qits-projects for a project that no event told of; built from Projects when nil.
	ProjectSlugs *projectslugs.Slugs
	// ProjectDirectory finds the project whose names a deployment serves; built from Pool and
	// ProjectSlugs when nil.
	ProjectDirectory *projects.Directory
	Release          *peers.ReleaseClient
	// Toggles reads the toggles that held deployments wait for; without it none can be read.
	Toggles         ToggleReader
	PlatformDomain  string
	NodesControl    domain.Called // where this deployer calls nodes-control
	ImageRepository string
	// PullRetryDelays are the waits between the attempts of an image pull that failed with an
	// error (Java qits.deployments.pull-retry-delays, qits-3261): three waits, four attempts. A
	// missing image and a refused credential are answers and are not retried. Nil pulls once.
	PullRetryDelays []time.Duration
	ObserveEvery    time.Duration
	OwedSweepEvery  time.Duration
	HoldSweepEvery  time.Duration
	// DropSweepEvery is how often the retired-database sweep runs; zero runs it only at boot.
	DropSweepEvery time.Duration
	// CrashCheckEvery is how often the new deployments are asked for a crash (crash.go); zero never asks.
	CrashCheckEvery time.Duration
	// NodesCheckEvery is how often what waits for nodes-control is looked at (nodes_wait.go); zero never.
	NodesCheckEvery time.Duration
	// DNS says which address each name has now. Without it no service moves to another node (moves.go).
	DNS *peers.DNSClient
	// Reach asks a service at an address by its name, as who calls it does. Nil is reachService.
	Reach func(ctx context.Context, name, path, address string) error
	// PublicReach verifies TLS on port 443/8443 of a public-ingress candidate (tests override).
	PublicReach func(ctx context.Context, host, address string, port int) error
	// AskPublicStatus queries a Swarm public-ingress's status at ip:8443 over ALPN public-ingress/1.
	AskPublicStatus func(ctx context.Context, address, serverName string) (publicmgmt.RegisterStatus, error)
	// MoveTimes are how long the steps of a move may take; those of usualMoveTimes when zero.
	MoveTimes MoveTimes
	// OwnUpdateMaxDefer bounds how long an own-service update waits behind queued work before
	// refusing new unpersisted levers, draining accepted ones, and updating itself anyway; zero
	// uses DefaultOwnUpdateMaxDefer.
	OwnUpdateMaxDefer time.Duration
	// AdoptedGoneGrace bounds how long an adopted healthy rename successor must remain continuously
	// absent before it is treated as gone and undone; zero uses defaultAdoptedGoneGrace.
	AdoptedGoneGrace time.Duration
	Log              *slog.Logger

	Tips       *ReleaseTips
	Observer   *Observer
	HoldIssues *HoldIssues
	// AutoResolve starts held deployments whose criterion is met.
	AutoResolve *AutoResolver

	instanceID string
	started    time.Time // when Run began
	workCh     chan func(context.Context)
	workerDone chan struct{}
	obsPending atomic.Bool
	// nodesPending is the same for what CheckNodes found.
	nodesPending atomic.Bool
	// ownWaits is the id of the deployer's own deployment while nodes-control does not say its outcome.
	ownWaits atomic.Value

	moves movesState // moves.go

	retryMu     sync.Mutex
	specRetries map[string]*specRetry // by slot
	// unanswered are the asks, by event id, that postgres may have stored without saying so.
	unanswered sync.Map
	// waitedFor are the results of a rename under way that the worker has waited for once (resultOnce).
	waitedFor sync.Map
	// certRefusedAt is when qits-certificates first refused a certificate for a rename restore, by deployment id.
	certRefusedAt sync.Map
	// heldRedeploys are the redeploys whose spec could not be read yet, by deployment id.
	heldRedeploys map[string]redeployJob
	// pendingSettlements are terminal deployment status updates that failed against postgres and are
	// retried before another operation on the same place and at the start of RetryRedeploys until
	// committed, keyed by deployment id.
	pendingSettlements   map[string]pendingSettlement
	pendingSettlementSeq uint64

	// owedRetirements are the rename retirements a failed step left, keyed by tier and
	// predecessor; RetryRetirements finishes them on the observation's cadence.
	retireMu        sync.Mutex
	owedRetirements map[string]retirement

	// statementFault is what settleStatements could not do the last time. The worker alone touches it.
	statementFault string

	// tagless are the held requests whose tag was gone when their commit was asked for. The worker
	// alone touches it.
	tagless map[string]bool

	// alignment is touched by the worker alone.
	alignment resolverAlignment

	// undecided are the owed releases, by id, that takeUp leaves, with the reason it logged. The worker alone
	// touches it.
	undecided map[string]string

	// watches are the deployments that Swarm still watches (watch.go). The worker alone touches it.
	watches []*watch
	// ended has every deployment that has its verdict, for the worker to settle.
	ended chan *watch

	// Own-service update deferral and lever gating (own_update.go).
	ownMu         sync.Mutex
	runCtx        context.Context
	workerActive  bool
	stopped       bool
	ownDraining   bool
	pendingLevers int
	leverNotify   chan struct{}

	// Worker-only state for own-service deferral and draining.
	drainingForOwn  bool
	ownWaitingSince time.Time
	ownDeferredLog  bool
	ownTasks        []func(context.Context)
	postOwnWork     []func(context.Context)
}

// NewEngine wires defaults and internal sub-components.
func NewEngine(e *Engine) *Engine {
	e.instanceID = ids.New().String()
	e.workCh = make(chan func(context.Context), 256)
	e.workerDone = make(chan struct{})
	e.ended = make(chan *watch, maxWatched+1) // the watched ones and the one that starts, so that no sender waits
	e.leverNotify = make(chan struct{}, 1)
	e.specRetries = map[string]*specRetry{}
	e.heldRedeploys = map[string]redeployJob{}
	e.pendingSettlements = map[string]pendingSettlement{}
	e.tagless = map[string]bool{}
	e.undecided = map[string]string{}
	if e.ImageRepository == "" {
		e.ImageRepository = "qits"
	}
	if e.ProjectSlugs == nil && e.Projects != nil {
		e.ProjectSlugs = &projectslugs.Slugs{Directory: e.Projects, Log: e.Log}
	}
	if e.ProjectDirectory == nil {
		e.ProjectDirectory = &projects.Directory{Pool: e.Pool, Slugs: e.ProjectSlugs}
	}
	// The one client is shared with what records a release's other files.
	if e.GitHost != nil && e.GitHost.SlugOf == nil {
		// qits-projects first: an event, which any service can publish, must not say where a file is read (qits-5401).
		e.GitHost.SlugOf = func(ctx context.Context, named string) string {
			if store.IsUUID(named) {
				if slug := e.ProjectSlugs.SlugOf(ctx, named); slug != "" {
					return slug
				}
			}
			return e.ProjectDirectory.SlugOf(ctx, named)
		}
	}
	if e.HostClaims != nil && e.HostClaims.Projects == nil {
		e.HostClaims.Projects = e.ProjectDirectory
	}
	if e.Endpoints != nil && e.Endpoints.Projects == nil {
		e.Endpoints.Projects = e.ProjectDirectory
	}
	if e.PublicIngress != nil && e.PublicIngress.Projects == nil {
		e.PublicIngress.Projects = e.ProjectDirectory
	}
	if e.Tips == nil {
		e.Tips = &ReleaseTips{Pool: e.Pool}
	}
	if e.Observer == nil {
		e.Observer = &Observer{Engine: e}
	}
	if e.HoldIssues == nil {
		e.HoldIssues = &HoldIssues{Engine: e}
	}
	if e.AutoResolve == nil {
		e.AutoResolve = &AutoResolver{Engine: e}
	}
	return e
}

func (e *Engine) log() *slog.Logger {
	if e.Log != nil {
		return e.Log
	}
	return slog.Default()
}

// Run starts the single serial deploy worker and background tickers until ctx is cancelled.
func (e *Engine) Run(ctx context.Context) {
	e.started = time.Now()
	e.AutoResolve.holdBack()

	e.ownMu.Lock()
	e.runCtx = ctx
	e.workerActive = true
	e.stopped = ctx.Err() != nil
	e.ownMu.Unlock()
	context.AfterFunc(ctx, func() {
		e.ownMu.Lock()
		e.stopped = true
		e.ownMu.Unlock()
	})

	// Worker goroutine.
	go e.runWorker(ctx)

	// Startup sweeps.
	e.Enqueue(func(wctx context.Context) {
		if e.Driver != nil {
			e.Driver.FinishMoves(wctx) // a deployment of such a service waits for that
		}
		// First, as whatever follows is newer.
		e.settleVerdicts(wctx)
		left := e.sweepInFlight(wctx)
		// Not before: the sweep lists what is QUEUED to deploy it again, so a deployment that a
		// criterion had queued until then would be deployed twice. Nor after the rest, which is slow.
		e.AutoResolve.begin(wctx)
		e.SweepHeldSpecReads(wctx)
		if e.Resources != nil {
			e.Resources.BootRegister(wctx)
		}
		if e.Egress != nil {
			e.Egress.Reconcile(wctx)
		}
		if e.DBDrops != nil {
			e.DBDrops.SweepRetiredDatabases(wctx)
		}
		// After the quick ones, since it waits like the interrupted deployment did.
		e.resume(wctx, left)
		if e.Endpoints != nil {
			e.Endpoints.Reconcile(wctx)
		}
		// Last: what resume deploys again, or fails for good, decides what is still owed. What arrived
		// since the start is queued behind this, so the older releases go first (qits-5570).
		e.OwedReleaseSweep(wctx)
	})

	// Observation ticker.
	if e.ObserveEvery > 0 {
		go func() {
			t := time.NewTicker(e.ObserveEvery)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					if e.obsPending.CompareAndSwap(false, true) {
						e.Enqueue(func(wctx context.Context) {
							defer e.obsPending.Store(false)
							if e.Driver != nil {
								e.Driver.FinishMoves(wctx)
							}
							e.RetrySpecReads(wctx)
							e.RetryRedeploys(wctx)
							e.noteHeldCommits(wctx)
							e.Observer.ObserveOnce(wctx)
							e.RetryRetirements(wctx)
							if e.Egress != nil {
								e.Egress.Reconcile(wctx)
							}
							if e.Endpoints != nil {
								e.Endpoints.Reconcile(wctx)
							}
							if e.PublicIngress != nil {
								e.PublicIngress.CheckRollout(wctx)
							}
							e.settleStatements(wctx)
							if e.Certs != nil {
								e.Certs.RetryRollouts(wctx)
							}
							if e.SplitCheck != nil {
								e.SplitCheck.Observe(wctx, time.Now().UTC())
							}
							// Last: it may wait for one service's update.
							e.AlignBehindResolver(wctx)
						})
					}
				}
			}
		}()
	}

	// Owed release sweep ticker.
	if e.OwedSweepEvery > 0 {
		go func() {
			t := time.NewTicker(e.OwedSweepEvery)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					e.Enqueue(func(wctx context.Context) { e.OwedReleaseSweep(wctx) })
				}
			}
		}()
	}

	// Retired-database sweep ticker.
	if e.DropSweepEvery > 0 && e.DBDrops != nil {
		go func() {
			t := time.NewTicker(e.DropSweepEvery)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					e.Enqueue(func(wctx context.Context) { e.DBDrops.SweepRetiredDatabases(wctx) })
				}
			}
		}()
	}

	if e.CrashCheckEvery > 0 {
		go e.watchCrashes(ctx)
	}

	if e.NodesCheckEvery > 0 && e.hasNodes() {
		go e.watchNodes(ctx)
		go e.runMoves(ctx)
	}

	// Hold issues sweep ticker + nudge loop.
	if e.HoldSweepEvery > 0 {
		go e.HoldIssues.Run(ctx, e.HoldSweepEvery)
	}
}

// Enqueue submits an operation onto the single deploy worker. While the worker is draining
// already-accepted levers ahead of an own-service update, non-lever operations wait in postOwnWork
// instead of jumping ahead of the self-update.
func (e *Engine) Enqueue(fn func(context.Context)) {
	e.enqueueRaw(func(ctx context.Context) {
		if e.drainingForOwn {
			e.postOwnWork = append(e.postOwnWork, fn)
			return
		}
		fn(ctx)
	})
}

func (e *Engine) enqueueRaw(fn func(context.Context)) {
	select {
	case e.workCh <- fn:
	default:
		go func() { e.workCh <- fn }()
	}
}

// ValidateSoftwareReleased validates the HTTP intake payload matching DeploymentIdentifiers.
func ValidateSoftwareReleased(req SoftwareReleasedRequest) (ReleaseInput, error) {
	if req.RunID != nil && strings.TrimSpace(*req.RunID) != "" && !reRunID.MatchString(strings.TrimSpace(*req.RunID)) {
		return ReleaseInput{}, domain.BadRequest("Invalid run id")
	}
	repoID := strings.TrimSpace(req.RepoID)
	if repoID == "" || !reRefID.MatchString(repoID) {
		return ReleaseInput{}, domain.BadRequest("Invalid repository id")
	}
	var projID string
	if req.ProjectID != nil && strings.TrimSpace(*req.ProjectID) != "" {
		projID = strings.TrimSpace(*req.ProjectID)
		if !reRefID.MatchString(projID) {
			return ReleaseInput{}, domain.BadRequest("Invalid project id")
		}
	}
	var repoName string
	if req.RepoName != nil && strings.TrimSpace(*req.RepoName) != "" {
		repoName = strings.TrimSpace(*req.RepoName)
		if !reRefID.MatchString(repoName) {
			return ReleaseInput{}, domain.BadRequest("Invalid repository name")
		}
	}
	version := strings.TrimSpace(req.Version)
	if version == "" || !reVersion.MatchString(version) {
		return ReleaseInput{}, domain.BadRequest("Invalid release version")
	}
	appName := repoID
	if repoName != "" {
		appName = repoName
	}
	if req.Application != nil && strings.TrimSpace(*req.Application) != "" {
		appName = strings.TrimSpace(*req.Application)
	}
	if !reRefID.MatchString(appName) {
		return ReleaseInput{}, domain.BadRequest("Invalid application name")
	}
	hold := req.DeployHold != nil && *req.DeployHold
	var qid *string
	if req.ReleaseRequestQualifiedID != nil {
		if t := strings.TrimSpace(*req.ReleaseRequestQualifiedID); t != "" && len(t) <= 255 {
			qid = &t
		}
	}
	eventID := ""
	if key := strings.TrimSpace(deref(req.IdempotencyKey)); key != "" {
		if utf8.RuneCountInString(key) > maxIdempotencyKey {
			return ReleaseInput{}, domain.BadRequest(fmt.Sprintf("Invalid idempotency key: it is longer than %d characters", maxIdempotencyKey))
		}
		eventID = askPrefix + key
	}
	return ReleaseInput{
		EventID:                   eventID,
		RunID:                     req.RunID,
		Repo:                      peers.RepositoryRef{RepoID: repoID, ProjectID: projID, RepoName: repoName},
		ApplicationName:           appName,
		Version:                   version,
		Priority:                  req.Priority,
		DeployHold:                hold,
		ReleaseRequestQualifiedID: qid,
		Door:                      DoorManual,
	}, nil
}

// HandleSoftwareRelease implements bus.ReleaseReceiver for the durable pd-software-released listener.
func (e *Engine) HandleSoftwareRelease(ctx context.Context, eventID string, p bus.SoftwareReleasePayload) error {
	appName := PackageAppName(p.PackageName)
	if strings.TrimSpace(p.RepoID) == "" || strings.TrimSpace(p.Version) == "" || appName == "" {
		return nil
	}
	claimed, err := e.Tips.Claim(ctx, appName, p.Version)
	if err != nil {
		return err
	}
	if !claimed {
		return nil
	}
	hold := p.DeployHold != nil && *p.DeployHold
	pkg := p.PackageName
	err = e.AnnounceDurably(ctx, ReleaseInput{
		EventID:                   eventID,
		Repo:                      peers.RepositoryRef{RepoID: p.RepoID, ProjectID: deref(p.ProjectID), RepoName: deref(p.RepoName)},
		ApplicationName:           appName,
		Version:                   p.Version,
		PackageName:               &pkg,
		Priority:                  p.Priority,
		DeployHold:                hold,
		ReleaseRequestQualifiedID: p.ReleaseRequestQualifiedID,
		CausationID:               strPtrOrNil(eventID),
		Door:                      DoorReleaseEvent,
	})
	if err != nil {
		e.Tips.Unclaim(appName, p.Version) // the event comes again
	}
	return err
}

// AnnounceDurably records that this process owes a release of the bus, then queues it onto the worker.
func (e *Engine) AnnounceDurably(ctx context.Context, in ReleaseInput) error {
	in, err := e.accept(ctx, in)
	if err != nil {
		return err
	}
	e.queueRelease(in)
	return nil
}

func (e *Engine) queueRelease(in ReleaseInput) {
	e.Enqueue(func(wctx context.Context) {
		e.attempt(wctx, in, func(in ReleaseInput) { e.processRelease(wctx, in) })
	})
}

// accept records that this process owes the release.
func (e *Engine) accept(ctx context.Context, in ReleaseInput) (ReleaseInput, error) {
	now := time.Now().UTC()
	row, err := store.New(e.Pool).UpsertOwedRelease(ctx, store.UpsertOwedReleaseParams{
		ID:                        ids.New().String(),
		CausationID:               in.CausationID,
		EventID:                   in.EventID,
		ApplicationName:           in.ApplicationName,
		Version:                   in.Version,
		PackageName:               in.PackageName,
		RepoID:                    strPtrOrNil(in.Repo.RepoID),
		ProjectID:                 strPtrOrNil(in.Repo.ProjectID),
		RepoName:                  strPtrOrNil(in.Repo.RepoName),
		RunID:                     in.RunID,
		AcceptedBy:                &e.instanceID,
		AcceptedAt:                now,
		Priority:                  in.Priority,
		DeployHold:                in.DeployHold,
		ReleaseRequestQualifiedID: in.ReleaseRequestQualifiedID,
	})
	if err != nil {
		return in, err
	}
	in.OwedID = row.ID
	return in, nil
}

// processRelease deploys what is left to do of a release. When something cannot be done now, it holds
// the release, which is then tried again.
func (e *Engine) processRelease(ctx context.Context, in ReleaseInput) {
	if in.state == nil {
		in.state = &releaseState{}
	}
	waited := e.takeSpecHold(ctx, in)

	tiers, err := e.designatedTiers(ctx)
	if err != nil {
		e.wait(ctx, in, waited, "the environments could not be read: "+err.Error())
		return
	}
	if len(tiers) == 0 && in.OwedID != "" {
		// A new installation before its first environment.
		e.wait(ctx, in, waited, noEnvironment)
		return
	}
	if err := e.readRecorded(ctx, in); err != nil {
		e.wait(ctx, in, waited, "what is on record for it could not be read: "+err.Error())
		return
	}
	if in.OwedID != "" && len(in.state.left("", tiers)) == 0 {
		if variants := in.state.variantsLeft(tiers); len(variants) > 0 {
			e.deployOwedVariants(ctx, in, variants, nil)
		}
		return
	}

	var parsed spec.Spec
	declared := false
	commitSha := ""
	if in.begun != nil {
		parsed, declared, commitSha = in.begun.spec, true, in.begun.commitSha
	} else if e.GitHost != nil {
		blob, err := e.GitHost.ReadBlob(ctx, in.Repo, "refs/tags/"+in.Version, ".config/qits/deployments.yml")
		if err != nil && mayAnswerLater(err) {
			e.waitForMainFile(ctx, in, waited, tiers, err.Error())
			return
		}
		if err != nil {
			e.refuseRelease(ctx, in, waited, in.ApplicationName, tiers, "[deployment spec unreadable: "+err.Error()+"]", true)
			return
		}
		if blob.Found {
			p, pErr := spec.Parse(blob.Content, ".config/qits/deployments.yml of "+in.ApplicationName)
			if pErr != nil {
				e.refuseRelease(ctx, in, waited, in.ApplicationName, tiers, "[deployment spec unreadable: "+pErr.Error()+"]", true)
				return
			}
			parsed = p
			declared = true
			commitSha = blob.CommitSha
		} else {
			parsed = spec.Defaults()
			if in.Door == DoorManual {
				// It deploys without the file, but not when the file cannot be found because the tag is gone.
				sha, err := e.GitHost.Commit(ctx, in.Repo, tagRef(in.Version))
				switch {
				case err != nil && mayAnswerLater(err):
					e.waitForMainFile(ctx, in, waited, tiers, err.Error())
					return
				case err != nil:
					e.refuseRelease(ctx, in, waited, in.ApplicationName, tiers, "[deployment spec unreadable: "+err.Error()+"]", true)
					return
				case sha == "":
					e.refuseRelease(ctx, in, waited, in.ApplicationName, tiers, "[not deployed: the git host has no tag "+in.Version+" of the repository, so the settings of this release are not known. It deletes the tags of older releases. Release the application again]", true)
					return
				}
				commitSha = sha
			}
		}
		if !parsed.Declared && (declared || in.Door == DoorManual) {
			why, err := e.missesDefinition(ctx, in.Repo, in.ApplicationName, "")
			if err != nil && mayAnswerLater(err) {
				e.waitForMainFile(ctx, in, waited, tiers, err.Error())
				return
			}
			if err != nil {
				why = "whether the application had a deployments.yml before could not be read: " + err.Error()
			}
			if why != "" {
				e.refuseRelease(ctx, in, waited, in.ApplicationName, tiers, "[not deployed: "+why+"; nothing was changed]", true)
				return
			}
		}
	} else {
		parsed = spec.Defaults()
	}

	if !declared && in.Door == DoorReleaseEvent {
		e.refuseRelease(ctx, in, waited, in.ApplicationName, tiers, "repository declares no .config/qits/deployments.yml", false)
		return
	}

	appName := hostclaims.ApplicationName(in.ApplicationName, parsed)
	if in.state.replayed && appName != in.ApplicationName {
		// The sweep knows the newer releases by the released name only.
		outdated, err := e.isOutdated(ctx, in, appName)
		if err != nil {
			e.wait(ctx, in, waited, "the newest release could not be read: "+err.Error())
			return
		}
		if outdated {
			if e.settle(ctx, in, "SUPERSEDED", nil) != nil {
				e.wait(ctx, in, waited, "it could not be settled")
			}
			return
		}
	}
	mainTiers, unknown := e.skipRetired(ctx, in, appName, "", parsed, commitSha, tiers)
	if unknown != "" {
		e.wait(ctx, in, waited, unknown)
		return
	}
	variants := e.readVariants(ctx, in, appName, parsed, parsed.Variants)
	if e.holdForVariants(ctx, in, appName, tiers, variants, waited) {
		return
	}
	if len(tiers) == 0 {
		e.log().Warn("a release is not deployed", "application", appName, "version", in.Version, "why", noEnvironment)
		return
	}
	if len(in.state.left("", mainTiers)) > 0 && !e.deployMain(ctx, in, waited, appName, mainTiers, parsed, commitSha) {
		return
	}
	e.deployVariants(ctx, in, appName, tiers, variants, nil)
}

// deployMain deploys the main application of a release, and reports whether its variants come next.
func (e *Engine) deployMain(ctx context.Context, in ReleaseInput, waited *specRetry, appName string, tiers []store.PdEnvironment, parsed spec.Spec, commitSha string) bool {
	if e.Egress != nil {
		e.Egress.Record(ctx, in.Repo, appName, in.Version, "")
	}
	envIDs := make([]string, len(tiers))
	for i, t := range tiers {
		envIDs[i] = t.ID
	}
	// The release's repository is the identity the file cannot choose
	// (qits-3259). A variant is checked later, where its main application is known.
	if err := e.checkRepositoryBinding(ctx, appName, "", parsed, in.Repo, ".config/qits/deployments.yml of "+appName); err != nil {
		if stopping(ctx) {
			return false // the owed release stays, and the next process asks again
		}
		if !e.refuseInTiers(ctx, in, appName, tiers, parsed, commitSha, "", "["+err.Error()+"]") {
			e.wait(ctx, in, waited, requestNotStored)
			return false
		}
		return true
	}

	// Only now: the release is known to be of the application's own repository.
	e.recordEndpoints(ctx, in.Repo, appName, in.Version, commitSha, "", parsed)

	// Register in service catalog and link to entry tiers.
	if e.Topology != nil {
		hp := resolveHealthPath(appName, parsed)
		_, _, _ = e.Topology.UpsertService(ctx, appName, topology.UpsertServiceRequest{
			AvailableOnEnv: &parsed.AvailableOnEnv,
			HealthPath:     &hp,
			EnvironmentIds: envIDs,
		})
	}

	for _, tier := range tiers {
		if !e.deployInTier(ctx, in, appName, tier, parsed, commitSha, "") {
			e.wait(ctx, in, waited, requestNotStored)
			return false
		}
	}
	return true
}

const requestNotStored = "its deployment request could not be stored"

// recordEndpoints reads the endpoints.yml of a release beside its deployments.yml, which is s, at the
// release's commit where that is known.
func (e *Engine) recordEndpoints(ctx context.Context, repo peers.RepositoryRef, appName, version, commitSha, variant string, s spec.Spec) {
	if e.Endpoints != nil {
		e.Endpoints.Record(ctx, endpoints.Release{Repo: repo, Application: appName, Version: version, Commit: commitSha, Variant: variant, Publishes: s.Publishes})
	}
}

// queueForTier records the request of a release, and its deployment unless the release asked to be
// held. With refused its deployment is recorded as failed for that reason. One that an earlier try
// stored is not stored again.
func (e *Engine) queueForTier(ctx context.Context, in ReleaseInput, appName string, tier store.PdEnvironment, s spec.Spec, commitSha, variant, refused string) (string, bool, error) {
	o := in.state.opened(place{variant, tier.ID})
	if o.stored && refused == "" {
		return o.deploymentID, o.queued, nil
	}
	now := time.Now().UTC()
	storedProject := e.ProjectDirectory.StoredForm(ctx, in.Repo.ProjectID)
	depID := o.deploymentID
	queued := false
	status := "QUEUED"
	var detail *string
	var finishedAt *time.Time
	if refused != "" {
		// Never QUEUED: a restart would deploy it.
		status, detail, finishedAt = "FAILED", &refused, &now
	}
	holdWhy := in.state.holds[place{variant, tier.ID}]
	hold := in.DeployHold || holdWhy != "" && refused == ""

	verdict := newVerdict(depID, in.CausationID, now, domain.DeploymentFailedEvent{
		ApplicationName: appName,
		CommitSha:       strPtrOrNil(commitSha),
		DeploymentID:    &depID,
		Detail:          detail,
		EnvironmentID:   &tier.ID,
		EnvironmentName: &tier.Name,
		FinishedAt:      now,
		RunID:           in.RunID,
		Status:          status,
		Variant:         strPtrOrNil(variant),
		Version:         in.Version,
	})
	err := domain.InTx(ctx, e.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		queued = false
		fail := store.UpdateDeploymentStatusParams{ID: depID, Status: status, Detail: detail, FinishedAt: finishedAt}
		if o.tried {
			earlier, err := q.GetDeploymentRequestByID(ctx, o.requestID)
			if err == nil {
				if queued = deref(earlier.DeploymentID) == depID; queued && refused != "" {
					cur, err := q.GetDeploymentByID(ctx, depID)
					if err != nil || cur.Status == status {
						return err // refused by the earlier try, whose answer was lost
					}
					if err := q.UpdateDeploymentStatus(ctx, fail); err != nil {
						return err
					}
					return verdict.record(ctx, q)
				}
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		o.tried = true
		gate := "MET"
		var gateDetail *string
		var settledAt *time.Time
		pendingHold := false

		if hold {
			if approved, err := q.FindApprovedDeploymentRequest(ctx, store.FindApprovedDeploymentRequestParams{
				ApplicationName: appName,
				EnvironmentID:   &tier.ID,
				Version:         in.Version,
			}); err == nil {
				by := "an operator"
				if approved.ApprovedBy != nil && *approved.ApprovedBy != "" {
					by = *approved.ApprovedBy
				}
				d := fmt.Sprintf("approved by %s on the earlier request %s", by, approved.ID)
				gateDetail = &d
				settledAt = &now
			} else {
				gate = "UNMET"
				d := "held for manual deployment"
				switch {
				case holdWhy != "":
					d = holdWhy
				case in.ReleaseRequestQualifiedID != nil:
					d = "held for manual deployment on " + *in.ReleaseRequestQualifiedID
				}
				gateDetail = &d
				pendingHold = true
			}
		} else {
			settledAt = &now
		}

		var depIDPtr *string
		if !pendingHold && gate == "MET" {
			depIDPtr = &depID
			queued = true
			routesStr := strings.Join(s.Routes, ",")
			port := int32(s.UpstreamPort)
			if port <= 0 {
				port = domain.DefaultUpstreamPort
			}
			var navStr *string
			if len(s.Navigation) > 0 {
				parts := make([]string, len(s.Navigation))
				for i, n := range s.Navigation {
					p := fmt.Sprintf("%s.%s:%d", n.Slot, n.Label, n.Position)
					if n.Subpath != "" {
						p += "=" + n.Subpath
					}
					parts[i] = p
				}
				joined := strings.Join(parts, ",")
				navStr = &joined
			}
			if o.waited {
				if err := q.UpdateDeploymentStatus(ctx, fail); err != nil {
					return err
				}
			} else if _, err := q.InsertDeployment(ctx, store.InsertDeploymentParams{
				ID:                  depID,
				ApplicationName:     appName,
				EnvironmentID:       &tier.ID,
				CommitSha:           strPtrOrNil(commitSha),
				RunID:               in.RunID,
				Status:              status,
				Detail:              detail,
				CreatedAt:           now,
				FinishedAt:          finishedAt,
				CausationID:         in.CausationID,
				OwedID:              in.askID(),
				Routes:              strPtrOrNil(routesStr),
				UpstreamPort:        &port,
				BrowserHost:         strPtrOrNil(browserHostOf(appName, s)),
				NavigationEntries:   navStr,
				ApiDocs:             strPtrOrNil(s.ApiDocs),
				Version:             &in.Version,
				Interrupted:         false,
				RollbackFloor:       strPtrOrNil(s.RollbackFloor),
				RollbackFloorReason: strPtrOrNil(s.RollbackFloorReason),
			}); err != nil {
				return err
			}
			if refused == "" {
				if err := storeSpec(ctx, q, depID, s, commitSha); err != nil {
					return err
				}
			}
		}

		var declVariants *string
		if variant == "" && len(s.Variants) > 0 {
			dv := strings.Join(s.Variants, ",")
			declVariants = &dv
		}
		_, err := q.InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
			ID:                        o.requestID,
			CausationID:               in.CausationID,
			OwedID:                    in.askID(),
			ApplicationName:           appName,
			Version:                   in.Version,
			EnvironmentID:             &tier.ID,
			PackageName:               in.PackageName,
			RepoID:                    strPtrOrNil(in.Repo.RepoID),
			ProjectID:                 strPtrOrNil(storedProject),
			QualityGate:               gate,
			GateDetail:                gateDetail,
			DeploymentID:              depIDPtr,
			CreatedAt:                 now,
			GateSettledAt:             settledAt,
			Priority:                  in.Priority,
			Variant:                   strPtrOrNil(variant),
			DeployHold:                hold,
			ReleaseRequestQualifiedID: in.ReleaseRequestQualifiedID,
			DeclaredVariants:          declVariants,
			RepoName:                  strPtrOrNil(in.Repo.RepoName),
			CommitSha:                 strPtrOrNil(commitSha),
		})
		if err != nil || refused == "" {
			return err
		}
		return verdict.record(ctx, q)
	})
	if err != nil {
		e.unstored(in, appName, err)
		return "", false, err
	}
	o.stored, o.queued = true, queued
	e.dropOldSpecs(ctx)

	if hold || queued {
		e.HoldIssues.Nudge()
	}
	return depID, queued, nil
}

// causedBy is ctx for the events of a row whose causation_id is cause, so each names the event that
// caused it as its parent. A row without one is a rootless deployment. The deploy worker's own
// context names no cause.
func causedBy(ctx context.Context, cause *string) context.Context {
	return httpx.WithCausation(ctx, deref(cause))
}

// executeDeployment deploys one row. An own-service deployment is deferred behind queued work when
// Run's worker loop is active (own_update.go). While Swarm watches the new version it returns, and
// the row is settled later on the worker (watch.go). projectNamed is the project its release names,
// by id or slug. It reports whether the deployment began, now or before; else the tables did not
// answer, nothing was changed, and the row is still QUEUED.
func (e *Engine) executeDeployment(ctx context.Context, depID, appName string, tier store.PdEnvironment, projectNamed, repoID string, s spec.Spec, version, commitSha, variant string) (began bool) {
	serviceName := domain.WireAlias(tier.Name, appName)
	if own, _ := e.isOwnService(ctx, serviceName); own {
		if e.isWorkerRunning() {
			e.deferOwnDeployment(func(wctx context.Context) {
				if !e.executeDeploymentNow(wctx, depID, appName, tier, projectNamed, repoID, s, version, commitSha, variant) && !stopping(wctx) {
					e.holdRedeploy(redeployJob{
						depID: depID, appName: appName, version: version, commit: commitSha,
						tier: tier, firstAt: time.Now().UTC(), replacesUnknown: true,
					})
				}
			})
			return true
		}
		e.ownMu.Lock()
		e.ownDraining = true
		e.ownMu.Unlock()
		defer func() {
			e.ownMu.Lock()
			if !e.isStoppingLocked() {
				e.ownDraining = false
			}
			e.ownMu.Unlock()
		}()
	}
	return e.executeDeploymentNow(ctx, depID, appName, tier, projectNamed, repoID, s, version, commitSha, variant)
}

func (e *Engine) executeDeploymentNow(ctx context.Context, depID, appName string, tier store.PdEnvironment, projectNamed, repoID string, s spec.Spec, version, commitSha, variant string) (began bool) {
	e.makeWay(ctx, appName, tier, projectNamed, version, s)
	q := store.New(e.Pool)
	row, err := q.GetDeploymentByID(ctx, depID)
	if err != nil {
		return false
	}
	if row.Status != "QUEUED" {
		return true
	}
	if e.waitsForMove(ctx, row, tier, appName, renamedPredecessorOf(appName, s)) {
		return true
	}
	if waits, err := e.waitsForSwap(ctx, row, tier); waits || err != nil {
		return waits
	}
	if err := q.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
		ID: depID, Status: "STARTING",
	}); err != nil {
		return false
	}
	began = true

	if len(s.ImageDefaults) > 0 {
		e.log().Warn("image_defaults is retired and ignored (qits-4310): remove it from deployments.yml", "application", appName, "version", version)
	}

	serviceName := domain.WireAlias(tier.Name, appName)
	// failWith settles the row with everything known of the failure and publishes eventDetail,
	// which leaves the log tails out. It does neither once this process is being stopped.
	// It ends with what is to say of the declared endpoints, which fails nothing itself: a port that
	// another service has is why swarm cannot start the task.
	endpointsReport := ""
	decided := false                       // nodes-control has said that this version failed
	var certificate *swarm.ResourceBinding // the one that this try got
	failWith := func(status, detail, eventDetail string) {
		detail, eventDetail = joinLines(detail, endpointsReport), joinLines(eventDetail, endpointsReport)
		e.recordFailure(ctx, failedDeployment{row: row, tierName: tier.Name, variant: variant, status: status, detail: detail, event: eventDetail, decided: decided, cert: certificate})
	}
	fail := func(status, detail string) { failWith(status, detail, detail) }

	// Every platform address is https://<host>.qits.<domain>: without a dotted domain the deploy
	// refuses, naming QITS_DOMAIN, before anything is provisioned or pulled (qits-4310), rather
	// than pull from `registry.qits./…` or hand out `https://idp.qits./idp`.
	registryHost, err := domain.RegistryHost(e.PlatformDomain)
	if err != nil {
		fail("FAILED", "["+err.Error()+"]")
		return
	}

	// What no image, certificate or runtime answer can make right, for a release, an approval and a
	// redeploy alike.
	if e.Certs != nil {
		if err := spec.CheckTLS(s, appName, e.Certs.CertificatesApp, appName+"@"+version); err != nil {
			fail("FAILED", "["+err.Error()+"]")
			return
		}
	}
	if err := spec.CheckPublishes(s.Publishes); err != nil {
		fail("FAILED", "["+err.Error()+"]")
		return
	}

	// The project's names are what the service serves, so without it nothing is deployed (qits-4991).
	project, err := e.projectOf(ctx, projectNamed, appName, tier.ID)
	if err != nil {
		fail("FAILED", "["+err.Error()+"; nothing was changed]")
		return
	}

	if err := e.NodesControl.Keep(serviceName, project, tier.Name, browserHostOf(appName, s), e.PlatformDomain); err != nil {
		// It may have been requested before the project changed: then its result is the verdict.
		requested, known := false, true
		if row.ContainerName != nil && e.Driver != nil && e.Driver.HomeOf(serviceName).State == homes.Nodes {
			requested, known = e.Driver.RequestedAtNodes(ctx, serviceName, depID)
		}
		if !known && e.waitForNodes(ctx, row, tier, "it did not answer whether it has a request of this deployment") {
			return
		}
		if !requested {
			fail("FAILED", "[not deployed: "+err.Error()+"; then deploy it again. Nothing was changed]")
			return
		}
	}

	if err := e.checkPublicIngress(ctx, row, tier, project, s); err != nil {
		fail("FAILED", "["+err.Error()+"; nothing was changed]")
		return
	}

	// When public-ingress is actively hosted on a standalone public-endpoint machine (qits-5995),
	// deployments, redeploys and rollbacks push the signed binary, certificate and trust anchors
	// over port 8443 instead of creating a Swarm service on a mesh node.
	var activePublicEndpoint *nodescontrol.Node
	if s.PublicIngress && e.PublicIngress != nil {
		node, ok, err := e.PublicIngress.ActivePublicEndpoint(ctx)
		if err != nil {
			if e.waitForNeed(ctx, row, tier, err) {
				return
			}
			fail("FAILED", "[could not check active public-endpoint: "+err.Error()+"; nothing was changed]")
			return
		}
		if ok {
			activePublicEndpoint = &node
		}
	}

	// The rename cutover (qits-4310): everything that can refuse a rename is asked first, while
	// nothing has been transferred, provisioned, pulled or stopped.
	predecessor := renamedPredecessorOf(appName, s)
	var rename *renameCutover
	if predecessor != "" {
		swap, superseded, busy, err := e.swapAhead(ctx, row, tier.ID, predecessor)
		if err != nil {
			if !e.waitForTables(ctx, row, tier, err) {
				fail("FAILED", "[whether a rename of "+predecessor+" is under way could not be read: "+err.Error()+"]")
			}
			return
		}
		if superseded != nil {
			e.supersede(ctx, row, "[superseded: the later deployment "+superseded.ID+" ("+tagOfRow(*superseded)+") goes on with the rename of "+predecessor+"]")
			return
		}
		if busy != "" {
			if !e.waitHowever(ctx, row, tier, true, waitingFor+"another rename: "+busy+"]") {
				fail("FAILED", "["+busy+"]")
			}
			return
		}
		if rename, err = e.renameOf(ctx, depID, appName, tier, predecessor, swap); err != nil {
			if swap != nil && e.waitForTables(ctx, row, tier, err) {
				return
			}
			fail("FAILED", "[could not read the predecessor "+predecessor+": "+err.Error()+"]")
			return
		}
		// Renaming the deployer is refused, to it and from it: a cutover retires the predecessor's
		// service, and this process cannot be the successor whose gate decides it.
		predecessorService := domain.WireAlias(tier.Name, predecessor)
		if rename != nil {
			predecessorService = rename.service
		}
		for _, side := range []struct{ service, refusal string }{
			{serviceName, selfRenameRefusal(appName, predecessor)},
			{predecessorService, deployerRenamedRefusal(appName, predecessor)},
		} {
			own, err := e.isOwnService(ctx, side.service)
			if err != nil && swapping(rename) && e.waitForNodes(ctx, row, tier, err.Error()) {
				return
			}
			if err != nil {
				fail("FAILED", "["+side.service+" may be this deployer's own service, which a rename would remove, so nothing was changed: "+err.Error()+"]")
				return
			}
			if own {
				fail("FAILED", side.refusal)
				return
			}
		}
	}

	deploying := endpoints.Deploying{EnvironmentID: tier.ID, Application: appName, Version: version, Project: project.Slug, Publishes: s.Publishes}
	if rename != nil {
		deploying.Predecessor = predecessor
	}
	// Every path to a deployment comes by here, and nothing has been changed yet.
	report, blocked := e.declareEndpoints(ctx, deploying)
	if blocked != "" {
		fail("FAILED", "[not deployed: "+blocked+"; nothing was changed]")
		return
	}
	endpointsReport = report

	var resolved []resources.Resolved
	if len(s.Resources) > 0 && e.Resources != nil {
		var err error
		if resolved, err = resources.Resolve(appName, tier.Name, s.Resources); err != nil {
			fail("FAILED", "[resource error: "+err.Error()+"]")
			return
		}
	}
	// Every Postgres claim of the predecessor must be declared under the same name and resolve
	// to the same database: a rename keeps every database name, and there are no moves.
	if predecessor != "" && e.Resources != nil {
		if err := e.Resources.RefuseAbandonedPredecessorClaims(ctx, appName, tier.Name, predecessor, resolved, rename != nil); err != nil {
			fail("FAILED", "["+err.Error()+"]")
			return
		}
	}
	// Resolve the catalog component when private volumes are declared so they land under
	// /srv/<project>/<component>/<name> by default.
	component := ""
	cutoverStorage := cutoverStorageRequested(ctx)
	if hasPrivateVolumes(s.Volumes) {
		component = e.resolveComponent(ctx, project.Slug, repoID, e.repoNameOfDeployment(ctx, depID))
		if component == "" && e.Driver != nil {
			storage, _ := e.Driver.StorageOf(ctx)(serviceName)
			if cutoverStorage || storage != "docker-volume" {
				fail("FAILED", "[not deployed: "+appName+" declares private volumes, but its repository has no catalog component; nothing was changed]")
				return
			}
		}
	}

	// Volumes under a rename are resolved here, once: a private volume mounts the predecessor's
	// only while the application's own does not exist and the predecessor's does, and a host that
	// cannot answer fails the row rather than guess onto the wrong data.
	var volumeSources map[string]string
	var pinnedVolumes []string
	if predecessor != "" && e.Driver != nil && len(s.Volumes) > 0 {
		var err error
		volumeSources, pinnedVolumes, err = e.Driver.ResolvePrivateVolumes(ctx, swarm.ServiceSpec{
			ServiceName: serviceName, ApplicationName: appName, ProjectSlug: project.Slug, Component: component, RenamedFrom: predecessor, Volumes: s.Volumes,
		})
		if err != nil {
			e.log().Warn("could not resolve the volumes of a renamed application", "application", appName, "error", err)
			if swapping(rename) && e.waitForNodes(ctx, row, tier, err.Error()) {
				return
			}
			fail("FAILED", "["+err.Error()+"]")
			return
		}
	}
	if rename != nil && e.Driver != nil && rename.service != serviceName {
		if err := e.Driver.RefuseDroppedPredecessorMounts(ctx, swarm.ServiceSpec{
			ApplicationName:      appName,
			ProjectSlug:          project.Slug,
			Component:            component,
			RenamedFrom:          predecessor,
			Volumes:              s.Volumes,
			Binds:                s.Binds,
			RetiredMounts:        s.RetiredMounts,
			PrivateVolumeSources: volumeSources,
		}, rename.service); err != nil {
			if swapping(rename) && errors.Is(err, swarm.ErrNotKnown) && e.waitForNodes(ctx, row, tier, err.Error()) {
				return
			}
			fail("FAILED", "["+err.Error()+"]")
			return
		}
	}
	// A rename's first deployment takes the predecessor's settings, in the claim transfer's
	// transaction. A successor deployed before has been configured since, so it takes none.
	var settingsCopy func(pgx.Tx) error
	if rename != nil && rename.firstDeploy {
		settingsCopy = func(tx pgx.Tx) error {
			copied, err := settings.CopyForRename(ctx, store.New(tx), predecessor, appName, tier.Name)
			if err == nil && len(copied) > 0 {
				e.log().Info(fmt.Sprintf("Copied %d setting(s) from %s to %s (%s) for a rename: %v", len(copied), predecessor, appName, tier.Name, copied))
			}
			return err
		}
	}

	// 1. Provision declared resources.
	var resBindings []swarm.ResourceBinding
	if len(resolved) > 0 {
		var err error
		resBindings, err = e.Resources.EnsureAll(ctx, appName, tier.Name, s.RenamedFrom, resolved, nil, settingsCopy)
		if err != nil {
			if e.waitForNeed(ctx, row, tier, err) {
				return
			}
			fail("FAILED", "[resource provisioning failed: "+err.Error()+"]")
			return
		}
	} else if settingsCopy != nil {
		if err := domain.InTx(ctx, e.Pool, settingsCopy); err != nil {
			fail("FAILED", "[could not copy the settings of "+predecessor+": "+err.Error()+"]")
			return
		}
	}

	// 2. Ask for the image (with stop-first digest pinning).
	imgName := s.Image
	if imgName == "" {
		imgName = appName
	}
	imageRef := fmt.Sprintf("%s/%s/%s:%s", registryHost, e.ImageRepository, imgName, version)
	if e.Driver != nil && activePublicEndpoint == nil {
		pr := e.pullWithRetries(ctx, serviceName, imageRef, !waits(row))
		switch pr.Status {
		case swarm.PullImageMissing:
			fail("IMAGE_MISSING", "["+pr.Detail+"]")
			return
		case swarm.PullAuthRefused, swarm.PullError:
			// What the registry itself needs cannot wait for it. nodes-control then takes the image that the node has,
			// and without one it fails the version and changes nothing.
			needed := e.neededFor(appName, tier, project, s)
			if needed == "" || e.Driver.ReplacesCopy(ctx, serviceName) {
				if pr.Unreached && e.waitForNeed(ctx, row, tier, domain.NotReached(errors.New(pr.Detail))) {
					return
				}
				fail("FAILED", "[the image is not to be had: "+pr.Detail+"]")
				return
			}
			e.log().Warn("the registry did not confirm an image; the deployment goes on, since others need the service", "application", appName, "for", needed, "image", imageRef, "detail", pr.Detail)
		case swarm.PullOK:
			if s.UpdateOrder == spec.UpdateOrderStopFirst {
				imageRef = swarm.WithDigest(imageRef, pr.Digest)
			}
		}
	}

	// 3. Host claims check.
	host := browserHostOf(appName, s)
	var hosts []string
	if host != "" {
		hosts = []string{host}
	}
	if e.HostClaims != nil {
		if clash := e.HostClaims.Clash(ctx, hostclaims.Deploying{
			Service:         serviceName,
			EnvironmentID:   tier.ID,
			ApplicationName: appName,
			Project:         project.Slug,
			Exposure:        s.Exposure,
			Hosts:           hosts,
			Ingress:         s.Ingress,
			PublicName:      s.PublicName,
			TakesHostFrom:   s.TakesHostFrom,
			RenamedFrom:     s.RenamedFrom,
		}); clash != "" {
			fail("FAILED", clash)
			return
		}
	}

	// 4. Settings, names and claims, then the TLS certificate fetch.
	svcSpec := e.specToDeploy(ctx, appName, tier, project, s, variant, commitSha, repoID)
	if component != "" {
		svcSpec.Component = component
	}
	svcSpec.CutoverStorage = cutoverStorage
	if err := e.handPublicEndpoints(ctx, &svcSpec, tier, project, version); err != nil {
		fail("FAILED", "[the public endpoints could not be read: "+err.Error()+"; nothing was changed]")
		return
	}
	statement, err := e.statementOf(ctx, tier, deploying)
	if err != nil {
		fail("FAILED", "[what the service may publish could not be read: "+err.Error()+"; nothing was changed]")
		return
	}
	if e.Certs != nil && s.TLS != spec.TLSNone && activePublicEndpoint == nil {
		var certBind *swarm.ResourceBinding
		var serial string
		if swapping(rename) {
			certBind, serial, err = e.Certs.ForRename(ctx, appName, predecessor, serviceName, s.TLS, svcSpec.Access.ServedHosts)
		} else {
			certBind, serial, err = e.Certs.ForDeploy(ctx, appName, serviceName, s.TLS, svcSpec.Access.ServedHosts)
		}
		if err == nil && s.PublicIngress {
			err = e.Certs.KeepTrusted(ctx, tier.ID, appName, serviceName, certBind)
		}
		if err != nil && (s.PublicIngress && e.waitForCertificate(ctx, row, tier, err) || e.waitForNeed(ctx, row, tier, err)) {
			return
		}
		if err != nil {
			fail("FAILED", err.Error())
			return
		}
		if certBind != nil {
			resBindings, certificate = append(resBindings, *certBind), certBind
			svcSpec.CertificateTemporary = s.PublicIngress && certBind.Temporary
		}
		svcSpec.CertificateSerial = serial
	}
	// Read before the update rewrites the label: a deployment that leaves tls: own drops its own
	// certificate once it is live (qits-3417).
	replacesOwn := e.Certs != nil && s.TLS != spec.TLSOwn && e.Certs.HoldsOwn(ctx, serviceName)

	svcSpec.DeploymentID = depID
	svcSpec.ImageRef = imageRef
	svcSpec.TakesOverPredecessor = rename != nil && rename.live
	svcSpec.PrivateVolumeSources = volumeSources
	svcSpec.Routing = routingOf(appName, s)
	svcSpec.Resources = resBindings
	// Every declared resource was provisioned and the certificate fetched, so a resource key the
	// service still carries beyond these is a leftover the update removes (qits-5000).
	svcSpec.ResourcesComplete = e.Resources != nil || len(s.Resources) == 0

	keptDetail, settled := "", false
	containerNameRecorded := false
	var watching *watch
	var failed func(swarm.ConvergeResult)
	if activePublicEndpoint != nil {
		if _, _, err := e.PublicIngress.SyncPublicEndpoint(ctx, *activePublicEndpoint, version); err != nil {
			if e.waitForNeed(ctx, row, tier, err) {
				return
			}
			fail("FAILED", "[public-endpoint "+activePublicEndpoint.Name+" update failed: "+err.Error()+"]")
			return
		}
		containerNameRecorded = q.UpdateDeploymentContainerName(ctx, store.UpdateDeploymentContainerNameParams{
			ID: depID, ContainerName: &serviceName,
		}) == nil
	} else if e.Driver != nil {
		// Again: another service may have got a port meanwhile.
		if _, blocked := e.declareEndpoints(ctx, deploying); blocked != "" {
			fail("FAILED", "[not deployed: "+blocked+"; no service was changed]")
			return
		}
		// The new process asks for its credential as soon as it starts.
		if err := e.state(ctx, appName, statement); err != nil {
			if e.waitForNeed(ctx, row, tier, err) {
				return
			}
			fail("FAILED", "[what the service may publish could not be stated at qits-idp: "+err.Error()+"; nothing was changed]")
			return
		}
		// A failed one states the running release alone again. One that is left to the next process keeps
		// what both may publish, and so does one that Swarm still watches.
		defer func() {
			if watching == nil && !settled && statement.clientID != "" {
				e.settleStatements(ctx)
			}
		}()
		if err := e.stateProject(ctx, tier, appName, depID, project.Slug); err != nil {
			fail("FAILED", "["+err.Error()+"; no service was changed]")
			return
		}
		containerNameRecorded = q.UpdateDeploymentContainerName(ctx, store.UpdateDeploymentContainerNameParams{
			ID: depID, ContainerName: &serviceName,
		}) == nil
		// A live predecessor the successor cannot start beside is stopped first: the successor is
		// stop-first, publishes a host port, or mounts the predecessor's private volume.
		// So is one that was stopped before.
		stopOld := rename != nil && rename.live && rename.service != serviceName &&
			(rename.swap != nil || s.UpdateOrder == spec.UpdateOrderStopFirst || len(pinnedVolumes) > 0 || len(s.Publishes) > 0)
		if stopOld {
			unsaid, unstored := e.openSwap(ctx, row, tier, rename, serviceName)
			if unsaid != nil && e.waitForNodes(ctx, row, tier, unsaid.Error()) || unstored != nil && e.waitForTables(ctx, row, tier, unstored) {
				settled = true
				return
			}
			if err := errors.Join(unsaid, unstored); err != nil {
				fail("FAILED", "[the predecessor "+rename.service+" was not stopped, since the rename could not be recorded: "+err.Error()+"]")
				return
			}
			if err := e.stopPredecessor(ctx, appName, serviceName, tier, s, rename, pinnedVolumes); err != nil {
				if stopping(ctx) {
					fail("FAILED", err.Error()) // leaves the row to the next process
					return
				}
				if swarm.Undecided(err) && e.waitForNodes(ctx, row, tier, err.Error()) {
					settled = true
					return
				}
				fail("FAILED", "[the predecessor "+rename.service+" was not removed, so its successor was not made: "+err.Error()+"]")
				return
			}
		}
		timeout := e.convergeTimeout(s)
		// What a failed resolver is put back to is read now, while names still resolve.
		var restore resolverRestore
		if e.Driver.IsResolver(appName) {
			restore = e.planResolverRestore(ctx, tier, appName, depID, &s)
		}
		// settle fails the row; a restore's sentence precedes the failure's own detail.
		settle := func(status, restored string, conv swarm.ConvergeResult) {
			if restored != "" {
				restored += "\n"
			}
			failWith(status, restored+failureText(conv.Detail), restored+failureText(conv.Event))
		}
		// restoreResolver settles the row once the resolver is put back, or that could not be done. While nodes-control
		// does not say, the row stays STARTING, for a later try or the next process.
		restoreResolver := func(conv swarm.ConvergeResult) {
			later := false
			try := func(tctx context.Context) bool {
				restored, known := e.rollBackResolver(tctx, tier, svcSpec, restore, version)
				if !known {
					return stopping(tctx)
				}
				settle("FAILED", restored, conv)
				if later && statement.clientID != "" {
					e.settleStatements(tctx)
				}
				return true
			}
			if !try(ctx) {
				later, settled = true, true // settled as far as this try goes: what both versions may publish stays
				e.deferSettlement(depID, tier.ID, appName, try)
			}
		}
		outcome, err := e.Driver.Apply(ctx, svcSpec)
		if err != nil {
			refused := "apply failed: " + err.Error()
			conv := swarm.ConvergeResult{Detail: refused, Event: refused}
			if stopping(ctx) {
				settle("FAILED", "", conv) // leaves the row to the next process
				return
			}
			if (errors.Is(err, swarm.ErrNotKnown) || stopOld && swarm.Undecided(err)) && e.waitForNodes(ctx, row, tier, err.Error()) {
				settled = true // as far as this try goes: what both versions may publish stays
				return
			}
			if !stopOld && e.Driver.IsResolver(appName) && e.Driver.ServiceGone(ctx, serviceName) {
				// A recreate that removed the resolver and could not create it again.
				restoreResolver(conv)
				return
			}
			settle("FAILED", "", conv)
			return
		}
		failed = func(conv swarm.ConvergeResult) {
			if stopping(ctx) {
				settle("FAILED", "", conv) // leaves the row to the next process
				return
			}
			if conv.Status == swarm.ConvergeUnknown && e.waitForNodes(ctx, row, tier, conv.Event) {
				settled = true
				return
			}
			decided = conv.Status != swarm.ConvergeUnknown
			if stopOld {
				settle("FAILED", "", conv) // which puts the predecessor back
				return
			}
			if conv.Status == swarm.ConvergeRolledBack {
				settle("ROLLED_BACK", "", conv)
				return
			}
			if e.Driver.IsResolver(appName) {
				restoreResolver(conv)
				return
			}
			settle("FAILED", "", conv)
		}
		beside := rename == nil && e.neededFor(appName, tier, project, s) == "" && e.keepsHost(ctx, appName, tier.ID, depID, host, project)
		var conv swarm.ConvergeResult
		if outcome == swarm.ApplyHandedOff {
			// Self-deployment: the row stays STARTING for the successor's SweepInFlight, unless the task is kept.
			row.ContainerName = &serviceName
			if conv.Kept = e.awaitReplacement(ctx, row); !conv.Kept {
				return
			}
		} else if conv, watching = e.converge(ctx, svcSpec, timeout, beside); watching == nil && conv.Status != swarm.ConvergeHealthy {
			failed(conv)
			return
		}
		if conv.Kept {
			keptDetail = nodesKeepDetail
		}
	} else {
		containerNameRecorded = q.UpdateDeploymentContainerName(ctx, store.UpdateDeploymentContainerNameParams{
			ID: depID, ContainerName: &serviceName,
		}) == nil
	}

	// 6. Cutover to ACTIVE!
	cutOver := func() {
		fin := settlingTime()
		var verdicts []pendingVerdict
		if s.RenamedFrom != "" {
			verdicts = append(verdicts, newVerdict(depID, row.CausationID, fin, replacedEvent(depID, s.RenamedFrom, tier, string(s.Exposure), fin)))
		}
		live := newVerdict(depID, row.CausationID, fin, activeEvent(depID, appName, tier, s, version, commitSha, variant, serviceName, row.RunID, fin))
		live.cleanup = &cleanup{
			LeavesOwnCert: s.TLS != spec.TLSOwn, ReplacesOwnCert: replacesOwn, RetireIdpClient: !declaresIdpClient(resolved),
			Predecessor: predecessor, Renamed: rename != nil, Endpoints: true, RetiredSettings: append([]string{}, s.RetiredSettings...),
		}
		verdicts = append(verdicts, live)
		again := false
		try := func(tctx context.Context) bool {
			if stopping(tctx) {
				return true
			}
			wctx, written := outlivingStop(tctx)
			activated, tooEarly := false, false
			err := domain.InTx(wctx, e.Pool, func(tx pgx.Tx) error {
				activated, tooEarly = false, false
				tq := store.New(tx)
				cur, err := tq.GetDeploymentByID(wctx, depID)
				if errors.Is(err, pgx.ErrNoRows) {
					return nil
				}
				if err != nil {
					return err
				}
				if cur.Status != "STARTING" {
					return nil // perhaps by an earlier try whose answer was lost (qits-5682)
				}
				// The verdict on a newer deployment that is under way comes first.
				if again {
					if tooEarly, err = newerStartingForPlace(wctx, tq, cur); err != nil || tooEarly {
						return err
					}
				}
				if err := tq.DropRenameSwap(wctx, depID); err != nil {
					return err
				}
				if newer, err := newerSettledForPlace(wctx, tq, cur); err != nil {
					return err
				} else if newer != nil {
					detail := supersededByDetail(*newer)
					return tq.UpdateDeploymentStatus(wctx, store.UpdateDeploymentStatusParams{
						ID: depID, Status: "SUPERSEDED", Detail: &detail, FinishedAt: &fin,
					})
				}
				if !containerNameRecorded {
					if err := tq.UpdateDeploymentContainerName(wctx, store.UpdateDeploymentContainerNameParams{
						ID: depID, ContainerName: &serviceName,
					}); err != nil {
						return err
					}
				}
				if err := tq.DecommissionActiveDeploymentsForPlace(wctx, store.DecommissionActiveDeploymentsForPlaceParams{
					ApplicationName: appName,
					EnvironmentID:   &tier.ID,
					FinishedAt:      &fin,
					ID:              depID,
				}); err != nil {
					return err
				}
				if err := tq.RecordDeploymentAccess(wctx, store.RecordDeploymentAccessParams{
					DeploymentID: depID, Exposure: string(s.Exposure), PublicName: s.PublicName, Replaces: strPtrOrNil(s.RenamedFrom),
				}); err != nil {
					return err
				}
				if err := tq.UpdateDeploymentStatus(wctx, store.UpdateDeploymentStatusParams{
					ID: depID, Status: "ACTIVE", Detail: strPtrOrNil(joinLines(keptDetail, endpointsReport)), FinishedAt: &fin,
				}); err != nil {
					return err
				}
				for _, v := range verdicts {
					if err := v.record(wctx, tq); err != nil {
						return err
					}
				}
				activated = true
				return nil
			})
			written()
			if err != nil {
				e.log().Error("could not record a deployment as ACTIVE", "application", appName, "deployment", depID, "error", err)
				return stopping(tctx) // if stopping, the next process adopts the row and announces it
			}
			if tooEarly {
				return false
			}
			if activated {
				containerNameRecorded, settled = true, true
			}
			e.settleVerdicts(tctx)
			return true
		}
		if !try(ctx) {
			again = true
			e.deferSettlement(depID, tier.ID, appName, try)
		}
	}
	if watching == nil {
		cutOver()
		return true
	}
	watching.settle = func(conv swarm.ConvergeResult) {
		if conv.Status == swarm.ConvergeHealthy {
			if conv.Kept {
				keptDetail = nodesKeepDetail
			}
			cutOver()
			return
		}
		failed(conv)
		if statement.clientID != "" && !settled {
			e.settleStatements(ctx)
		}
	}
	return true
}

// replacedEvent says that the name before a rename has no endpoints any more.
func replacedEvent(depID, renamedFrom string, tier store.PdEnvironment, exposure string, fin time.Time) domain.DeploymentActiveEvent {
	return domain.DeploymentActiveEvent{
		ApplicationName: renamedFrom,
		DeploymentID:    depID,
		Endpoints:       []domain.DeploymentEndpointEvent{},
		EnvironmentID:   &tier.ID,
		EnvironmentName: &tier.Name,
		Exposure:        exposure,
		FinishedAt:      fin,
		Navigation:      []domain.NavigationEntryEvent{},
	}
}

// routingOf is what the labels of a service say of the way to it.
func routingOf(app string, s spec.Spec) swarm.RouteLabels {
	var hosts []string
	if host := browserHostOf(app, s); host != "" {
		hosts = []string{host}
	}
	return swarm.RouteLabels{
		Hosts:        hosts,
		Routes:       s.Routes,
		UpstreamPort: s.UpstreamPort,
		ApiDocs:      s.ApiDocs,
		Navigation:   s.Navigation,
	}
}

// specToDeploy is the service a deployment of s runs, as far as it is known without changing or
// asking for anything: the preview states its environment too (qits-5031). A deployment adds the
// resources, the certificate and the public claim table.
func (e *Engine) specToDeploy(ctx context.Context, appName string, tier store.PdEnvironment, project domain.Project, s spec.Spec, variant, commitSha, repoID string) swarm.ServiceSpec {
	svcSpec := declaredSpec(appName, domain.WireAlias(tier.Name, appName), tier, s)
	svcSpec.Variant = variant
	svcSpec.CommitSha = commitSha
	svcSpec.RepositoryID = repoID
	svcSpec.ProjectSlug = project.Slug
	if hasPrivateVolumes(s.Volumes) && project.Slug != "" {
		svcSpec.Component = e.resolveComponent(ctx, project.Slug, repoID, "")
	}
	if e.Certs != nil && s.TLS != spec.TLSNone {
		svcSpec.Access.ServedHosts = e.Certs.ServedHosts(project, tier.Name, browserHostOf(appName, s))
		if s.PublicIngress {
			svcSpec.Access.ServedHosts = publicingress.CertificateNames(e.PlatformDomain)
		}
	}
	stored, secretKeys := e.settingsFor(ctx, appName, tier.Name)
	for _, k := range []string{domain.EnvPublicEndpointTable, domain.EnvPublicEndpointHost, domain.EnvPublicEndpointPort} {
		delete(stored, k) // refused as settings, but one may be from before
	}
	for _, k := range domain.IdpRegistrarKeys {
		delete(stored, k)
	}
	svcSpec.ExtraEnv, svcSpec.WithheldEnv = withholdRetired(stored, s.RetiredSettings)
	svcSpec.SecretEnvKeys = secretKeys
	svcSpec.TrustAnchorsPEM, svcSpec.TrustAnchorsDigest = trustAnchors()
	return svcSpec
}

// declaresIdpClient is whether the declared resources hold an idp client.
func declaresIdpClient(resolved []resources.Resolved) bool {
	for _, r := range resolved {
		if r.Type == spec.ResourceIdpClient {
			return true
		}
	}
	return false
}

// retireUndeclaredIdpClient retires the idp client appName holds in envName although its live
// deployment no longer declares one (qits-5000). A client a non-secret setting names, and the
// deployer's own, are kept, as by every retirement.
func (e *Engine) retireUndeclaredIdpClient(ctx context.Context, appName, envName string) {
	owed, err := e.Resources.IdpClientOwed(ctx, appName, envName)
	if err != nil {
		e.log().Warn("could not tell whether an application holds an idp client it no longer declares", "application", appName, "environment", envName, "error", err)
		return
	}
	if !owed {
		return
	}
	if err := e.Resources.RetireIdpClientUnlessReferenced(ctx, appName, envName); err != nil {
		e.log().Warn("could not retire the idp client the deployment no longer declares", "application", appName, "environment", envName, "error", err)
		return
	}
	if still, err := e.Resources.IdpClientOwed(ctx, appName, envName); err == nil && !still {
		e.log().Info("retired the idp client the deployment no longer declares", "application", appName, "environment", envName)
	}
}

// settingsFor is a place's stored settings as environment variables, and the keys flagged secret. A
// deployment is handed them without what its version retires (withholdRetired).
func (e *Engine) settingsFor(ctx context.Context, appName, envName string) (env map[string]string, secretKeys []string) {
	env = map[string]string{}
	if e.Settings == nil {
		return env, nil
	}
	rows, err := store.New(e.Pool).ListSettings(ctx, store.ListSettingsParams{Column1: appName, Column2: envName})
	if err != nil {
		return env, nil
	}
	for _, sr := range rows {
		env[sr.SettingKey] = sr.Value
		if sr.Secret {
			secretKeys = append(secretKeys, sr.SettingKey)
		}
	}
	return env, secretKeys
}

// trustAnchors is this deployer's own trust anchors, which every service is handed, and their digest.
func trustAnchors() (pem, digest string) {
	if pem = strings.TrimSpace(os.Getenv(domain.EnvTrustAnchors)); pem != "" {
		digest = domain.TrustAnchorsDigest(pem)
	}
	return pem, digest
}

func activeEvent(depID, appName string, tier store.PdEnvironment, s spec.Spec, version, commitSha, variant, serviceName string, runID *string, fin time.Time) domain.DeploymentActiveEvent {
	port := s.UpstreamPort
	if port <= 0 {
		port = domain.DefaultUpstreamPort
	}
	endpoints := make([]domain.DeploymentEndpointEvent, 0, len(s.Routes))
	for _, r := range s.Routes {
		endpoints = append(endpoints, domain.DeploymentEndpointEvent{
			Path: r, UpstreamHost: serviceName, UpstreamPort: port,
		})
	}
	nav := make([]domain.NavigationEntryEvent, 0, len(s.Navigation))
	for _, n := range s.Navigation {
		nav = append(nav, domain.NavigationEntryEvent{
			Label: n.Label, Position: n.Position, Slot: n.Slot, Subpath: strPtrOrNil(n.Subpath),
		})
	}
	var ingressPtr *string
	if s.Ingress != "" {
		ig := string(s.Ingress)
		ingressPtr = &ig
	}
	var pubPtr *bool
	if s.PublicName {
		t := true
		pubPtr = &t
	}
	return domain.DeploymentActiveEvent{
		ApiDocsPath:     strPtrOrNil(s.ApiDocs),
		ApplicationName: appName,
		BrowserHost:     strPtrOrNil(browserHostOf(appName, s)),
		CommitSha:       strPtrOrNil(commitSha),
		ContainerName:   serviceName,
		DeploymentID:    depID,
		Endpoints:       endpoints,
		EnvironmentID:   &tier.ID,
		EnvironmentName: &tier.Name,
		Exposure:        string(s.Exposure),
		FinishedAt:      fin,
		Ingress:         ingressPtr,
		Navigation:      nav,
		PublicName:      pubPtr,
		RunID:           runID,
		Variant:         strPtrOrNil(variant),
		Version:         strPtrOrNil(version),
	}
}

// SweepHeldSpecReads settles orphaned SPEC_UNREADABLE rows at startup. The row of a release that is
// still owed stays, since that release goes on waiting on it.
func (e *Engine) SweepHeldSpecReads(ctx context.Context) {
	q := store.New(e.Pool)
	held, err := q.ListHeldSpecDeployments(ctx)
	if err != nil {
		return
	}
	orphans, err := q.ListOrphanedOwedReleases(ctx, &e.instanceID)
	if err != nil {
		return
	}
	owed := map[string]bool{}
	for _, o := range orphans {
		if Door(o.Door) == DoorManual {
			owed[o.ID] = true
			continue
		}
		owed[deref(o.CausationID)] = o.CausationID != nil
	}
	kept := map[string]bool{}
	now := time.Now().UTC()
	for _, r := range held {
		if e.isHeldOnSpec(slotOf(r.ApplicationName, r.OwedID)) {
			continue
		}
		deps, _ := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
			ApplicationName: r.ApplicationName, EnvironmentID: r.EnvironmentID,
		})
		superseded := false
		for _, d := range deps {
			if d.Status != "ACTIVE" {
				continue
			}
			if d.Seq != nil && r.Seq != nil && *d.Seq > *r.Seq {
				superseded = true
				break
			}
			if d.Version != nil && r.Version != nil && CompareVersions(*d.Version, *r.Version) >= 0 {
				superseded = true
				break
			}
		}
		// What is live does not end an ask: it may well ask for that version again, or for an older one.
		if cause := waitOf(r); owed[cause] && (r.OwedID != nil || !superseded) {
			if key := cause + " " + r.ApplicationName + " " + deref(r.EnvironmentID); !kept[key] {
				kept[key] = true
				continue
			}
			superseded = true // by the older row of the same release
		}
		st := "FAILED"
		if superseded {
			st = "SUPERSEDED"
		}
		_ = q.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
			ID: r.ID, Status: st, Detail: r.Detail, FinishedAt: &now,
		})
	}
}

// liveAccess is who may reach a live service, as its labels say.
type liveAccess struct {
	exposure   string
	ingress    *string
	publicName *bool
}

// liveServiceAccess reads a service's access off its labels; a service without them is public. False
// when the services could not be listed or this one is not among them: its access is then unknown,
// and announcing a guess would point its name at the wrong address until its next deployment.
func (e *Engine) liveServiceAccess(ctx context.Context, containerName string) (liveAccess, bool) {
	access := liveAccess{exposure: string(spec.ExposurePublic)}
	if e.Driver == nil || strings.TrimSpace(containerName) == "" {
		return access, true
	}
	services, unknown, ok := e.Driver.KnownServices(ctx)
	if !ok || slices.ContainsFunc(unknown, func(u domain.UnknownService) bool { return u.Service == containerName }) {
		return access, false
	}
	for _, ls := range services {
		if ls.Service != containerName && ls.Service != "qits_"+containerName {
			continue
		}
		return accessOf(ls), true
	}
	return access, false
}

func accessOf(ls domain.LabelledService) liveAccess {
	access := liveAccess{exposure: string(spec.ExposurePublic)}
	if exp := strings.TrimSpace(ls.Label(domain.LabelExposure)); exp != "" {
		access.exposure = exp
	}
	if ig := strings.TrimSpace(ls.Label(domain.LabelIngress)); ig != "" {
		access.ingress = &ig
	}
	if strings.EqualFold(strings.TrimSpace(ls.Label(domain.LabelPublicName)), "true") {
		t := true
		access.publicName = &t
	}
	return access
}

// record keeps the access of a deployment that becomes ACTIVE by observation or adoption.
func (a liveAccess) record(ctx context.Context, q *store.Queries, deploymentID string) error {
	return q.RecordDeploymentAccess(ctx, store.RecordDeploymentAccessParams{
		DeploymentID: deploymentID, Exposure: a.exposure, PublicName: a.publicName != nil && *a.publicName,
	})
}

// RecordMissingAccess keeps, off its service's labels, the access of each deployment that has a name
// and was deployed before pd_deployment_access was. A service whose label names another deployment,
// such as one being updated, waits for the next pass.
func (e *Engine) RecordMissingAccess(ctx context.Context) {
	q := store.New(e.Pool)
	rows, err := q.ListNamedDeployments(ctx)
	if err != nil {
		e.log().Warn("the deployments without a recorded access could not be read", "error", err)
		return
	}
	rows = slices.DeleteFunc(rows, func(r store.ListNamedDeploymentsRow) bool { return r.Exposure != nil || deref(r.BrowserHost) == "" })
	if len(rows) == 0 || e.Driver == nil {
		return
	}
	services, _, ok := e.Driver.KnownServices(ctx) // of the others a later pass has the access
	if !ok {
		return
	}
	for _, s := range services {
		for _, r := range rows {
			if s.Label(domain.LabelDeployment) != r.ID {
				continue
			}
			if err := accessOf(s).record(ctx, q, r.ID); err != nil {
				e.log().Warn("the access of a deployment could not be recorded", "application", r.ApplicationName, "error", err)
			}
		}
	}
}

// adoptedEvent is the DeploymentActive of a deployment row's stored routing snapshot and the access read
// off its live service, nil for a row without a snapshot.
func (e *Engine) adoptedEvent(ctx context.Context, row store.PdDeployment, access liveAccess, at time.Time) any {
	if row.UpstreamPort == nil || row.ContainerName == nil {
		return nil
	}
	var envName *string
	if row.EnvironmentID != nil {
		if env, err := store.New(e.Pool).GetEnvironmentByID(ctx, *row.EnvironmentID); err == nil {
			n := env.Name
			envName = &n
		}
	}
	endpoints := make([]domain.DeploymentEndpointEvent, 0)
	if row.Routes != nil && *row.Routes != "" {
		for _, r := range strings.Split(*row.Routes, ",") {
			if rt := strings.TrimSpace(r); rt != "" {
				endpoints = append(endpoints, domain.DeploymentEndpointEvent{
					Path: rt, UpstreamHost: *row.ContainerName, UpstreamPort: int(*row.UpstreamPort),
				})
			}
		}
	}
	nav := make([]domain.NavigationEntryEvent, 0)
	if row.NavigationEntries != nil && *row.NavigationEntries != "" {
		for _, n := range spec.ParseNavigationEntries(*row.NavigationEntries) {
			nav = append(nav, domain.NavigationEntryEvent{
				Label: n.Label, Position: n.Position, Slot: n.Slot, Subpath: strPtrOrNil(n.Subpath),
			})
		}
	}
	return domain.DeploymentActiveEvent{
		ApiDocsPath:     row.ApiDocs,
		ApplicationName: row.ApplicationName,
		BrowserHost:     row.BrowserHost,
		CommitSha:       row.CommitSha,
		ContainerName:   *row.ContainerName,
		DeploymentID:    row.ID,
		Endpoints:       endpoints,
		EnvironmentID:   row.EnvironmentID,
		EnvironmentName: envName,
		Exposure:        access.exposure,
		FinishedAt:      at,
		Ingress:         access.ingress,
		Navigation:      nav,
		PublicName:      access.publicName,
		RunID:           row.RunID,
		Variant:         strPtrOrNil(e.variantOf(ctx, row)),
		Version:         row.Version,
	}
}

// --- Deployment Request REST Operations ---

// ListRequests implements GET /deployments/api/deployment-requests. held leaves the requests that wait for
// their manual deployment, and is a filter of its own: alone it asks for those of every project.
func (e *Engine) ListRequests(ctx context.Context, envID, appName, projectID, repoID, version string, includeVariants, held bool) ([]DeploymentRequestDTO, error) {
	q := store.New(e.Pool)
	envID = strings.TrimSpace(envID)
	appName = strings.TrimSpace(appName)
	projectID = strings.TrimSpace(projectID)
	repoID = strings.TrimSpace(repoID)
	version = strings.TrimSpace(version)
	// A repository's name is unique in its project only, so the project may come with it. With a
	// repository's id the project asks for all of its requests, as it always did.
	inProject := projectID != "" && repoID != "" && version != "" && !store.IsUUID(repoID)

	var rows []store.PdDeploymentRequest
	var err error
	switch {
	case envID != "":
		if _, err := q.GetEnvironmentByID(ctx, envID); errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.NotFound("No such environment: " + envID)
		} else if err != nil {
			return nil, err
		}
		rows, err = q.ListDeploymentRequestsByEnvironment(ctx, store.ListDeploymentRequestsByEnvironmentParams{
			EnvironmentID: &envID,
			Column2:       appName,
		})
	case inProject:
		rows, err = requestsOfRelease(ctx, q, projectID, repoID, version, includeVariants)
	case projectID != "":
		// Rows stored under the slug (before qits-4310, or before the project's events were read)
		// list under the UUID too, and the other way round.
		forms := []string{projectID}
		slugs, sErr := q.ProjectSlugs(ctx)
		if sErr != nil {
			return nil, sErr
		}
		slug := slugs[projectID]
		if slug == "" && store.IsUUID(projectID) {
			if slug = e.ProjectSlugs.SlugOf(ctx, projectID); slug != "" {
				forms = append(forms, slug)
			}
		}
		if slug != "" {
			for form, of := range slugs {
				if of == slug && !slices.Contains(forms, form) {
					forms = append(forms, form)
				}
			}
		}
		rows, err = q.ListDeploymentRequestsByProjects(ctx, forms)
	case repoID != "" || version != "":
		if repoID == "" || version == "" {
			return nil, domain.BadRequest("repoId and version are asked together — a release is a (repository, version) pair")
		}
		rows, err = q.ListDeploymentRequestsByRepoVersion(ctx, store.ListDeploymentRequestsByRepoVersionParams{
			RepoID:  &repoID,
			Version: version,
			Column3: includeVariants,
		})
		if err == nil && len(rows) == 0 && !store.IsUUID(repoID) {
			rows, err = requestsOfRelease(ctx, q, "", repoID, version, includeVariants)
		}
	case held:
		rows, err = q.ListHeldDeploymentRequests(ctx, appName)
	default:
		return nil, domain.BadRequest("one of environmentId, projectId, the repoId/version pair or held=true is required")
	}
	if err != nil {
		return nil, err
	}
	if held {
		rows = slices.DeleteFunc(rows, func(r store.PdDeploymentRequest) bool { return !e.isHeld(ctx, r) })
	}

	depIDs := make([]string, 0, len(rows))
	for _, r := range rows {
		if r.DeploymentID != nil && *r.DeploymentID != "" {
			depIDs = append(depIDs, *r.DeploymentID)
		}
	}
	depStatus := map[string]string{}
	if len(depIDs) > 0 {
		if deps, dErr := q.ListDeploymentsByIDs(ctx, depIDs); dErr == nil {
			for _, d := range deps {
				depStatus[d.ID] = d.Status
			}
		}
	}

	out := make([]DeploymentRequestDTO, 0, len(rows))
	names, err := requestNamesOf(ctx, q, rows...)
	if err != nil {
		return nil, err
	}
	criteria, err := criteriaOf(ctx, q, rows...)
	if err != nil {
		return nil, err
	}
	completedCount := 0
	for _, r := range rows {
		var st *string
		if r.DeploymentID != nil {
			if s, ok := depStatus[*r.DeploymentID]; ok {
				sCopy := s
				st = &sCopy
			}
		}
		if projectID != "" && envID == "" && !inProject {
			pending := r.GateSettledAt == nil || (st != nil && (*st == "QUEUED" || *st == "STARTING" || *st == "SPEC_UNREADABLE"))
			if !pending {
				if completedCount >= ProjectCompletedLimit {
					continue
				}
				completedCount++
			}
		}
		dto := e.named(ctx, toRequestDTO(r, st), names)
		dto.AutoResolve = autoResolveOf(r, criteria)
		out = append(out, dto)
	}
	return out, nil
}

// isHeld says whether a request waits for its manual deployment: it is held, neither started nor declined
// nor settled, and no newer release of the application took its place. When that last one cannot be read
// it counts as held: a hold that nobody sees is worse than one that is shown too long.
func (e *Engine) isHeld(ctx context.Context, r store.PdDeploymentRequest) bool {
	if !r.DeployHold || r.GateSettledAt != nil || r.QualityGate == "MET" {
		return false
	}
	isTip, err := e.Tips.IsTip(ctx, r.ApplicationName, r.Version)
	if err != nil {
		e.log().Warn("could not read whether a held deployment is superseded; it is listed", "request", r.ID, "application", r.ApplicationName, "version", r.Version, "error", err)
		return true
	}
	return isTip
}

// requestsOfRelease are the requests of a version of the repository that is named so now, in the project
// named by its slug or id, or in any for "". A name that no release brought here has none, which is
// what a release that deploys nothing looks like too.
func requestsOfRelease(ctx context.Context, q *store.Queries, project, repository, version string, includeVariants bool) ([]store.PdDeploymentRequest, error) {
	named, err := q.RepositoriesNamed(ctx, repository)
	if err != nil {
		return nil, err
	}
	slugs, err := q.ProjectSlugs(ctx)
	if err != nil {
		return nil, err
	}
	slugOf := func(project string) string { return cmp.Or(slugs[project], project) }
	var ids, in []string
	for _, r := range named {
		slug := slugOf(r.Project)
		if project != "" && slug != slugOf(project) {
			continue
		}
		ids = append(ids, r.ID)
		if slug != "" && !slices.Contains(in, slug) {
			in = append(in, slug)
		}
	}
	if project != "" && len(ids) == 0 && slugs[project] == "" {
		if known, err := q.IsProjectOfReleases(ctx, project); err != nil {
			return nil, err
		} else if !known {
			return nil, domain.NotFound("No such project: " + project)
		}
	}
	if len(in) > 1 {
		slices.Sort(in)
		return nil, domain.Conflict(fmt.Sprintf("several projects have a repository named %s; name the project too, as projectId: %s", repository, strings.Join(in, ", ")))
	}
	return q.ListDeploymentRequestsByReposVersion(ctx, store.ListDeploymentRequestsByReposVersionParams{
		Column1: ids, Version: version, Column3: includeVariants,
	})
}

// requestNames are the names of what requests hold by id.
type requestNames struct {
	environments map[string]string
	repositories store.Repositories
	projects     map[string]string // slugs, by id and slug
}

// requestNamesOf reads the names for these requests, and nothing when there are none. With an error it
// has those that could be read.
func requestNamesOf(ctx context.Context, q *store.Queries, requests ...store.PdDeploymentRequest) (requestNames, error) {
	if len(requests) == 0 {
		return requestNames{}, nil
	}
	repositoryIDs := make([]*string, len(requests))
	for i, r := range requests {
		repositoryIDs[i] = r.RepoID
	}
	environments, envErr := q.EnvironmentNames(ctx)
	repositories, repoErr := q.Repositories(ctx, repositoryIDs...)
	projects, projErr := q.ProjectSlugs(ctx)
	return requestNames{environments, repositories, projects}, cmp.Or(envErr, repoErr, projErr)
}

// named adds the names of what a request shows by id.
func (e *Engine) named(ctx context.Context, dto DeploymentRequestDTO, names requestNames) DeploymentRequestDTO {
	dto.EnvironmentName = store.NameOf(names.environments, dto.EnvironmentID)
	dto.RepositoryName = names.repositories.NameOf(dto.RepoID, dto.RepositoryName)
	project := names.repositories.ProjectOf(dto.RepoID, dto.ProjectID)
	slug := names.projects[project]
	if slug == "" {
		slug = e.ProjectSlugs.SlugOf(ctx, project)
	}
	dto.ProjectSlug = strPtrOrNil(slug)
	return dto
}

// GetRequest implements GET /deployments/api/deployment-requests/{id}.
func (e *Engine) GetRequest(ctx context.Context, id string) (DeploymentRequestDetailResponse, error) {
	q := store.New(e.Pool)
	r, err := q.GetDeploymentRequestByID(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return DeploymentRequestDetailResponse{}, domain.NotFound("No deployment request " + id)
	}
	if err != nil {
		return DeploymentRequestDetailResponse{}, err
	}
	var depDTO *reads.DeploymentDTO
	var depStatus *string
	if r.DeploymentID != nil && *r.DeploymentID != "" {
		if d, dErr := q.GetDeploymentByID(ctx, *r.DeploymentID); dErr == nil {
			s := d.Status
			depStatus = &s
			dto := deploymentRowToDTO(d)
			dto.EnvironmentName = e.environmentName(ctx, d.EnvironmentID)
			depDTO = &dto
		}
	}
	// Without the names the answer is right too, and an approval must go on.
	names, _ := requestNamesOf(ctx, q, r)
	dto := e.named(ctx, toRequestDTO(r, depStatus), names)
	criteria, err := criteriaOf(ctx, q, r)
	if err != nil {
		e.log().Warn("could not read what a deployment request waits for", "request", id, "error", err)
	}
	dto.AutoResolve = autoResolveOf(r, criteria)
	return DeploymentRequestDetailResponse{DeploymentRequest: dto, Deployment: depDTO}, nil
}

// ApproveRequest implements POST /deployments/api/deployment-requests/{id}/approve.
func (e *Engine) ApproveRequest(ctx context.Context, id, actor string) (DeploymentRequestDetailResponse, error) {
	if strings.TrimSpace(actor) == "" {
		actor = "an operator"
	}
	run, _, err := e.start(ctx, id, starter{by: actor, detail: "approved by " + actor})
	if err != nil {
		return DeploymentRequestDetailResponse{}, err
	}
	res, err := e.GetRequest(ctx, id)
	if err != nil {
		return DeploymentRequestDetailResponse{}, err
	}
	run()
	return res, nil
}

// starter is who starts a held deployment: a person, or its criterion (autoresolve.go).
type starter struct {
	by, detail string // approved_by and gate_detail
	// criterion runs in the transaction that starts the deployment, once the request is locked and
	// still held. With an error nothing is started. Nil for a person.
	criterion func(ctx context.Context, tx *store.Queries) error
}

// refusal is why start did not start a deployment, for the criterion, which nobody reads the text for.
type refusal int

const (
	// refusedForNow: something could not be read or stored.
	refusedForNow refusal = iota
	// refusedSettled: the request is not held any more, or its criterion is another one.
	refusedSettled
	// refusedSuperseded: a newer release has taken its place.
	refusedSuperseded
	// refusedForGood: a person has to look.
	refusedForGood
)

// start queues the deployment of a held request, and announces it. Of several callers at once, one
// starts it: the request is locked, and has to be held still. The deployment begins with run.
func (e *Engine) start(ctx context.Context, id string, by starter) (run func(), why refusal, _ error) {
	q := store.New(e.Pool)
	r, err := q.GetDeploymentRequestByID(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, refusedSettled, domain.NotFound("No deployment request " + id)
	}
	if err != nil {
		return nil, refusedForNow, err
	}
	if err := requireHeld(r, "approve"); err != nil {
		return nil, refusedSettled, err
	}
	isTip, err := e.Tips.IsTip(ctx, r.ApplicationName, r.Version)
	if err != nil {
		return nil, refusedForNow, err
	}
	if !isTip {
		return nil, refusedSuperseded, domain.Conflict(fmt.Sprintf("%s@%s is no longer the newest release of %s, so approving it would be a rollback", r.ApplicationName, r.Version, r.ApplicationName))
	}
	if r.RepoID == nil || *r.RepoID == "" {
		return nil, refusedForGood, domain.Conflict(fmt.Sprintf("The deployment request %s names no repository to read the spec of", id))
	}
	if r.EnvironmentID == nil {
		return nil, refusedForGood, domain.Conflict(fmt.Sprintf("The deployment request %s names a tier that no longer exists", id))
	}
	tier, err := q.GetEnvironmentByID(ctx, *r.EnvironmentID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, refusedForGood, domain.Conflict(fmt.Sprintf("The deployment request %s names a tier that no longer exists", id))
	}
	if err != nil {
		return nil, refusedForNow, err
	}

	parsed, commitSha, why, err := e.heldSpec(ctx, r)
	if err != nil {
		return nil, why, err
	}
	// The repository binding again (qits-3259): it may have moved while the
	// request was held. The volume rules were checked when it was released.
	if conflict := e.bindingConflict(ctx, r.ApplicationName, peers.RepositoryRef{
		RepoID: deref(r.RepoID), ProjectID: deref(r.ProjectID), RepoName: deref(r.RepoName),
	}); conflict != "" {
		return nil, refusedForGood, domain.Conflict(fmt.Sprintf("The deployment request %s cannot be approved: %s of %s@%s: %s", id, ".config/qits/deployments.yml", r.ApplicationName, r.Version, conflict))
	}

	now := time.Now().UTC()
	depID := ids.New().String()
	err = domain.InTx(ctx, e.Pool, func(tx pgx.Tx) error {
		tq := store.New(tx)
		why = refusedForNow
		locked, err := tq.GetDeploymentRequestByIDForUpdate(ctx, id)
		if err != nil {
			return err
		}
		if err := requireHeld(locked, "approve"); err != nil {
			why = refusedSettled
			return err
		}
		if by.criterion != nil {
			if err := by.criterion(ctx, tq); err != nil {
				if errors.Is(err, errCriterionChanged) {
					why = refusedSettled
				}
				return err
			}
		}
		// This runs beside the worker, where the retired-database sweep may be dropping what the
		// application, or the one it was renamed from, comes back to.
		for _, app := range []string{locked.ApplicationName, parsed.RenamedFrom} {
			err := dbdrops.KeepForDeployment(ctx, tq, app, tier.Name)
			if errors.Is(err, dbdrops.ErrDropping) {
				return domain.Conflict(fmt.Sprintf("%s was retired more than 7 days ago and its database in %s is being deleted right now; approve the request again in a few minutes, and it starts on a new, empty database", app, tier.Name))
			}
			if err != nil {
				return err
			}
		}
		port := int32(parsed.UpstreamPort)
		if port <= 0 {
			port = domain.DefaultUpstreamPort
		}
		_, err = tq.InsertDeployment(ctx, store.InsertDeploymentParams{
			ID:                  depID,
			ApplicationName:     locked.ApplicationName,
			EnvironmentID:       locked.EnvironmentID,
			CommitSha:           strPtrOrNil(commitSha),
			Status:              "QUEUED",
			CreatedAt:           now,
			CausationID:         locked.CausationID,
			OwedID:              locked.OwedID,
			Routes:              strPtrOrNil(strings.Join(parsed.Routes, ",")),
			UpstreamPort:        &port,
			BrowserHost:         strPtrOrNil(browserHostOf(locked.ApplicationName, parsed)),
			ApiDocs:             strPtrOrNil(parsed.ApiDocs),
			Version:             &locked.Version,
			RollbackFloor:       strPtrOrNil(parsed.RollbackFloor),
			RollbackFloorReason: strPtrOrNil(parsed.RollbackFloorReason),
		})
		if err != nil {
			return err
		}
		if err := storeSpec(ctx, tq, depID, parsed, commitSha); err != nil {
			return err
		}
		return tq.ApproveDeploymentRequestRow(ctx, store.ApproveDeploymentRequestRowParams{
			ID:            locked.ID,
			GateDetail:    &by.detail,
			GateSettledAt: &now,
			ApprovedBy:    &by.by,
			DeploymentID:  &depID,
		})
	})
	if err != nil && (by.criterion == nil || !e.startedAs(ctx, id, depID)) {
		return nil, why, err
	}

	req := r
	req.DeploymentID = &depID
	return func() {
		e.Enqueue(func(wctx context.Context) {
			e.recordEndpoints(wctx, peers.RepositoryRef{RepoID: deref(req.RepoID), ProjectID: deref(req.ProjectID), RepoName: deref(req.RepoName)}, req.ApplicationName, req.Version, commitSha, deref(req.Variant), parsed)
			if !e.executeDeployment(wctx, depID, req.ApplicationName, tier, deref(req.ProjectID), deref(req.RepoID), parsed, req.Version, commitSha, deref(req.Variant)) && !stopping(wctx) {
				e.holdRedeploy(redeployJob{
					depID: depID, appName: req.ApplicationName, version: req.Version,
					commit: commitSha, tier: tier, reqRow: req,
					causationID: req.CausationID, firstAt: now, replacesUnknown: true,
				})
			}
		})
		e.HoldIssues.Nudge()
	}, 0, nil
}

// startedAs reports whether the transaction that failed was committed all the same: the connection
// can break before the answer arrives. A person sees the refusal and looks; the criterion would not
// look again at what is not held any more.
func (e *Engine) startedAs(ctx context.Context, id, deploymentID string) bool {
	r, err := store.New(e.Pool).GetDeploymentRequestByID(ctx, id)
	return err == nil && deref(r.DeploymentID) == deploymentID
}

// DeclineRequest implements POST /deployments/api/deployment-requests/{id}/decline.
func (e *Engine) DeclineRequest(ctx context.Context, id, note, actor string) (DeploymentRequestDetailResponse, error) {
	if strings.TrimSpace(actor) == "" {
		actor = "an operator"
	}
	note = strings.TrimSpace(note)
	now := time.Now().UTC()
	var declined []store.PdDeploymentRequest

	err := domain.InTx(ctx, e.Pool, func(tx pgx.Tx) error {
		tq := store.New(tx)
		target, err := tq.GetDeploymentRequestByIDForUpdate(ctx, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.NotFound("No deployment request " + id)
		}
		if err != nil {
			return err
		}
		if err := requireHeld(target, "decline"); err != nil {
			return err
		}
		toSettle := []store.PdDeploymentRequest{target}
		if target.ReleaseRequestQualifiedID != nil && *target.ReleaseRequestQualifiedID != "" {
			sibs, err := tq.ListDeploymentRequestsByReleaseQualifiedIDForUpdate(ctx, target.ReleaseRequestQualifiedID)
			if err != nil {
				return err
			}
			for _, sib := range sibs {
				if sib.ApprovedAt != nil {
					by := "an operator"
					if sib.ApprovedBy != nil && *sib.ApprovedBy != "" {
						by = *sib.ApprovedBy
					}
					return domain.Conflict(fmt.Sprintf("The release request %s cannot be declined: its deployment request %s (%s@%s) was already approved by %s",
						*target.ReleaseRequestQualifiedID, sib.ID, sib.ApplicationName, sib.Version, by))
				}
				if sib.ID != target.ID && sib.DeployHold && sib.GateSettledAt == nil && sib.QualityGate != "MET" {
					toSettle = append(toSettle, sib)
				}
			}
		}
		detail := "declined by " + actor
		if note != "" {
			detail += ": " + note
		}
		for _, row := range toSettle {
			if err := tq.DeclineDeploymentRequestRow(ctx, store.DeclineDeploymentRequestRowParams{
				ID:            row.ID,
				GateDetail:    &detail,
				GateSettledAt: &now,
				DeclinedBy:    &actor,
			}); err != nil {
				return err
			}
			declined = append(declined, row)
		}
		return nil
	})
	if err != nil {
		return DeploymentRequestDetailResponse{}, err
	}

	for _, row := range declined {
		e.announceDeclined(ctx, row, &actor, note, now)
	}
	e.HoldIssues.Nudge()
	return e.GetRequest(ctx, id)
}

func (e *Engine) announceDeclined(ctx context.Context, row store.PdDeploymentRequest, by *string, note string, at time.Time) {
	if e.Announcer == nil {
		return
	}
	_ = e.Announcer.DeploymentRequestDeclined(ctx, domain.DeploymentRequestDeclinedEvent{
		AppName:                   row.ApplicationName,
		DeclinedAt:                at,
		DeclinedBy:                by,
		DeploymentRequestID:       row.ID,
		Environment:               deref(e.environmentName(ctx, row.EnvironmentID)),
		Note:                      strPtrOrNil(note),
		ProjectID:                 row.ProjectID,
		ReleaseRequestQualifiedID: deref(row.ReleaseRequestQualifiedID),
		Version:                   row.Version,
	})
}

func requireHeld(r store.PdDeploymentRequest, verb string) error {
	if !r.DeployHold {
		return domain.Conflict(fmt.Sprintf("The deployment request %s was not held, so there is nothing to %s", r.ID, verb))
	}
	if r.QualityGate == "MET" || r.GateSettledAt != nil {
		extra := r.QualityGate
		if r.GateDetail != nil && *r.GateDetail != "" {
			extra += ", " + *r.GateDetail
		}
		return domain.Conflict(fmt.Sprintf("The deployment request %s is not waiting for a person's answer: its gate already settled (%s)", r.ID, extra))
	}
	return nil
}

// waitForMainFile holds a release whose main file the git host does not answer for, and gives it up
// after SpecRetryDeadline.
func (e *Engine) waitForMainFile(ctx context.Context, in ReleaseInput, waited *specRetry, tiers []store.PdEnvironment, msg string) {
	if stopping(ctx) {
		return // the owed release stays, and the next process reads the file again
	}
	hold := &specRetry{input: in, firstAt: time.Now().UTC(), forMain: true}
	if waited != nil {
		hold.heldRows = waited.heldRows
	}
	rows, since := e.recordWaiting(ctx, in, in.ApplicationName, in.state.left("", tiers), "[deployment spec unreadable: "+msg+"]", hold.heldRows)
	hold.heldRows = rows
	switch {
	case waited != nil && waited.forMain:
		hold.firstAt = waited.firstAt
	case !since.IsZero():
		hold.firstAt = since
	}
	if time.Since(hold.firstAt) > SpecRetryDeadline {
		e.giveUp(ctx, in, rows, fmt.Sprintf("its .config/qits/deployments.yml could not be read for %d minutes: %s", int(SpecRetryDeadline.Minutes()), msg))
		return
	}
	if waited == nil || !waited.forMain {
		e.log().Warn("holding a release until its file can be read", "application", in.ApplicationName, "version", in.Version, "detail", msg)
	}
	e.holdOnSpec(hold)
}

// refuseRelease records a release that is not deployed at all as a refused request in each tier, or as
// one without a tier when there is none, and logs it once. announce is false where that is no fault: the
// repository deploys nothing.
func (e *Engine) refuseRelease(ctx context.Context, in ReleaseInput, waited *specRetry, appName string, tiers []store.PdEnvironment, reason string, announce bool) {
	if stopping(ctx) {
		return // what refused it may be this process's own end; the next one asks again
	}
	worker := ctx
	ctx, done := outlivingStop(ctx)
	defer done()
	if len(tiers) == 0 {
		tiers = []store.PdEnvironment{{}}
	}
	project := strPtrOrNil(e.ProjectDirectory.StoredForm(ctx, in.Repo.ProjectID))
	left := in.state.left("", tiers)
	for _, tier := range left {
		now := time.Now().UTC()
		p := place{"", tier.ID}
		o := in.state.opened(p)
		request := store.InsertDeploymentRequestParams{
			ID: o.requestID, CausationID: in.CausationID, OwedID: in.askID(), ApplicationName: appName, Version: in.Version,
			EnvironmentID: strPtrOrNil(tier.ID), PackageName: in.PackageName, RepoID: strPtrOrNil(in.Repo.RepoID),
			ProjectID: project, QualityGate: "UNMET", GateDetail: &reason,
			CreatedAt: now, GateSettledAt: &now, Priority: in.Priority, DeployHold: in.DeployHold,
			ReleaseRequestQualifiedID: in.ReleaseRequestQualifiedID, RepoName: strPtrOrNil(in.Repo.RepoName),
		}
		if announce {
			request.RefusalAnnouncedAt = &now
		}
		verdict := newVerdict("", in.CausationID, now, domain.DeploymentFailedEvent{
			ApplicationName: appName, Detail: &reason, EnvironmentID: strPtrOrNil(tier.ID), EnvironmentName: strPtrOrNil(tier.Name),
			FinishedAt: now, ProjectID: strPtrOrNil(in.Repo.ProjectID), RunID: in.RunID,
			Status: "DECLARATION_REFUSED", Version: in.Version,
		})
		if err := domain.InTx(ctx, e.Pool, func(tx pgx.Tx) error {
			q := store.New(tx)
			if o.tried {
				if _, err := q.GetDeploymentRequestByID(ctx, o.requestID); !errors.Is(err, pgx.ErrNoRows) {
					return err // stored by an earlier try, or not known
				}
			}
			o.tried = true
			if _, err := q.InsertDeploymentRequest(ctx, request); err != nil || !announce {
				return err
			}
			return verdict.record(ctx, q)
		}); err != nil {
			e.unstored(in, appName, err)
			e.wait(worker, in, waited, requestNotStored)
			return
		}
		in.state.finished(p)
		e.settleVerdicts(ctx)
	}
	if len(left) > 0 {
		// Only now, so that a refusal that is stored at a later try is said once.
		level := slog.LevelWarn
		if !announce {
			level = slog.LevelInfo // it deploys nothing, at every release: nobody has to act
		}
		e.log().Log(ctx, level, "refusing a release", "application", appName, "version", in.Version, "detail", reason)
	}
	if waited == nil {
		return
	}
	now := time.Now().UTC()
	for _, id := range waited.heldRows {
		_ = store.New(e.Pool).UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
			ID: id, Status: "FAILED", Detail: &reason, FinishedAt: &now,
		})
	}
}

func (e *Engine) designatedTiers(ctx context.Context) ([]store.PdEnvironment, error) {
	envs, err := store.New(e.Pool).ListEnvironments(ctx)
	if err != nil {
		return nil, err
	}
	var out []store.PdEnvironment
	for _, env := range envs {
		if env.Designated {
			out = append(out, env)
		}
	}
	return out, nil
}

func resolveHealthPath(appName string, s spec.Spec) string {
	if s.HealthPath != "" {
		return s.HealthPath
	}
	if len(s.Routes) > 0 {
		return strings.TrimRight(s.Routes[0], "/") + "/q/health/ready"
	}
	seg := strings.TrimPrefix(appName, "qits-")
	if seg == "" {
		seg = appName
	}
	return "/" + seg + "/q/health/ready"
}

func browserHostOf(appName string, s spec.Spec) string {
	if s.Host != "" {
		return s.Host
	}
	if len(s.Routes) == 0 && !s.PublicName && !s.BrowserHostDeclared {
		return ""
	}
	h := strings.TrimPrefix(appName, "qits-")
	if h == "" {
		return appName
	}
	return h
}

func toRequestDTO(r store.PdDeploymentRequest, depStatus *string) DeploymentRequestDTO {
	variants := []string{}
	if r.Variant == nil && r.DeclaredVariants != nil && strings.TrimSpace(*r.DeclaredVariants) != "" {
		for _, v := range strings.Split(*r.DeclaredVariants, ",") {
			if t := strings.TrimSpace(v); t != "" {
				variants = append(variants, t)
			}
		}
	}
	return DeploymentRequestDTO{
		ID:                        r.ID,
		ApplicationName:           r.ApplicationName,
		Variant:                   r.Variant,
		Variants:                  variants,
		Version:                   r.Version,
		EnvironmentID:             r.EnvironmentID,
		PackageName:               r.PackageName,
		Priority:                  r.Priority,
		RepoID:                    r.RepoID,
		RepositoryName:            r.RepoName,
		ProjectID:                 r.ProjectID,
		QualityGate:               r.QualityGate,
		GateDetail:                r.GateDetail,
		DeploymentID:              r.DeploymentID,
		CreatedAt:                 r.CreatedAt.UTC(),
		GateSettledAt:             r.GateSettledAt,
		DeploymentStatus:          depStatus,
		DeployHold:                r.DeployHold,
		ReleaseRequestQualifiedID: r.ReleaseRequestQualifiedID,
		ApprovedBy:                r.ApprovedBy,
		ApprovedAt:                r.ApprovedAt,
		DeclinedBy:                r.DeclinedBy,
		DeclinedAt:                r.DeclinedAt,
	}
}

func deploymentRowToDTO(d store.PdDeployment) reads.DeploymentDTO {
	var retired []string
	if d.RetiredSettings != nil && strings.TrimSpace(*d.RetiredSettings) != "" {
		for _, p := range strings.Split(*d.RetiredSettings, ",") {
			if t := strings.TrimSpace(p); t != "" {
				retired = append(retired, t)
			}
		}
	}
	return reads.DeploymentDTO{
		ID:              d.ID,
		ApplicationName: d.ApplicationName,
		Version:         d.Version,
		CommitSha:       d.CommitSha,
		RunID:           d.RunID,
		Status:          d.Status,
		ContainerName:   d.ContainerName,
		Detail:          d.Detail,
		CreatedAt:       d.CreatedAt.UTC(),
		FinishedAt:      d.FinishedAt,
		RetiredSettings: retired,
	}
}

func imageCarriesTag(imageRef, version string) bool {
	return tagOfImage(imageRef) == version
}

func tagOfImage(imageRef string) string {
	s := imageRef
	if idx := strings.Index(s, "@"); idx > 0 {
		s = s[:idx]
	}
	if lastSlash := strings.LastIndex(s, "/"); lastSlash >= 0 {
		if colon := strings.Index(s[lastSlash+1:], ":"); colon >= 0 {
			return s[lastSlash+1+colon+1:]
		}
		return ""
	}
	if colon := strings.Index(s, ":"); colon >= 0 {
		return s[colon+1:]
	}
	return ""
}

func strPtrOrNil(s string) *string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	cp := strings.TrimSpace(s)
	return &cp
}

func deref(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

var _ = slices.Sort[[]string]

// pullWithRetries is Driver.Pull, again after each of PullRetryDelays while it answers
// PullError (Java pullWithRetries, qits-3261). A daemon's transient error, a containerd snapshot
// race or a registry being redeployed, failed a deployment for good, and nothing ran it again.
// Only the pull is retried, on the deploy worker, before anything has stopped. A missing image
// and a refused credential are answers and return at once. Each retry is one WARN with the error.
// Without again it is tried once: the deployment waits already, and comes back.
func (e *Engine) pullWithRetries(ctx context.Context, serviceName, imageRef string, again bool) swarm.PullResult {
	pr := e.Driver.Pull(ctx, imageRef)
	for retry := 0; again && retry < len(e.PullRetryDelays) && pr.Status == swarm.PullError; retry++ {
		delay := e.PullRetryDelays[retry]
		e.log().Warn(fmt.Sprintf("The pull of %s for %s failed (attempt %d of %d), trying again in %gs: %s",
			imageRef, serviceName, retry+1, len(e.PullRetryDelays)+1, delay.Seconds(), firstLineOf(pr.Detail)))
		select {
		case <-ctx.Done():
			return pr
		case <-time.After(delay):
		}
		pr = e.Driver.Pull(ctx, imageRef)
	}
	return pr
}

// joinLines is a and b on lines of their own, without an empty one.
func joinLines(a, b string) string {
	if a == "" || b == "" {
		return a + b
	}
	return a + "\n" + b
}

func firstLineOf(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}
