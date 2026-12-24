package deploy

import (
	"cmp"
	"context"
	"encoding/json"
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

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/certs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/dbdrops"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/egress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/hostclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projectslugs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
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

// DeploymentRequestDTO matches Java's PdDeploymentRequestDto byte-for-byte.
type DeploymentRequestDTO struct {
	ID                        string     `json:"id"`
	ApplicationName           string     `json:"applicationName"`
	Variant                   *string    `json:"variant"`
	Variants                  []string   `json:"variants"`
	Version                   string     `json:"version"`
	EnvironmentID             *string    `json:"environmentId"`
	EnvironmentName           *string    `json:"environmentName"`
	PackageName               *string    `json:"packageName"`
	Priority                  *string    `json:"priority"`
	RepoID                    *string    `json:"repoId"`
	RepositoryName            *string    `json:"repositoryName"`
	ProjectID                 *string    `json:"-"` // finds the slug
	ProjectSlug               *string    `json:"projectSlug"`
	QualityGate               string     `json:"qualityGate"`
	GateDetail                *string    `json:"gateDetail"`
	DeploymentID              *string    `json:"deploymentId"`
	CreatedAt                 time.Time  `json:"createdAt"`
	GateSettledAt             *time.Time `json:"gateSettledAt"`
	DeploymentStatus          *string    `json:"deploymentStatus"`
	DeployHold                bool       `json:"deployHold"`       // held, for whatever reason
	WaitingEndpoints          []string   `json:"waitingEndpoints"` // the published ports it was held for
	ReleaseRequestQualifiedID *string    `json:"releaseRequestQualifiedId"`
	ApprovedBy                *string    `json:"approvedBy"`
	ApprovedAt                *time.Time `json:"approvedAt"`
	DeclinedBy                *string    `json:"declinedBy"`
	DeclinedAt                *time.Time `json:"declinedAt"`
}

// DeploymentRequestDetailResponse is returned by GET /approve /decline.
type DeploymentRequestDetailResponse struct {
	DeploymentRequest DeploymentRequestDTO `json:"deploymentRequest"`
	Deployment        *reads.DeploymentDTO `json:"deployment"`
}

// ReleaseInput is an internal release announcement queued onto the worker.
type ReleaseInput struct {
	EventID                   string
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
}

type specRetry struct {
	input    ReleaseInput
	heldRows []string
	firstAt  time.Time
	attempts int
	// forVariant: the main file answered and a variant's did not.
	forVariant bool
	// variants are the only ones that wait, by name, since the main application was dealt with; nil
	// is the whole release.
	variants []string
}

// Engine is the single-worker deployment orchestrator matching DeployService.java.
type Engine struct {
	Pool         *db.Pool
	Driver       *swarm.Driver
	Topology     *topology.Service
	Settings     *settings.Service
	HostClaims   *hostclaims.Checker
	SplitCheck   *splitcheck.Checker
	Resources    *resources.Provisioner
	DBDrops      *dbdrops.Service
	Egress       *egress.Service
	PublicClaims *publicclaims.Service
	// PublicIngress is nil where no public ingress can run.
	PublicIngress *publicingress.Service
	Endpoints     *endpoints.Service
	Certs         *certs.Manager
	Announcer     *bus.Announcer
	GitHost       *peers.GitHostClient
	Artifacts     *peers.ArtifactsClient
	Projects      *peers.ProjectsClient
	// ProjectSlugs turns a release's project, named by UUID or slug, into the
	// UUID a request stores; built from Projects when nil.
	ProjectSlugs *projectslugs.Slugs
	// ProjectDirectory finds the project whose names a deployment serves; built from Pool and
	// ProjectSlugs when nil.
	ProjectDirectory *projects.Directory
	Release          *peers.ReleaseClient
	PlatformDomain   string
	ImageRepository  string
	// PullRetryDelays are the waits between the attempts of an image pull that failed with an
	// error (Java qits.deployments.pull-retry-delays, qits-3261): three waits, four attempts. A
	// missing image and a refused credential are answers and are not retried. Nil pulls once.
	PullRetryDelays []time.Duration
	ObserveEvery    time.Duration
	OwedSweepEvery  time.Duration
	HoldSweepEvery  time.Duration
	// DropSweepEvery is how often the retired-database sweep runs; zero runs it only at boot.
	DropSweepEvery time.Duration
	Log            *slog.Logger

	Tips       *ReleaseTips
	Observer   *Observer
	HoldIssues *HoldIssues

	instanceID string
	workCh     chan func(context.Context)
	workerDone chan struct{}
	obsPending atomic.Bool

	retryMu     sync.Mutex
	specRetries map[string]*specRetry
	// heldRedeploys are the redeploys whose spec could not be read yet, by deployment id.
	heldRedeploys map[string]redeployJob

	// owedRetirements are the rename retirements a failed step left, keyed by tier and
	// predecessor; RetryRetirements finishes them on the observation's cadence.
	retireMu        sync.Mutex
	owedRetirements map[string]retirement

	// alignment is touched by the worker alone.
	alignment resolverAlignment
}

// NewEngine wires defaults and internal sub-components.
func NewEngine(e *Engine) *Engine {
	e.instanceID = ids.New().String()
	e.workCh = make(chan func(context.Context), 256)
	e.workerDone = make(chan struct{})
	e.specRetries = map[string]*specRetry{}
	e.heldRedeploys = map[string]redeployJob{}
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
		e.GitHost.SlugOf = e.ProjectDirectory.SlugOf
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
	// Worker goroutine.
	go func() {
		defer close(e.workerDone)
		for {
			select {
			case <-ctx.Done():
				return
			case fn := <-e.workCh:
				// Both can be ready at once, and a stopped process begins nothing.
				if stopping(ctx) {
					return
				}
				fn(ctx)
			}
		}
	}()

	// Startup sweeps.
	e.Enqueue(func(wctx context.Context) {
		left := e.sweepInFlight(wctx)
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
		// Last, since it waits like the interrupted deployment did.
		e.resume(wctx, left)
		if e.Endpoints != nil {
			e.Endpoints.Reconcile(wctx)
		}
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
							e.RetrySpecReads(wctx)
							e.RetryRedeploys(wctx)
							e.SettlePortHolds(wctx)
							e.Observer.ObserveOnce(wctx)
							e.RetryRetirements(wctx)
							if e.Egress != nil {
								e.Egress.Reconcile(wctx)
							}
							if e.PublicClaims != nil {
								e.PublicClaims.CheckRollout(wctx)
							}
							if e.Endpoints != nil {
								e.Endpoints.Reconcile(wctx)
							}
							if e.PublicIngress != nil {
								e.PublicIngress.CheckRollout(wctx)
							}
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

	// Hold issues sweep ticker + nudge loop.
	if e.HoldSweepEvery > 0 {
		go e.HoldIssues.Run(ctx, e.HoldSweepEvery)
	}
}

// Enqueue submits an operation onto the single deploy worker.
func (e *Engine) Enqueue(fn func(context.Context)) {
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
	return ReleaseInput{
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

// Announce queues a manual release announcement onto the worker.
func (e *Engine) Announce(ctx context.Context, in ReleaseInput) {
	e.Enqueue(func(wctx context.Context) {
		e.processRelease(wctx, in, nil)
	})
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
	return e.AnnounceDurably(ctx, ReleaseInput{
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
}

// AnnounceDurably records pd_owed_release first (for bus events), then queues onto the worker.
func (e *Engine) AnnounceDurably(ctx context.Context, in ReleaseInput) error {
	in, err := e.accept(ctx, in)
	if err != nil {
		return err
	}
	e.Enqueue(func(wctx context.Context) {
		e.processRelease(wctx, in, nil)
		e.discharge(wctx, in)
	})
	return nil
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

// discharge settles an owed release that was dealt with, unless it is held. A process that is being
// stopped settles nothing: its context has ended.
func (e *Engine) discharge(ctx context.Context, in ReleaseInput) {
	if in.OwedID == "" || e.isHeldOnSpec(in.ApplicationName) {
		return
	}
	settled := time.Now().UTC()
	outcome := "DISCHARGED"
	_ = store.New(e.Pool).SettleOwedRelease(ctx, store.SettleOwedReleaseParams{
		ID:        in.OwedID,
		SettledAt: &settled,
		Outcome:   &outcome,
	})
}

func (e *Engine) isHeldOnSpec(releasedName string) bool {
	e.retryMu.Lock()
	defer e.retryMu.Unlock()
	_, ok := e.specRetries[releasedName]
	return ok
}

func (e *Engine) holdOnSpec(r *specRetry) {
	e.retryMu.Lock()
	e.specRetries[r.input.ApplicationName] = r
	e.retryMu.Unlock()
}

// takeSpecHold ends the hold of a released name and returns it, or nil.
func (e *Engine) takeSpecHold(releasedName string) *specRetry {
	e.retryMu.Lock()
	defer e.retryMu.Unlock()
	held := e.specRetries[releasedName]
	delete(e.specRetries, releasedName)
	return held
}

func (e *Engine) processRelease(ctx context.Context, in ReleaseInput, heldRows []string) {
	waited := e.takeSpecHold(in.ApplicationName)

	var parsed spec.Spec
	declared := false
	commitSha := ""
	if e.GitHost != nil {
		blob, err := e.GitHost.ReadBlob(ctx, in.Repo, "refs/tags/"+in.Version, ".config/qits/deployments.yml")
		if err != nil {
			e.recordUnreadableSpec(ctx, in, err.Error(), mayAnswerLater(err))
			return
		}
		if blob.Found {
			p, pErr := spec.Parse(blob.Content, ".config/qits/deployments.yml of "+in.ApplicationName)
			if pErr != nil {
				e.recordUnreadableSpec(ctx, in, pErr.Error(), false)
				return
			}
			parsed = p
			declared = true
			commitSha = blob.CommitSha
		} else {
			parsed = spec.Defaults()
		}
	} else {
		parsed = spec.Defaults()
	}

	if !declared && in.Door == DoorReleaseEvent {
		e.refuseUndeclared(ctx, in, heldRows)
		return
	}

	appName := hostclaims.ApplicationName(in.ApplicationName, parsed)
	variants := e.readVariants(ctx, in, appName, parsed, parsed.Variants)
	if e.holdForVariants(ctx, in, appName, variants, waited) {
		return
	}
	if e.Egress != nil {
		e.Egress.Record(ctx, in.Repo, appName, in.Version, "")
	}
	if e.PublicClaims != nil {
		e.PublicClaims.Record(ctx, in.Repo, appName, in.Version, "")
	}

	tiers, err := e.designatedTiers(ctx)
	if err != nil || len(tiers) == 0 {
		return
	}
	envIDs := make([]string, len(tiers))
	for i, t := range tiers {
		envIDs[i] = t.ID
	}
	// The release's repository is the identity the file cannot choose
	// (qits-3259). A variant is checked below, where its main application is known.
	if err := e.checkRepositoryBinding(ctx, appName, "", parsed, in.Repo, ".config/qits/deployments.yml of "+appName); err != nil {
		if stopping(ctx) {
			return // the owed release stays, and the next process asks again
		}
		e.refuseInTiers(ctx, in, appName, tiers, parsed, commitSha, "", "["+err.Error()+"]")
	} else {
		if e.PublicClaims != nil {
			if refusal := e.PublicClaims.CookieRefusal(ctx, appName, in.Version, envIDs); refusal != "" {
				e.recordRefusedRequest(ctx, in, appName, refusal)
				return
			}
		}

		// Only now: the release is known to be of the application's own repository.
		e.recordEndpoints(ctx, in.Repo, appName, in.Version, "", parsed)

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
			e.deployInTier(ctx, in, appName, tier, parsed, commitSha, "")
		}
	}
	e.deployVariants(ctx, in, appName, tiers, variants, nil)
}

// recordEndpoints reads the endpoints.yml of a release beside its deployments.yml, which is s.
func (e *Engine) recordEndpoints(ctx context.Context, repo peers.RepositoryRef, appName, version, variant string, s spec.Spec) {
	if e.Endpoints != nil {
		e.Endpoints.Record(ctx, endpoints.Release{Repo: repo, Application: appName, Version: version, Variant: variant, Publishes: s.Publishes})
	}
}

// queueForTier records the request of a release, and its deployment unless it is held: because the
// release asked for it, or for the ports, which no person has approved.
func (e *Engine) queueForTier(ctx context.Context, in ReleaseInput, appName string, tier store.PdEnvironment, s spec.Spec, commitSha, variant string, ports []endpoints.Undecided) (string, bool) {
	now := time.Now().UTC()
	storedProject := e.storedProjectID(ctx, in.Repo.ProjectID)
	var depID string
	queued := false

	err := domain.InTx(ctx, e.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		gate := "MET"
		var gateDetail *string
		var settledAt *time.Time
		pendingHold := false
		deployHold := in.DeployHold

		if in.DeployHold {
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
				deployHold = len(ports) == 0 // else only the ports are left to approve
			} else {
				gate = "UNMET"
				d := "held for manual approval"
				if in.ReleaseRequestQualifiedID != nil {
					d = "held for manual approval on " + *in.ReleaseRequestQualifiedID
				}
				gateDetail = &d
				pendingHold = true
			}
		} else {
			settledAt = &now
		}

		var depIDPtr *string
		if !pendingHold && gate == "MET" && len(ports) == 0 {
			depID = ids.New().String()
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
			_, err := q.InsertDeployment(ctx, store.InsertDeploymentParams{
				ID:                depID,
				ApplicationName:   appName,
				EnvironmentID:     &tier.ID,
				CommitSha:         strPtrOrNil(commitSha),
				RunID:             in.RunID,
				Status:            "QUEUED",
				CreatedAt:         now,
				CausationID:       in.CausationID,
				Routes:            strPtrOrNil(routesStr),
				UpstreamPort:      &port,
				BrowserHost:       strPtrOrNil(browserHostOf(appName, s)),
				NavigationEntries: navStr,
				ApiDocs:           strPtrOrNil(s.ApiDocs),
				Version:           &in.Version,
				Interrupted:       false,
			})
			if err != nil {
				return err
			}
		}

		var declVariants *string
		if variant == "" && len(s.Variants) > 0 {
			dv := strings.Join(s.Variants, ",")
			declVariants = &dv
		}
		request := store.InsertDeploymentRequestParams{
			ID:                        ids.New().String(),
			CausationID:               in.CausationID,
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
			DeployHold:                deployHold,
			ReleaseRequestQualifiedID: in.ReleaseRequestQualifiedID,
			DeclaredVariants:          declVariants,
			RepoName:                  strPtrOrNil(in.Repo.RepoName),
		}
		if len(ports) > 0 {
			_, err := holdRequest(ctx, q, request, ports)
			return err
		}
		_, err := q.InsertDeploymentRequest(ctx, request)
		return err
	})
	if err != nil {
		e.log().Error("failed queuing deployment", "application", appName, "error", err)
		return "", false
	}

	if queued && e.Announcer != nil {
		envName := tier.Name
		envID := tier.ID
		_ = e.Announcer.DeploymentQueued(causedBy(ctx, in.CausationID), domain.DeploymentQueuedEvent{
			ApplicationName: appName,
			CommitSha:       strPtrOrNil(commitSha),
			DeploymentID:    depID,
			EnvironmentID:   &envID,
			EnvironmentName: &envName,
			ProjectID:       strPtrOrNil(in.Repo.ProjectID),
			QueuedAt:        now,
			RunID:           in.RunID,
			Version:         in.Version,
		})
	}
	if in.DeployHold || queued || len(ports) > 0 {
		e.HoldIssues.Nudge()
	}
	return depID, queued
}

// causedBy is ctx for the events of a row whose causation_id is cause, so each names the event that
// caused it as its parent. A row without one is a rootless deployment. The deploy worker's own
// context names no cause.
func causedBy(ctx context.Context, cause *string) context.Context {
	return httpx.WithCausation(ctx, deref(cause))
}

// executeDeployment deploys one row. projectNamed is the project its release names, by id or slug.
func (e *Engine) executeDeployment(ctx context.Context, depID, appName string, tier store.PdEnvironment, projectNamed, repoID string, s spec.Spec, version, commitSha, variant string) {
	q := store.New(e.Pool)
	row, err := q.GetDeploymentByID(ctx, depID)
	if err != nil || row.Status != "QUEUED" {
		return
	}
	// Every event of one deployment names the same cause, the row's.
	evCtx := causedBy(ctx, row.CausationID)
	now := time.Now().UTC()
	if err := q.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
		ID: depID, Status: "STARTING",
	}); err != nil {
		return
	}
	if e.Announcer != nil {
		envName := tier.Name
		envID := tier.ID
		_ = e.Announcer.DeploymentStarted(evCtx, domain.DeploymentStartedEvent{
			ApplicationName: appName,
			CommitSha:       row.CommitSha,
			DeploymentID:    depID,
			EnvironmentID:   &envID,
			EnvironmentName: &envName,
			RunID:           row.RunID,
			StartedAt:       now,
			Version:         version,
		})
	}

	if len(s.ImageDefaults) > 0 {
		e.log().Warn("image_defaults is retired and ignored (qits-4310): remove it from deployments.yml", "application", appName, "version", version)
	}

	serviceName := domain.WireAlias(tier.Name, appName)
	// failWith settles the row with everything known of the failure and publishes eventDetail,
	// which leaves the log tails out. It does neither once this process is being stopped.
	// It ends with what is to say of the declared endpoints, which fails nothing itself: a port that
	// another service has is why swarm cannot start the task.
	endpointsReport := ""
	failWith := func(status, detail, eventDetail string) {
		detail, eventDetail = joinLines(detail, endpointsReport), joinLines(eventDetail, endpointsReport)
		e.recordFailure(ctx, failedDeployment{row: row, tierName: tier.Name, variant: variant, status: status, detail: detail, event: eventDetail})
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

	if err := e.checkPublicIngress(ctx, row, tier, project, s); err != nil {
		fail("FAILED", "["+err.Error()+"; nothing was changed]")
		return
	}
	if err := e.nameStillServed(ctx, row, tier); err != nil {
		if !e.waitLater(ctx, row, tier, "[waiting until the public ingress has its new table: "+err.Error()+"]") {
			fail("FAILED", "["+err.Error()+"; nothing was changed]")
		}
		return
	}

	// The rename cutover (qits-4310): everything that can refuse a rename is asked first, while
	// nothing has been transferred, provisioned, pulled or stopped.
	predecessor := renamedPredecessorOf(appName, s)
	var rename *renameCutover
	if predecessor != "" {
		var err error
		if rename, err = e.renameOf(ctx, depID, appName, tier, predecessor); err != nil {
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

	if rename != nil {
		rename.project = project
	}
	deploying := endpoints.Deploying{EnvironmentID: tier.ID, Application: appName, Version: version, Project: project.Slug, Publishes: s.Publishes}
	if rename != nil {
		deploying.Predecessor = predecessor
	}
	declared, err := e.declareEndpoints(ctx, deploying)
	if err != nil {
		fail("FAILED", portsUnknown(err))
		return
	}
	// Every path to a deployment comes by here, and nothing has been changed yet: a port that no
	// person has approved is not opened.
	if len(declared.Ports) > 0 {
		held := portRefusal(declared.Ports)
		if held == "" {
			held = e.holdForPorts(ctx, row, declared.Ports)
		}
		fail("FAILED", held)
		return
	}
	endpointsReport = declared.Report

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
	// Volumes under a rename are resolved here, once: a private volume mounts the predecessor's
	// only while the application's own does not exist and the predecessor's does, and a host that
	// cannot answer fails the row rather than guess onto the wrong data.
	var volumeSources map[string]string
	var pinnedVolumes []string
	if predecessor != "" && e.Driver != nil && len(s.Volumes) > 0 {
		var err error
		volumeSources, pinnedVolumes, err = e.Driver.ResolvePrivateVolumes(ctx, swarm.ServiceSpec{
			ApplicationName: appName, RenamedFrom: predecessor, Volumes: s.Volumes,
		})
		if err != nil {
			e.log().Warn("could not resolve the volumes of a renamed application", "application", appName, "error", err)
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
			fail("FAILED", "[resource provisioning failed: "+err.Error()+"]")
			return
		}
	} else if settingsCopy != nil {
		if err := domain.InTx(ctx, e.Pool, settingsCopy); err != nil {
			fail("FAILED", "[could not copy the settings of "+predecessor+": "+err.Error()+"]")
			return
		}
	}

	// 2. Pull image (with stop-first digest pinning).
	imgName := s.Image
	if imgName == "" {
		imgName = appName
	}
	imageRef := fmt.Sprintf("%s/%s/%s:%s", registryHost, e.ImageRepository, imgName, version)
	if e.Driver != nil {
		pr := e.pullWithRetries(ctx, serviceName, imageRef)
		switch pr.Status {
		case swarm.PullImageMissing:
			fail("IMAGE_MISSING", "["+pr.Detail+"]")
			return
		case swarm.PullAuthRefused, swarm.PullError:
			if e.Driver.LocalDigest(ctx, imageRef) == "" {
				fail("FAILED", "[image pull failed: "+pr.Detail+"]")
				return
			}
		case swarm.PullOK:
			if s.UpdateOrder == spec.UpdateOrderStopFirst {
				if digest := e.Driver.LocalDigest(ctx, imageRef); digest != "" {
					imageRef = digest
				}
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
	if err := e.handPublicEndpoints(ctx, &svcSpec, tier, project, s, version); err != nil {
		fail("FAILED", "[the public endpoints could not be read: "+err.Error()+"; nothing was changed]")
		return
	}
	if e.Certs != nil && s.TLS != spec.TLSNone {
		certBind, serial, err := e.Certs.ForDeploy(ctx, appName, serviceName, s.TLS, svcSpec.Access.ServedHosts)
		if err != nil && s.PublicIngress && e.waitForCertificate(ctx, row, tier, err) {
			return
		}
		if err != nil {
			fail("FAILED", err.Error())
			return
		}
		if certBind != nil {
			resBindings = append(resBindings, *certBind)
		}
		svcSpec.CertificateSerial = serial
	}
	// Read before the update rewrites the label: a deployment that leaves tls: own drops its own
	// certificate once it is live (qits-3417).
	replacesOwn := e.Certs != nil && s.TLS != spec.TLSOwn && e.Certs.HoldsOwn(ctx, serviceName)

	// 5. Public claim table.
	if s.PublicName && e.PublicClaims != nil {
		if tbl, err := e.PublicClaims.Current(ctx); err == nil {
			envTbl := publicclaims.ForEnvironment(tbl, tier.Name)
			raw, _ := json.Marshal(envTbl)
			svcSpec.PublicClaimTableJSON = string(raw)
			svcSpec.PublicClaimDigest = publicclaims.Digest(envTbl)
		}
	}

	svcSpec.DeploymentID = depID
	svcSpec.ImageRef = imageRef
	svcSpec.TakesOverPredecessor = rename != nil && rename.live
	svcSpec.PrivateVolumeSources = volumeSources
	svcSpec.Routing = swarm.RouteLabels{
		Hosts:        hosts,
		Routes:       s.Routes,
		UpstreamPort: s.UpstreamPort,
		ApiDocs:      s.ApiDocs,
		Navigation:   s.Navigation,
	}
	svcSpec.Resources = resBindings
	// Every declared resource was provisioned and the certificate fetched, so a resource key the
	// service still carries beyond these is a leftover the update removes (qits-5000).
	svcSpec.ResourcesComplete = e.Resources != nil || len(s.Resources) == 0

	_ = q.UpdateDeploymentContainerName(ctx, store.UpdateDeploymentContainerNameParams{
		ID: depID, ContainerName: &serviceName,
	})

	// A release that would change nothing but its deployment id and commit keeps the running task
	// (qits-4730): the same image by digest and the same spec otherwise. A rename that takes over a
	// live predecessor always applies.
	keptDetail := ""
	if e.Driver != nil && (rename == nil || !rename.live) {
		if previous, kept := e.Driver.KeepRunning(ctx, svcSpec); kept {
			keptDetail = "[image unchanged since " + e.versionOfDeployment(ctx, previous) + "; task kept]"
		}
	}

	if e.Driver != nil && keptDetail == "" {
		if why := e.portsStillApproved(ctx, row, deploying); why != "" {
			fail("FAILED", why)
			return
		}
		// A failed update that swarm rolls back, or a predecessor put back, has its ports again.
		defer e.closeRefusedPorts(ctx)
		if svcSpec.PlacementNetwork != "" {
			_ = e.Driver.EnsureNetwork(ctx, topology.NetworkInfo{Name: svcSpec.PlacementNetwork, EnvironmentID: tier.ID})
		}
		// A live predecessor the successor cannot start beside is stopped first: the successor is
		// stop-first, publishes a host port, or mounts the predecessor's private volume.
		stopOld := rename != nil && rename.live &&
			(s.UpdateOrder == spec.UpdateOrderStopFirst || len(pinnedVolumes) > 0 || len(s.Publishes) > 0)
		if stopOld {
			e.stopPredecessor(ctx, appName, serviceName, tier, s, rename, pinnedVolumes)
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
		outcome, err := e.Driver.Apply(ctx, svcSpec)
		if err != nil {
			refused := "apply failed: " + err.Error()
			conv := swarm.ConvergeResult{Detail: refused, Event: refused}
			if stopping(ctx) {
				settle("FAILED", "", conv) // leaves the row to the next process
				return
			}
			restored := ""
			switch {
			case stopOld:
				restored = e.restorePredecessor(ctx, tier, s, rename, resBindings, serviceName)
			case e.Driver.IsResolver(appName) && e.Driver.ServiceGone(ctx, serviceName):
				// A recreate that removed the resolver and could not create it again.
				restored = e.rollBackResolver(ctx, tier, svcSpec, restore, version)
			}
			settle("FAILED", restored, conv)
			return
		}
		if outcome == swarm.ApplyHandedOff {
			// Self-deployment: the row stays STARTING for the successor's SweepInFlight.
			row.ContainerName = &serviceName
			e.awaitReplacement(ctx, row)
			return
		}
		conv := e.Driver.AwaitConverged(ctx, svcSpec, timeout)
		if conv.Status != swarm.ConvergeHealthy {
			if stopping(ctx) {
				settle("FAILED", "", conv) // leaves the row to the next process
				return
			}
			if stopOld {
				// The predecessor was stopped for this successor, so nothing serves the place.
				settle("FAILED", e.restorePredecessor(ctx, tier, s, rename, resBindings, serviceName), conv)
				return
			}
			if conv.Status == swarm.ConvergeRolledBack {
				settle("ROLLED_BACK", "", conv)
				return
			}
			restored := ""
			if e.Driver.IsResolver(appName) {
				restored = e.rollBackResolver(ctx, tier, svcSpec, restore, version)
			}
			settle("FAILED", restored, conv)
			return
		}
	}

	// 6. Cutover to ACTIVE!
	fin := time.Now().UTC()
	wctx, written := outlivingStop(ctx)
	err = domain.InTx(wctx, e.Pool, func(tx pgx.Tx) error {
		tq := store.New(tx)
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
		return tq.UpdateDeploymentStatus(wctx, store.UpdateDeploymentStatusParams{
			ID: depID, Status: "ACTIVE", Detail: strPtrOrNil(joinLines(keptDetail, endpointsReport)), FinishedAt: &fin,
		})
	})
	written()
	if err != nil {
		e.log().Error("could not record a deployment as ACTIVE", "application", appName, "deployment", depID, "error", err)
		if stopping(ctx) {
			return // the next process adopts the row and announces it
		}
	}
	if e.Announcer != nil {
		envName := tier.Name
		envID := tier.ID
		if s.RenamedFrom != "" {
			_ = e.Announcer.DeploymentActive(evCtx, domain.DeploymentActiveEvent{
				ApplicationName: s.RenamedFrom,
				DeploymentID:    depID,
				Endpoints:       []domain.DeploymentEndpointEvent{},
				EnvironmentID:   &envID,
				EnvironmentName: &envName,
				Exposure:        string(s.Exposure),
				FinishedAt:      fin,
				Navigation:      []domain.NavigationEntryEvent{},
			})
		}
		e.announceActive(evCtx, depID, appName, tier, s, version, commitSha, variant, serviceName, row.RunID, fin)
	}
	if e.Certs != nil && s.TLS != spec.TLSOwn {
		e.Certs.AfterDeploy(ctx, appName, serviceName, replacesOwn)
	}
	// Only now, once live: a rollback to the previous version must still find its client.
	if e.Resources != nil && !declaresIdpClient(resolved) {
		e.retireUndeclaredIdpClient(ctx, appName, tier.Name)
	}
	// ...and then the predecessor itself, every step after the frames.
	e.retireAfterCutover(ctx, tier, appName, predecessor, serviceName, rename)
	e.settleEndpoints(ctx)
	if e.Egress != nil {
		e.Egress.Reconcile(ctx)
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
	if e.Certs != nil && s.TLS != spec.TLSNone {
		svcSpec.Access.ServedHosts = e.Certs.ServedHosts(project, tier.Name, browserHostOf(appName, s))
		if s.PublicIngress {
			svcSpec.Access.ServedHosts = []string{publicingress.CertificateName(e.PlatformDomain)}
		}
	}
	svcSpec.ExtraEnv, svcSpec.SecretEnvKeys = e.settingsFor(ctx, appName, tier.Name)
	for _, k := range []string{domain.EnvPublicEndpointTable, domain.EnvPublicEndpointHost, domain.EnvPublicEndpointPort} {
		delete(svcSpec.ExtraEnv, k) // refused as settings, but one may be from before
	}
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

// versionOfDeployment is the version deployment id released, else its id.
func (e *Engine) versionOfDeployment(ctx context.Context, id string) string {
	if row, err := store.New(e.Pool).GetDeploymentByID(ctx, id); err == nil && deref(row.Version) != "" {
		return *row.Version
	}
	return "deployment " + id
}

// settingsFor is a place's settings as environment variables, and the keys flagged secret.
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
		digest = publicclaims.TrustAnchorsDigest(pem)
	}
	return pem, digest
}

func (e *Engine) announceActive(ctx context.Context, depID, appName string, tier store.PdEnvironment, s spec.Spec, version, commitSha, variant, serviceName string, runID *string, fin time.Time) {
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
	envID, envName := tier.ID, tier.Name
	_ = e.Announcer.DeploymentActive(ctx, domain.DeploymentActiveEvent{
		ApiDocsPath:     strPtrOrNil(s.ApiDocs),
		ApplicationName: appName,
		BrowserHost:     strPtrOrNil(browserHostOf(appName, s)),
		CommitSha:       strPtrOrNil(commitSha),
		ContainerName:   serviceName,
		DeploymentID:    depID,
		Endpoints:       endpoints,
		EnvironmentID:   &envID,
		EnvironmentName: &envName,
		Exposure:        string(s.Exposure),
		FinishedAt:      fin,
		Ingress:         ingressPtr,
		Navigation:      nav,
		PublicName:      pubPtr,
		RunID:           runID,
		Variant:         strPtrOrNil(variant),
		Version:         strPtrOrNil(version),
	})
}

// SweepHeldSpecReads settles orphaned SPEC_UNREADABLE rows at startup.
func (e *Engine) SweepHeldSpecReads(ctx context.Context) {
	q := store.New(e.Pool)
	held, err := q.ListHeldSpecDeployments(ctx)
	if err != nil {
		return
	}
	now := time.Now().UTC()
	for _, r := range held {
		if e.isHeldOnSpec(r.ApplicationName) {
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
		st := "FAILED"
		if superseded {
			st = "SUPERSEDED"
		}
		_ = q.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
			ID: r.ID, Status: st, Detail: r.Detail, FinishedAt: &now,
		})
	}
}

// RetrySpecReads re-attempts temporarily unreadable specs held in memory.
func (e *Engine) RetrySpecReads(ctx context.Context) {
	e.retryMu.Lock()
	items := make([]*specRetry, 0, len(e.specRetries))
	for _, it := range e.specRetries {
		items = append(items, it)
	}
	e.retryMu.Unlock()

	for _, it := range items {
		if len(it.variants) > 0 {
			e.deployOwedVariants(ctx, it.input, it.variants, it.variants)
			e.discharge(ctx, it.input)
			continue
		}
		if !it.forVariant && time.Since(it.firstAt) > SpecRetryDeadline {
			e.retryMu.Lock()
			delete(e.specRetries, it.input.ApplicationName)
			e.retryMu.Unlock()
			now := time.Now().UTC()
			for _, id := range it.heldRows {
				_ = store.New(e.Pool).UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
					ID: id, Status: "FAILED", FinishedAt: &now,
				})
			}
			continue
		}
		e.processRelease(ctx, it.input, it.heldRows)
		e.discharge(ctx, it.input)
	}
}

// OwedReleaseSweep replays orphaned pd_owed_release entries.
func (e *Engine) OwedReleaseSweep(ctx context.Context) {
	q := store.New(e.Pool)
	orphans, err := q.ListOrphanedOwedReleases(ctx, &e.instanceID)
	if err != nil {
		return
	}
	now := time.Now().UTC()
	for _, o := range orphans {
		in := ReleaseInput{
			EventID:                   o.EventID,
			RunID:                     o.RunID,
			Repo:                      peers.RepositoryRef{RepoID: deref(o.RepoID), ProjectID: deref(o.ProjectID), RepoName: deref(o.RepoName)},
			ApplicationName:           o.ApplicationName,
			Version:                   o.Version,
			PackageName:               o.PackageName,
			Priority:                  o.Priority,
			DeployHold:                o.DeployHold,
			ReleaseRequestQualifiedID: o.ReleaseRequestQualifiedID,
			CausationID:               o.CausationID,
			Door:                      DoorReleaseEvent,
		}
		if o.Attempts >= MaxOwedAttempts {
			out := "EXHAUSTED"
			_ = q.SettleOwedRelease(ctx, store.SettleOwedReleaseParams{ID: o.ID, SettledAt: &now, Outcome: &out})
			continue
		}
		total, _ := q.CountRequestsForAppVersion(ctx, store.CountRequestsForAppVersionParams{
			ApplicationName: o.ApplicationName, Version: o.Version,
		})
		decided, _ := q.CountDecidedRequestsForAppVersion(ctx, store.CountDecidedRequestsForAppVersionParams{
			ApplicationName: o.ApplicationName, Version: o.Version,
		})
		if total > 0 && decided > 0 {
			out := "ALREADY_REQUESTED"
			owed, err := e.variantsWithoutRequest(ctx, o)
			if err != nil {
				continue // the next sweep asks again
			}
			if len(owed) > 0 {
				tip, err := e.Tips.IsTip(ctx, o.ApplicationName, o.Version)
				if err != nil {
					continue
				}
				if tip {
					if in, err = e.accept(ctx, in); err == nil {
						e.deployOwedVariants(ctx, in, owed, nil)
						e.discharge(ctx, in)
					}
					continue
				}
				out = "SUPERSEDED"
			}
			_ = q.SettleOwedRelease(ctx, store.SettleOwedReleaseParams{ID: o.ID, SettledAt: &now, Outcome: &out})
			continue
		}
		var ok bool
		if total > 0 {
			ok, _ = e.Tips.Reclaim(ctx, o.ApplicationName, o.Version)
		} else {
			ok, _ = e.Tips.Claim(ctx, o.ApplicationName, o.Version)
		}
		if !ok {
			out := "SUPERSEDED"
			_ = q.SettleOwedRelease(ctx, store.SettleOwedReleaseParams{ID: o.ID, SettledAt: &now, Outcome: &out})
			continue
		}
		_ = e.AnnounceDurably(ctx, in)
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
	services, ok := e.Driver.LabelledServices(ctx)
	if !ok {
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
	services, ok := e.Driver.LabelledServices(ctx)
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

// AnnounceAdopted emits DeploymentActive from a deployment row's stored routing snapshot and the
// access read off its live service.
func (e *Engine) AnnounceAdopted(ctx context.Context, row store.PdDeployment, access liveAccess, at time.Time) {
	if e.Announcer == nil || row.UpstreamPort == nil || row.ContainerName == nil {
		return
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
	_ = e.Announcer.DeploymentActive(causedBy(ctx, row.CausationID), domain.DeploymentActiveEvent{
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
		Version:         row.Version,
	})
}

// --- Deployment Request REST Operations ---

// ListRequests implements GET /deployments/api/deployment-requests.
func (e *Engine) ListRequests(ctx context.Context, envID, appName, projectID, repoID, version string, includeVariants bool) ([]DeploymentRequestDTO, error) {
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
		// Rows stored under the slug (before qits-4310, or while qits-projects
		// could not be read) list under the UUID too, and the other way round.
		forms := []string{projectID}
		if e.ProjectSlugs != nil {
			forms = e.ProjectSlugs.FormsOf(ctx, projectID)
		}
		// The project events know both forms while qits-projects does not answer.
		slugs, sErr := q.ProjectSlugs(ctx)
		if sErr != nil {
			return nil, sErr
		}
		if slug := slugs[projectID]; slug != "" {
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
	default:
		return nil, domain.BadRequest("one of environmentId, projectId or the repoId/version pair is required")
	}
	if err != nil {
		return nil, err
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
		out = append(out, e.named(ctx, toRequestDTO(r, st), names))
	}
	return out, nil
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
	slug := ""
	if e.ProjectSlugs != nil && dto.ProjectID != nil {
		slug = e.ProjectSlugs.SlugOf(ctx, *dto.ProjectID)
	}
	dto.ProjectSlug = strPtrOrNil(cmp.Or(slug, names.projects[project]))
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
	return DeploymentRequestDetailResponse{
		DeploymentRequest: e.named(ctx, toRequestDTO(r, depStatus), names),
		Deployment:        depDTO,
	}, nil
}

// ApproveRequest implements POST /deployments/api/deployment-requests/{id}/approve.
func (e *Engine) ApproveRequest(ctx context.Context, id string, by Decider) (DeploymentRequestDetailResponse, error) {
	actor := by.name()
	q := store.New(e.Pool)
	r, err := q.GetDeploymentRequestByID(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return DeploymentRequestDetailResponse{}, domain.NotFound("No deployment request " + id)
	}
	if err != nil {
		return DeploymentRequestDetailResponse{}, err
	}
	if err := requireHeld(r, "approve"); err != nil {
		return DeploymentRequestDetailResponse{}, err
	}
	if err := e.requirePerson(ctx, r, by, "approve"); err != nil {
		return DeploymentRequestDetailResponse{}, err
	}
	isTip := true
	if r.ReplacesDeploymentID != nil { // a held redeploy or rollback, whose version may be an older one
		replaced, err := q.GetDeploymentByID(ctx, *r.ReplacesDeploymentID)
		if err != nil {
			return DeploymentRequestDetailResponse{}, err
		}
		if replaced.Status != "ACTIVE" {
			return DeploymentRequestDetailResponse{}, domain.Conflict(fmt.Sprintf("The deployment %s, which the request %s was to replace, is %s by now: ask for the redeploy or rollback again", replaced.ID, id, replaced.Status))
		}
	} else if isTip, err = e.Tips.IsTip(ctx, r.ApplicationName, r.Version); err != nil {
		return DeploymentRequestDetailResponse{}, err
	}
	if !isTip {
		return DeploymentRequestDetailResponse{}, domain.Conflict(fmt.Sprintf("%s@%s is no longer the newest release of %s, so approving it would be a rollback", r.ApplicationName, r.Version, r.ApplicationName))
	}
	if r.RepoID == nil || *r.RepoID == "" {
		return DeploymentRequestDetailResponse{}, domain.Conflict(fmt.Sprintf("The deployment request %s names no repository to read the spec of", id))
	}
	if r.EnvironmentID == nil {
		return DeploymentRequestDetailResponse{}, domain.Conflict(fmt.Sprintf("The deployment request %s names a tier that no longer exists", id))
	}
	tier, err := q.GetEnvironmentByID(ctx, *r.EnvironmentID)
	if errors.Is(err, pgx.ErrNoRows) {
		return DeploymentRequestDetailResponse{}, domain.Conflict(fmt.Sprintf("The deployment request %s names a tier that no longer exists", id))
	}
	if err != nil {
		return DeploymentRequestDetailResponse{}, err
	}

	parsed := spec.Defaults()
	commitSha := ""
	if e.GitHost != nil {
		s, sha, found, err := e.releasedSpec(ctx, r, r.Version)
		if err != nil {
			return DeploymentRequestDetailResponse{}, domain.BadGateway(fmt.Sprintf("could not read the spec of %s@%s to deploy it: %v", r.ApplicationName, r.Version, err))
		}
		if found {
			parsed, commitSha = s, sha
		}
	}
	// The repository binding again (qits-3259): it may have moved while the
	// request was held. The volume rules were checked when it was released.
	if conflict := e.bindingConflict(ctx, r.ApplicationName, peers.RepositoryRef{
		RepoID: deref(r.RepoID), ProjectID: deref(r.ProjectID), RepoName: deref(r.RepoName),
	}); conflict != "" {
		return DeploymentRequestDetailResponse{}, domain.Conflict(fmt.Sprintf("The deployment request %s cannot be approved: %s of %s@%s: %s", id, ".config/qits/deployments.yml", r.ApplicationName, r.Version, conflict))
	}

	now := time.Now().UTC()
	depID := ids.New().String()
	var depRow store.PdDeployment
	err = domain.InTx(ctx, e.Pool, func(tx pgx.Tx) error {
		tq := store.New(tx)
		locked, err := tq.GetDeploymentRequestByIDForUpdate(ctx, id)
		if err != nil {
			return err
		}
		if err := requireHeld(locked, "approve"); err != nil {
			return err
		}
		if by.Person {
			// The ports the request names and no other: what else the deployment would open holds it again.
			if err := endpoints.Approve(ctx, tq, locked.WaitingEndpoints, actor); err != nil {
				return err
			}
		}
		port := int32(parsed.UpstreamPort)
		if port <= 0 {
			port = domain.DefaultUpstreamPort
		}
		depRow, err = tq.InsertDeployment(ctx, store.InsertDeploymentParams{
			ID:              depID,
			ApplicationName: locked.ApplicationName,
			EnvironmentID:   locked.EnvironmentID,
			CommitSha:       strPtrOrNil(commitSha),
			Status:          "QUEUED",
			CreatedAt:       now,
			CausationID:     locked.CausationID,
			Routes:          strPtrOrNil(strings.Join(parsed.Routes, ",")),
			UpstreamPort:    &port,
			BrowserHost:     strPtrOrNil(browserHostOf(locked.ApplicationName, parsed)),
			ApiDocs:         strPtrOrNil(parsed.ApiDocs),
			Version:         &locked.Version,
		})
		if err != nil {
			return err
		}
		detail := "approved by " + actor
		return tq.ApproveDeploymentRequestRow(ctx, store.ApproveDeploymentRequestRowParams{
			ID:            locked.ID,
			GateDetail:    &detail,
			GateSettledAt: &now,
			ApprovedBy:    &actor,
			DeploymentID:  &depID,
		})
	})
	if err != nil {
		return DeploymentRequestDetailResponse{}, err
	}

	if e.Announcer != nil {
		envID, envName := tier.ID, tier.Name
		_ = e.Announcer.DeploymentQueued(causedBy(ctx, r.CausationID), domain.DeploymentQueuedEvent{
			ApplicationName: r.ApplicationName,
			CommitSha:       strPtrOrNil(commitSha),
			DeploymentID:    depID,
			EnvironmentID:   &envID,
			EnvironmentName: &envName,
			ProjectID:       r.ProjectID,
			QueuedAt:        now,
			Version:         r.Version,
		})
	}
	res, err := e.GetRequest(ctx, id)
	if err != nil {
		return DeploymentRequestDetailResponse{}, err
	}
	e.Enqueue(func(wctx context.Context) {
		e.recordEndpoints(wctx, peers.RepositoryRef{RepoID: deref(r.RepoID), ProjectID: deref(r.ProjectID), RepoName: deref(r.RepoName)}, r.ApplicationName, r.Version, deref(r.Variant), parsed)
		e.executeDeployment(wctx, depID, r.ApplicationName, tier, deref(r.ProjectID), deref(r.RepoID), parsed, r.Version, commitSha, deref(r.Variant))
	})
	e.HoldIssues.Nudge()
	_ = depRow
	return res, nil
}

// DeclineRequest implements POST /deployments/api/deployment-requests/{id}/decline.
//
// It says no to the deployment, not to a port the request waits for: the next release that publishes
// the port waits for a person again. Refusing the endpoint is the lasting answer.
func (e *Engine) DeclineRequest(ctx context.Context, id, note string, by Decider) (DeploymentRequestDetailResponse, error) {
	actor := by.name()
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
		if err := e.requirePerson(ctx, target, by, "decline"); err != nil {
			return err
		}
		toSettle := []store.PdDeploymentRequest{target}
		// The other applications of a release that was not held for approval are deployed already.
		if target.DeployHold && target.ReleaseRequestQualifiedID != nil && *target.ReleaseRequestQualifiedID != "" {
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
	if !r.DeployHold && r.WaitingEndpoints == nil {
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

func (e *Engine) recordUnreadableSpec(ctx context.Context, in ReleaseInput, msg string, retryable bool) {
	if stopping(ctx) {
		return // the owed release stays, and the next process reads the file again
	}
	if !retryable {
		e.recordRefusedRequest(ctx, in, in.ApplicationName, "[deployment spec unreadable: "+msg+"]")
		return
	}
	tiers, _ := e.designatedTiers(ctx)
	rows := e.recordHeldRows(ctx, in, in.ApplicationName, tiers, "[deployment spec unreadable: "+msg+"]")
	e.holdOnSpec(&specRetry{input: in, heldRows: rows, firstAt: time.Now().UTC(), attempts: 1})
}

// recordHeldRows records in each tier that an application waits for a file of its release.
func (e *Engine) recordHeldRows(ctx context.Context, in ReleaseInput, appName string, tiers []store.PdEnvironment, detail string) []string {
	var heldIDs []string
	now := time.Now().UTC()
	for _, t := range tiers {
		id := ids.New().String()
		_, err := store.New(e.Pool).InsertDeployment(ctx, store.InsertDeploymentParams{
			ID: id, ApplicationName: appName, EnvironmentID: &t.ID,
			RunID: in.RunID, Status: "SPEC_UNREADABLE", Detail: &detail,
			CreatedAt: now, CausationID: in.CausationID, Version: &in.Version,
		})
		if err == nil {
			heldIDs = append(heldIDs, id)
		}
	}
	return heldIDs
}

func (e *Engine) recordRefusedRequest(ctx context.Context, in ReleaseInput, appName, reason string) {
	if stopping(ctx) {
		return // what refused it may be this process's own end; the next one asks again
	}
	ctx, done := outlivingStop(ctx)
	defer done()
	now := time.Now().UTC()
	tiers, _ := e.designatedTiers(ctx)
	var envID *string
	var envName *string
	if len(tiers) > 0 {
		id, n := tiers[0].ID, tiers[0].Name
		envID, envName = &id, &n
	}
	_, _ = store.New(e.Pool).InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
		ID: ids.New().String(), CausationID: in.CausationID, ApplicationName: appName, Version: in.Version,
		EnvironmentID: envID, PackageName: in.PackageName, RepoID: strPtrOrNil(in.Repo.RepoID),
		ProjectID: strPtrOrNil(e.storedProjectID(ctx, in.Repo.ProjectID)), QualityGate: "UNMET", GateDetail: &reason,
		CreatedAt: now, GateSettledAt: &now, Priority: in.Priority, DeployHold: in.DeployHold,
		ReleaseRequestQualifiedID: in.ReleaseRequestQualifiedID, RepoName: strPtrOrNil(in.Repo.RepoName),
		RefusalAnnouncedAt: &now,
	})
	if e.Announcer != nil {
		_ = e.Announcer.DeploymentFailed(causedBy(ctx, in.CausationID), domain.DeploymentFailedEvent{
			ApplicationName: appName, Detail: &reason, EnvironmentID: envID, EnvironmentName: envName,
			FinishedAt: now, ProjectID: strPtrOrNil(in.Repo.ProjectID), RunID: in.RunID,
			Status: "DECLARATION_REFUSED", Version: in.Version,
		})
	}
}

func (e *Engine) refuseUndeclared(ctx context.Context, in ReleaseInput, heldRows []string) {
	now := time.Now().UTC()
	tiers, _ := e.designatedTiers(ctx)
	var envID *string
	if len(tiers) > 0 {
		id := tiers[0].ID
		envID = &id
	}
	reason := "repository declares no .config/qits/deployments.yml"
	_, _ = store.New(e.Pool).InsertDeploymentRequest(ctx, store.InsertDeploymentRequestParams{
		ID: ids.New().String(), CausationID: in.CausationID, ApplicationName: in.ApplicationName, Version: in.Version,
		EnvironmentID: envID, PackageName: in.PackageName, RepoID: strPtrOrNil(in.Repo.RepoID),
		ProjectID: strPtrOrNil(e.storedProjectID(ctx, in.Repo.ProjectID)), QualityGate: "UNMET", GateDetail: &reason,
		CreatedAt: now, GateSettledAt: &now, Priority: in.Priority, DeployHold: in.DeployHold,
		ReleaseRequestQualifiedID: in.ReleaseRequestQualifiedID, RepoName: strPtrOrNil(in.Repo.RepoName),
	})
	for _, id := range heldRows {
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
		DeployHold:                r.DeployHold || r.WaitingEndpoints != nil,
		WaitingEndpoints:          append([]string{}, r.WaitingEndpoints...),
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
		ApplicationID:   domain.ApplicationKeyOf(d.EnvironmentID, d.ApplicationName),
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
func (e *Engine) pullWithRetries(ctx context.Context, serviceName, imageRef string) swarm.PullResult {
	pr := e.Driver.Pull(ctx, imageRef)
	for retry := 0; retry < len(e.PullRetryDelays) && pr.Status == swarm.PullError; retry++ {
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
