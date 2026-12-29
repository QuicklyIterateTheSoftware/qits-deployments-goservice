package deploy

// The rename cutover (qits-4310, Java qits-1399): a spec that declares `renamed_from: P`,
// deployed while P is deployed in the same tier, takes P's place and retires it. There are no
// database moves: a rename keeps every database name, and one that would change a name is
// refused before anything stops.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/topology"
)

// selfRenameRefusal is the row detail of a deployer whose spec declares renamed_from (Java
// DeploymentDriver.selfRenameRefusal).
func selfRenameRefusal(applicationName, renamedFrom string) string {
	return applicationName + " is this deployer's own service and its spec declares renamed_from: " + renamedFrom +
		" — a rename cutover would have to retire the service the deployer answers on, so renaming the deployer stays a manual operation; remove renamed_from and do it by hand"
}

// deployerRenamedRefusal is the row detail of an application whose spec renames the running deployer.
func deployerRenamedRefusal(applicationName, renamedFrom string) string {
	return "the spec of " + applicationName + " declares renamed_from: " + renamedFrom + ", which is this deployer's own service" +
		" — a rename cutover would have to retire the service the deployer answers on, so renaming the deployer stays a manual operation; remove renamed_from and do it by hand"
}

// renamedPredecessorOf is the declared predecessor, or "" when the spec declares none or names
// the application itself.
func renamedPredecessorOf(appName string, s spec.Spec) string {
	from := strings.TrimSpace(s.RenamedFrom)
	if from == "" || from == appName {
		return ""
	}
	return from
}

// predecessorRow is the row that speaks for a renamed predecessor, of its rows newest first, and
// whether that row says the place is still deployed. A refused, held or failed deployment on top
// does not hide the one below it that still runs (deployedRows). Without one it is the newest row
// that got a container, and the newest of all when none did. rows is not empty.
func predecessorRow(rows []store.PdDeployment) (row store.PdDeployment, deployed bool) {
	live := deployedRows(rows)
	for _, r := range rows {
		if live[r.ID] {
			return r, true
		}
	}
	for _, r := range rows {
		if strings.TrimSpace(deref(r.ContainerName)) != "" {
			return r, false
		}
	}
	return rows[0], false
}

// renameCutover is a rename whose predecessor is still deployed in this tier: ACTIVE (live) or
// SCALED_TO_ZERO (a shell). nil for every other deployment, which runs the path it always ran.
type renameCutover struct {
	predecessor string
	// live: the predecessor's row is ACTIVE, so its service serves and the order of the
	// swap matters. A SCALED_TO_ZERO shell is an ordinary deployment followed by the retirement.
	live bool
	// row is the predecessor's deployed row (predecessorRow): the one the retirement settles and,
	// when live, the last ACTIVE deployment a failed stop-first swap restores.
	row store.PdDeployment
	// service is the name the runtime holds the predecessor under.
	service string
	// project is the successor's: a rename stays in its repository, so in its project.
	project domain.Project
	// firstDeploy: the successor has never been live in this tier, so it takes the settings.
	firstDeploy bool
}

func (r *renameCutover) version() string { return deref(r.row.Version) }

// renameOf reads the predecessor's deployed row in this tier, once, before anything moves.
func (e *Engine) renameOf(ctx context.Context, depID, appName string, tier store.PdEnvironment, predecessor string) (*renameCutover, error) {
	q := store.New(e.Pool)
	rows, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
		ApplicationName: predecessor, EnvironmentID: &tier.ID,
	})
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	pred, deployed := predecessorRow(rows)
	if !deployed {
		return nil, nil
	}
	own, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
		ApplicationName: appName, EnvironmentID: &tier.ID,
	})
	if err != nil {
		return nil, err
	}
	// Java asked whether this is the successor's only row. A rename refused before it went live
	// (a changed database name, a host that could not answer about a volume) leaves a FAILED row,
	// and the fixed release after it would then never take the settings. So the question is
	// whether the successor has ever been live here: only a live successor was configured since.
	first := true
	for _, r := range own {
		if r.ID == depID {
			continue
		}
		switch r.Status {
		case "ACTIVE", "SCALED_TO_ZERO", "DECOMMISSIONED", "GONE":
			first = false
		}
	}
	return &renameCutover{
		predecessor: predecessor,
		live:        pred.Status == "ACTIVE",
		row:         pred,
		service:     serviceOf(rows, tier.Name, predecessor),
		firstDeploy: first,
	}, nil
}

// isOwnService reports whether serviceName is the service this deployer runs as. Docker decides.
// While it does not answer, the name this process was started under still says yes, but no other
// name says no: the answer is then an error, and nothing that stops the service may go on.
func (e *Engine) isOwnService(ctx context.Context, serviceName string) (bool, error) {
	if e.Driver == nil {
		return false, nil
	}
	own, err := e.Driver.IsSelf(ctx, serviceName)
	if err != nil {
		tier, app := strings.TrimSpace(os.Getenv(domain.EnvEnvironment)), strings.TrimSpace(os.Getenv(domain.EnvApplication))
		if tier != "" && app != "" && serviceName == domain.WireAlias(tier, app) {
			return true, nil
		}
	}
	return own, err
}

// refuseOwnService is the answer to a caller whose request would stop serviceName: 409 with why
// when it is the deployer's own service, 502 while that cannot be told, and nil for any other.
func (e *Engine) refuseOwnService(ctx context.Context, serviceName, why string) error {
	switch own, err := e.isOwnService(ctx, serviceName); {
	case err != nil:
		return domain.BadGateway(fmt.Sprintf("%s may be this deployer's own service, so nothing was done: %v; try again", serviceName, err))
	case own:
		return domain.Conflict(why)
	}
	return nil
}

// deployerNames are the names the deployer is known to be deployed under: the live one, and the one
// it had before, which older rows and requests still carry.
var deployerNames = []string{"qits-deployments-goservice", "qits-deployments"}

// isDeployer reports whether appName in tier envID is this deployer. The known names and the one it
// was started with decide without docker, so a docker that does not answer lets none of them
// through. Docker is asked for any other name. While it does not answer that one, the answer is no:
// a start or a redeploy goes on, and swarm.Driver.Apply decides again before it touches a service.
func (e *Engine) isDeployer(ctx context.Context, appName string, envID *string) bool {
	if slices.Contains(deployerNames, appName) || appName == strings.TrimSpace(os.Getenv(domain.EnvApplication)) {
		return true
	}
	if envID == nil {
		return false
	}
	q := store.New(e.Pool)
	tier, err := q.GetEnvironmentByID(ctx, *envID)
	if err != nil {
		return false
	}
	rows, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
		ApplicationName: appName, EnvironmentID: envID,
	})
	if err != nil {
		return false
	}
	own, _ := e.isOwnService(ctx, serviceOf(rows, tier.Name, appName))
	return own
}

// stopPredecessor is the stop-old half of a live swap: the predecessor's service goes before the
// successor's is created, because the successor binds what the predecessor holds (a published
// port or its private volume) or asked never to run beside its old self (stop-first). The image
// was pulled already, so the gap is the successor's start.
func (e *Engine) stopPredecessor(ctx context.Context, appName, serviceName string, tier store.PdEnvironment, s spec.Spec, r *renameCutover, pinned []string) {
	if r.service == serviceName {
		return
	}
	why := "it publishes a host port"
	switch {
	case s.UpdateOrder == spec.UpdateOrderStopFirst:
		why = "update_order: stop-first"
	case len(pinned) > 0:
		why = "it mounts " + strings.Join(pinned, ", ") + " pinned to its predecessor"
		e.log().Info(fmt.Sprintf("%s mounts %s pinned to its predecessor %s in %s: stop-old order forced so the two never run on the same volume",
			appName, strings.Join(pinned, ", "), r.predecessor, tier.Name))
	}
	e.log().Info(fmt.Sprintf("Rename cutover %s -> %s in %s: stopping %s first (%s), then creating the successor",
		r.predecessor, appName, tier.Name, r.service, why))
	if err := e.Driver.RemoveService(ctx, r.service); err != nil {
		e.log().Warn("could not remove the predecessor for its successor", "service", r.service, "error", err)
	}
}

// restorePredecessor puts back a predecessor that a stop-old swap stopped for a successor that
// did not go live. It is created again from its last ACTIVE row: that row's image, which is
// still on the host (no pull), under its own name and address, on the claims as they now stand
// (a transferred database keeps its role and password). What the row cannot say is taken from
// the successor's spec, which is the same repository one release later. A successor this
// deployment created is removed first: it holds the ports and the old address. It returns the
// sentence that precedes the failure's own detail on the successor's row.
func (e *Engine) restorePredecessor(ctx context.Context, tier store.PdEnvironment, s spec.Spec, r *renameCutover, successorBindings []swarm.ResourceBinding, successorService string) string {
	pred := r.predecessor
	rowDesc := r.row.ID + " (" + r.version() + ")"
	if r.firstDeploy {
		if err := e.Driver.RemoveService(ctx, successorService); err != nil {
			e.log().Warn("could not remove the failed successor", "service", successorService, "error", err)
		}
	}
	restored := e.predecessorSpec(ctx, tier, s, r, successorBindings)
	if restored.PlacementNetwork != "" {
		_ = e.Driver.EnsureNetwork(ctx, topology.NetworkInfo{Name: restored.PlacementNetwork, EnvironmentID: tier.ID})
	}
	if _, err := e.Driver.Apply(ctx, restored); err != nil {
		e.log().Error(fmt.Sprintf("Rename cutover %s -> %s failed and %s could NOT be restored: %v", pred, s.Application, pred, err))
		return "the successor did not go live after its predecessor " + pred + " was stopped for it, and restoring " + pred +
			" from its last ACTIVE deployment " + rowDesc + " was refused — " + pred + " is NOT serving: " + err.Error()
	}
	e.log().Warn(fmt.Sprintf("Rename cutover %s failed; %s is restored from %s", pred, pred, rowDesc))
	return "the successor did not go live after its predecessor " + pred + " was stopped for it, so " + pred +
		" was restored from its last ACTIVE deployment " + rowDesc + " and serves under its own name again; the rename is not cut over"
}

// predecessorSpec is the predecessor's service as its last ACTIVE row ran it.
func (e *Engine) predecessorSpec(ctx context.Context, tier store.PdEnvironment, s spec.Spec, r *renameCutover, successorBindings []swarm.ResourceBinding) swarm.ServiceSpec {
	pred := r.predecessor
	var bindings []swarm.ResourceBinding
	seen := map[string]bool{}
	if e.Resources != nil {
		own, err := e.Resources.RecordedBindings(ctx, pred, tier.Name)
		if err != nil {
			e.log().Warn("could not read the predecessor's own claims for its restore", "application", pred, "error", err)
		}
		for _, b := range own {
			seen[b.Name] = true
			bindings = append(bindings, b)
		}
	}
	// A database whose claim moved to the successor: the same role and the same password.
	for _, b := range successorBindings {
		if !seen[b.Name] {
			seen[b.Name] = true
			bindings = append(bindings, b)
		}
	}
	// Every stored setting: s, the successor's file, does not say what the predecessor reads.
	extraEnv := map[string]string{}
	var secretKeys []string
	if rows, err := store.New(e.Pool).ListSettings(ctx, store.ListSettingsParams{Column1: pred, Column2: tier.Name}); err == nil {
		for _, sr := range rows {
			extraEnv[sr.SettingKey] = sr.Value
			if sr.Secret {
				secretKeys = append(secretKeys, sr.SettingKey)
			}
		}
	}
	access := swarm.AccessShape{
		Ingress:           s.Ingress,
		TLS:               s.TLS,
		PublicName:        s.PublicName,
		DNSResolver:       s.DNSResolver,
		CertificateReload: s.CertificateReload,
	}
	if e.Certs != nil && s.TLS != spec.TLSNone {
		access.ServedHosts = e.Certs.ServedHosts(r.project, tier.Name, deref(r.row.BrowserHost))
	}
	imageRef := fmt.Sprintf("registry.qits.%s/%s/%s:%s", e.PlatformDomain, e.ImageRepository, pred, r.version())
	return swarm.ServiceSpec{
		PutsBack:             true,
		ServiceName:          r.service,
		EnvironmentID:        tier.ID,
		EnvironmentName:      tier.Name,
		ApplicationID:        domain.ApplicationKeyOf(&tier.ID, pred),
		ApplicationName:      pred,
		DeploymentID:         r.row.ID,
		RepositoryID:         e.repositoryOf(ctx, r.row.ID),
		CommitSha:            deref(r.row.CommitSha),
		ImageRef:             imageRef,
		AvailableOnEnv:       s.AvailableOnEnv,
		Exposure:             s.Exposure,
		PlacementNetwork:     placementOf(s.Exposure),
		Aliases:              []string{r.service},
		HealthPath:           resolveHealthPath(pred, s),
		HealthCmd:            s.HealthCmd,
		UpdateOrder:          s.UpdateOrder,
		PublishMode:          s.PublishMode,
		Replicas:             s.Replicas,
		StopGracePeriod:      s.StopGracePeriod,
		Memory:               s.Memory,
		CapAdd:               s.CapAdd,
		Sysctls:              s.Sysctls,
		Volumes:              s.Volumes,
		PrivateVolumeSources: swarm.PredecessorVolumeSources(pred, s.Volumes),
		Binds:                s.Binds,
		Publishes:            s.Publishes,
		Routing:              routingOfRow(r.row),
		Access:               access,
		Resources:            bindings,
		ExtraEnv:             extraEnv,
		SecretEnvKeys:        secretKeys,
	}
}

// retirement is one renamed predecessor to retire in one tier.
type retirement struct {
	predecessor      string
	successor        string
	successorService string
	tier             store.PdEnvironment
}

func (r retirement) key() string { return r.tier.ID + " " + r.predecessor }

// retireAfterCutover retires the predecessor once the successor is live and announced. A step
// that fails never fails the successor: it is a WARN, and RetryRetirements runs the whole list
// again on the next observation. A restart loses that intention, so the successor's next
// deployment reads it back off the tables: it runs not only on a cutover but whenever the
// predecessor's row is DECOMMISSIONED and something of it is still left.
func (e *Engine) retireAfterCutover(ctx context.Context, tier store.PdEnvironment, appName, predecessor, successorService string, renamed bool) {
	if predecessor == "" {
		return
	}
	r := retirement{predecessor: predecessor, successor: appName, successorService: successorService, tier: tier}
	if !renamed && !e.retirementOwed(ctx, r) {
		return
	}
	e.retireMu.Lock()
	defer e.retireMu.Unlock()
	if e.owedRetirements == nil {
		e.owedRetirements = map[string]retirement{}
	}
	if e.retire(ctx, r) {
		delete(e.owedRetirements, r.key())
	} else {
		e.owedRetirements[r.key()] = r
	}
}

// RetryRetirements finishes, on the observation's cadence, what a failed retirement step left.
func (e *Engine) RetryRetirements(ctx context.Context) {
	e.retireMu.Lock()
	defer e.retireMu.Unlock()
	for key, r := range e.owedRetirements {
		if !e.retirementOwed(ctx, r) || e.retire(ctx, r) {
			delete(e.owedRetirements, key)
		}
	}
}

// retirementOwed reports whether anything of a renamed predecessor is still left in this tier,
// with reads only. A predecessor still deployed is owed; one whose row (predecessorRow) is
// DECOMMISSIONED is owed while a SPEC_UNREADABLE row, its catalogue row, a setting or an idp
// client nobody names is left. Anything else is not a rename's to retire.
func (e *Engine) retirementOwed(ctx context.Context, r retirement) bool {
	q := store.New(e.Pool)
	rows, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
		ApplicationName: r.predecessor, EnvironmentID: &r.tier.ID,
	})
	if err != nil || len(rows) == 0 {
		return false
	}
	row, deployed := predecessorRow(rows)
	if deployed {
		return true
	}
	if row.Status != "DECOMMISSIONED" {
		return false
	}
	for _, row := range rows {
		if row.Status == "SPEC_UNREADABLE" {
			return true
		}
	}
	if _, err := q.GetServiceByName(ctx, r.predecessor); err == nil {
		return true
	}
	if settings, err := q.ListSettings(ctx, store.ListSettingsParams{Column1: r.predecessor, Column2: r.tier.Name}); err == nil && len(settings) > 0 {
		return true
	}
	if e.Resources != nil {
		if owed, err := e.Resources.IdpClientOwed(ctx, r.predecessor, r.tier.Name); err == nil && owed {
			return true
		}
	}
	return false
}

// retire runs the retirement's steps, in order, each idempotent; true when every one is done.
//  1. the predecessor's newest row, the ones still deployed, the QUEUED ones and every
//     SPEC_UNREADABLE one become DECOMMISSIONED;
//  2. its service is removed, never when the name is the successor's own;
//  3. its catalogue row goes;
//  4. its settings in this tier go;
//  5. its idp client goes, unless a setting still names it;
//  6. its databases get a drop date (qits-4313). The rename transferred every Postgres claim
//     to the successor before anything stopped, so there is none left to mark.
func (e *Engine) retire(ctx context.Context, r retirement) bool {
	step := "settling its deployment rows"
	fail := func(err error) bool {
		e.log().Warn(fmt.Sprintf("The retirement of %s (renamed to %s) in %s stopped at %s, and the next observation tries again — %s stays live: %v",
			r.predecessor, r.successor, r.tier.Name, step, r.successor, err))
		return false
	}
	service, err := e.settlePredecessorRows(ctx, r)
	if err != nil {
		return fail(err)
	}
	if service != "" && service != r.successorService && e.Driver != nil {
		step = "removing its service " + service
		if err := e.Driver.RemoveService(ctx, service); err != nil {
			return fail(err)
		}
	}
	step = "deleting its catalogue row"
	if _, err := store.New(e.Pool).GetServiceByName(ctx, r.predecessor); err == nil && e.Topology != nil {
		if err := e.Topology.DeleteService(ctx, r.predecessor); err != nil {
			return fail(err)
		}
	} else if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fail(err)
	}
	step = "retiring its settings"
	if err := store.New(e.Pool).DeleteSettingsForPlace(ctx, store.DeleteSettingsForPlaceParams{
		ApplicationName: r.predecessor, EnvironmentName: r.tier.Name,
	}); err != nil {
		return fail(err)
	}
	if e.Resources != nil {
		step = "retiring its idp client"
		if err := e.Resources.RetireIdpClientUnlessReferenced(ctx, r.predecessor, r.tier.Name); err != nil {
			return fail(err)
		}
	}
	if e.DBDrops != nil {
		step = "giving its databases a drop date"
		if err := e.DBDrops.MarkRetired(ctx, r.predecessor, r.tier.Name, nil); err != nil {
			return fail(err)
		}
	}
	e.log().Info(fmt.Sprintf("Retired %s in %s: it is %s now", r.predecessor, r.tier.Name, r.successor))
	return true
}

// settlePredecessorRows is step one, in one transaction. It answers the service name the runtime
// holds the predecessor under, or "" when it never ran here. A STARTING row is refused, since its
// outcome is not known yet. A QUEUED one, such as a held redeploy, is settled: the worker runs
// this, and it starts no deployment that is not QUEUED any more.
func (e *Engine) settlePredecessorRows(ctx context.Context, r retirement) (string, error) {
	service := ""
	err := domain.InTx(ctx, e.Pool, func(tx pgx.Tx) error {
		q := store.New(tx)
		rows, err := q.ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
			ApplicationName: r.predecessor, EnvironmentID: &r.tier.ID,
		})
		if err != nil || len(rows) == 0 {
			return err
		}
		if rows[0].Status == "STARTING" {
			return fmt.Errorf("the newest deployment of %s is STARTING", r.predecessor)
		}
		deployed := deployedRows(rows)
		now := time.Now().UTC()
		stamp := fmt.Sprintf("[decommissioned by rename to %s at %s: %s is %s now — nothing deploys under this name any more, and the rows below are what it did while it existed]",
			r.successor, now.Format(time.RFC3339Nano), r.predecessor, r.successor)
		for i, row := range rows {
			if !((i == 0 && row.Status != "DECOMMISSIONED") || row.Status == "SPEC_UNREADABLE" || row.Status == "QUEUED" || deployed[row.ID]) {
				continue
			}
			detail := replaceLeadingStamp(deref(row.Detail), stamp)
			finished := row.FinishedAt
			if finished == nil {
				finished = &now
			}
			if err := q.UpdateDeploymentStatus(ctx, store.UpdateDeploymentStatusParams{
				ID: row.ID, Status: "DECOMMISSIONED", Detail: &detail, FinishedAt: finished, Interrupted: row.Interrupted,
			}); err != nil {
				return err
			}
		}
		service = serviceOf(rows, r.tier.Name, r.predecessor)
		return nil
	})
	return service, err
}

// placementOf is the network an exposure places a service on.
func placementOf(exposure spec.Exposure) string {
	switch exposure {
	case spec.ExposurePrivate:
		return "qits-private"
	case spec.ExposureIsolated:
		return ""
	default:
		return "qits-net"
	}
}
