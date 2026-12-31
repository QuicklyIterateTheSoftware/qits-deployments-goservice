package deploy

// The resolver's rollback (qits-4310 item 4, Java DeployService.rollBackResolver, qits-2215). A
// failed update is reverted by swarm itself. A resolver that is new, or whose update never
// reached a verdict, has nothing swarm reverts to, and every private service asks it first, so
// the deployer puts its last ACTIVE version back.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/hostclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

// restorePlanTimeout bounds the reads a restore is planned from: after a restart the names it
// needs may not resolve.
const restorePlanTimeout = 10 * time.Second

// resolverRestore is what a resolver is put back to when its new version does not go healthy.
type resolverRestore struct {
	previous *store.PdDeployment // the last ACTIVE deployment, nil when there is none
	err      error               // why previous could not be read
	// declared is previous's own deployments.yml, nil when unreadable says why it could not be read.
	declared   *spec.Spec
	unreadable string
	// failedUnreadable says why the failed release's definition is not known, "" when it is. previous is
	// then never put back with it.
	failedUnreadable string
	// project is previous's, whose names it serves; set with declared when that has a certificate.
	project domain.Project
	// cert is fetched only when the new release's certificate is not the kind previous declares.
	cert *swarm.ResourceBinding
}

// planResolverRestore reads the place's last ACTIVE deployment and that version's own
// configuration. A deploy calls it before it applies anything, while names still resolve. current
// is the release being deployed, nil when it is not known.
func (e *Engine) planResolverRestore(ctx context.Context, tier store.PdEnvironment, appName, exceptID string, current *spec.Spec) resolverRestore {
	ctx, cancel := context.WithTimeout(ctx, restorePlanTimeout)
	defer cancel()
	var plan resolverRestore
	if plan.previous, plan.err = e.lastActive(ctx, appName, tier.ID, exceptID); plan.previous == nil {
		return plan
	}
	var (
		declared spec.Spec
		err      error
	)
	if stored := e.storedSpec(ctx, plan.previous.ID); stored != nil {
		declared = stored.spec
	} else {
		declared, _, _, err = e.declaredBy(ctx, *plan.previous)
	}
	if err == nil && e.Certs != nil && declared.TLS != spec.TLSNone {
		plan.project, err = e.projectOfRow(ctx, *plan.previous)
	}
	if err != nil {
		plan.unreadable = err.Error()
		e.log().Warn("could not read the configuration of the version a failed resolver would be put back to",
			"application", appName, "version", tagOfRow(*plan.previous), "error", err)
		return plan
	}
	plan.declared = &declared
	if e.Certs != nil && declared.TLS != spec.TLSNone && (current == nil || current.TLS != declared.TLS) {
		hosts := e.Certs.ServedHosts(plan.project, tier.Name, deref(plan.previous.BrowserHost))
		if plan.cert, _, err = e.Certs.ForDeploy(ctx, appName, domain.WireAlias(tier.Name, appName), declared.TLS, hosts); err != nil {
			e.log().Warn("could not fetch the certificate for a restore", "application", appName, "error", err)
		}
	}
	return plan
}

// declaredBy is the deployments.yml of the release a row deployed, read at its tag, with that
// release's request and commit.
func (e *Engine) declaredBy(ctx context.Context, row store.PdDeployment) (s spec.Spec, req store.PdDeploymentRequest, commitSha string, err error) {
	return e.declaredAt(ctx, row, tagRef(deref(row.Version)))
}

// declaredAt is declaredBy, read at rev: the release's tag, or the commit the tag named.
func (e *Engine) declaredAt(ctx context.Context, row store.PdDeployment, rev string) (s spec.Spec, req store.PdDeploymentRequest, commitSha string, err error) {
	if e.GitHost == nil {
		return s, req, "", errors.New("no git host is configured")
	}
	if deref(row.Version) == "" {
		return s, req, "", errors.New("the deployment names no released version")
	}
	q := store.New(e.Pool)
	req, err = q.FindDeploymentRequestByDeploymentID(ctx, &row.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		req, err = q.FindNewestDeploymentRequestForAppVersion(ctx, store.FindNewestDeploymentRequestForAppVersionParams{
			ApplicationName: row.ApplicationName, Version: *row.Version,
		})
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return s, req, "", errors.New("no release request is on record for it")
	}
	if err != nil {
		return s, req, "", err
	}
	s, commitSha, found, err := e.releasedSpecAt(ctx, req, *row.Version, rev)
	if err == nil && !found {
		err = errors.New("its release has no " + specPathOf(deref(req.Variant)))
	}
	return s, req, commitSha, err
}

func tagRef(version string) string { return "refs/tags/" + version }

func specPathOf(variant string) string {
	if variant != "" {
		return ".config/qits/deployments." + variant + ".yml"
	}
	return ".config/qits/deployments.yml"
}

// errNoMainFile is that a variant's release does not say which image the variant runs.
var errNoMainFile = errors.New("its release has no " + specPathOf("") + ", which names the image of its variants")

// releasedSpecAt is the deployments.yml, main or variant, that the release behind req declares at
// version, and its commit. It is read at rev, which is the tag of version or its commit. found is false
// when the release has none, and also when there is no rev any more: GitHost.Commit tells the two apart.
func (e *Engine) releasedSpecAt(ctx context.Context, req store.PdDeploymentRequest, version, rev string) (s spec.Spec, commitSha string, found bool, err error) {
	repo := peers.RepositoryRef{RepoID: deref(req.RepoID), ProjectID: deref(req.ProjectID), RepoName: deref(req.RepoName)}
	read := func(variant string) (spec.Spec, string, bool, error) {
		path, parse := specPathOf(variant), spec.Parse
		if variant != "" {
			parse = spec.ParseVariant
		}
		blob, err := e.GitHost.ReadBlob(ctx, repo, rev, path)
		if err != nil || !blob.Found {
			return spec.Spec{}, "", false, err
		}
		s, err := parse(blob.Content, path+" of "+req.ApplicationName)
		if err == nil && !s.Declared && variant != "" {
			return spec.Spec{}, "", false, nil // a variant's file names its application, so an empty one is none
		}
		return s, blob.CommitSha, err == nil, err
	}
	variant := deref(req.Variant)
	if s, commitSha, found, err = read(variant); err != nil || !found || variant == "" || s.Image != "" {
		return s, commitSha, found, err
	}
	// A variant runs its main application's image, which the main file names.
	main, _, declared, err := read("")
	if err != nil {
		return spec.Spec{}, "", false, err
	}
	if !declared {
		return spec.Spec{}, "", false, errNoMainFile
	}
	released := deref(req.RepoName)
	if pkg := PackageAppName(deref(req.PackageName)); pkg != "" {
		released = pkg
	} else if rows, rErr := store.New(e.Pool).ListDeploymentRequestsByRepoVersion(ctx, store.ListDeploymentRequestsByRepoVersionParams{
		RepoID: req.RepoID, Version: version,
	}); rErr == nil && len(rows) > 0 {
		released = rows[0].ApplicationName // the main application's own request
	}
	if s.Image = imageOfVariant(s, main, hostclaims.ApplicationName(released, main)); s.Image == "" {
		return spec.Spec{}, "", false, errors.New("the main application of its variant " + variant + " is not on record, so the image is unknown")
	}
	return s, commitSha, true, nil
}

// imageOfVariant is the image a variant runs: its own image:, else the main application's.
func imageOfVariant(variant, main spec.Spec, mainApp string) string {
	return cmp.Or(variant.Image, main.Image, mainApp)
}

// rollBackResolver puts the place's last ACTIVE deployment back over the failed one's service and
// waits for it. Driver.StandingOf has the rule: a resolver that runs or is on its way is left alone, as when this process
// was started in the middle of a restore, and one that has failed is restored once. It returns the sentence the failed
// row's detail starts with. known is false while nodes-control does not say what the service has or what became of a
// request: nothing more is sent then, and it is to be called again.
func (e *Engine) rollBackResolver(ctx context.Context, tier store.PdEnvironment, failed swarm.ServiceSpec, plan resolverRestore, version string) (sentence string, known bool) {
	app := failed.ApplicationName
	unknown := func(err error) (string, bool) {
		if !stopping(ctx) {
			e.log().Warn(app+" "+version+" failed its health check, and nodes-control does not say whether the version before is back; it is asked again", "error", err)
		}
		return "", false
	}
	if plan.err != nil {
		e.log().Error(app+" "+version+" failed its health check and its last ACTIVE version could not be read", "error", plan.err)
		return "[the resolver failed its health check, and its last ACTIVE version could not be read: " + plan.err.Error() + "]", true
	}
	if plan.previous == nil {
		e.log().Error(app + " " + version + " failed its health check and there is no ACTIVE version to roll back to")
		return "[the resolver failed its health check and there is no ACTIVE version to roll back to]", true
	}
	previous := *plan.previous
	rowDesc := previous.ID + " (" + tagOfRow(previous) + ")"

	standing, err := e.Driver.StandingOf(ctx, failed.ServiceName, previous.ID, failed.DeploymentID)
	if errors.Is(err, swarm.ErrNotKnown) || stopping(ctx) {
		return unknown(err)
	}
	if err != nil {
		e.log().Error(app+" "+version+" failed its health check, and it was not rolled back to "+rowDesc+": what it runs could not be read", "error", err)
		return "[the resolver failed its health check, and it was not rolled back to " + rowDesc + ": what it runs could not be read: " + err.Error() + "]", true
	}
	reverted := false
	lost := standing == swarm.StandingFailed || standing == swarm.StandingUsedUp
	if lost && plan.declared == nil {
		if reverted, err = e.Driver.RevertTo(ctx, failed.ServiceName, previous.ID); err != nil {
			return unknown(err)
		}
	}

	var conv swarm.ConvergeResult
	did, how := "was recreated", ""
	if standing == swarm.StandingLater || standing == swarm.StandingRuns {
		why := "the service has another deployment by now"
		if standing == swarm.StandingRuns {
			why = "the service runs another version than that one"
		}
		e.log().Error(app + " " + version + " failed its health check, and it was not rolled back to " + rowDesc + ": " + why)
		return "[the resolver failed its health check, and it was not rolled back to " + rowDesc + ": " + why + "]", true
	} else if standing == swarm.StandingBefore {
		did = "runs on, and nothing was sent"
		replicas, _ := e.Driver.DesiredReplicas(ctx, failed.ServiceName)
		if conv.Status = swarm.ConvergeHealthy; !e.Driver.ServesDeployment(ctx, swarm.ServiceSpec{ServiceName: failed.ServiceName, DeploymentID: previous.ID, Replicas: replicas}) {
			conv = swarm.ConvergeResult{Status: swarm.ConvergeUnknown, Event: "not all its tasks are known to run"}
		}
	} else if reverted || standing == swarm.StandingReturns {
		if reverted {
			how = " from swarm's copy of it, since its own configuration could not be read (" + plan.unreadable + ")"
		} else {
			did = "was put back already"
		}
		conv = e.Driver.ResumeConverged(ctx, swarm.ServiceSpec{
			ServiceName: failed.ServiceName, ApplicationName: app, DeploymentID: previous.ID, RestoredAfter: failed.DeploymentID,
			Resources: failed.Resources, ExtraEnv: failed.ExtraEnv, WithheldEnv: failed.WithheldEnv, SecretEnvKeys: failed.SecretEnvKeys,
		}, e.resumeTimeout(ctx, failed.ServiceName))
	} else if plan.declared == nil && plan.failedUnreadable != "" {
		// What the tables know has no networks, volumes or health check: the service stays as it is.
		e.log().Error(app+" "+version+" failed its health check, and it was not rolled back to "+rowDesc+": no configuration is known",
			"previous", plan.unreadable, "failed", plan.failedUnreadable)
		return "[the resolver failed its health check, and it was not rolled back to " + rowDesc +
			": nodes-control did not put it back, and no configuration for it could be read: " + plan.unreadable +
			"; nor that of the failed release: " + plan.failedUnreadable + "]", true
	} else {
		restored := e.restoredSpec(ctx, tier, failed, plan)
		restored.RestoredAfter, restored.OwnNameUsedUp = failed.DeploymentID, standing == swarm.StandingUsedUp
		if plan.declared == nil {
			how = " with the failed release's configuration, since its own could not be read (" + plan.unreadable + ")"
		}
		if _, err := e.Driver.Apply(ctx, restored); errors.Is(err, swarm.ErrNotKnown) || err != nil && stopping(ctx) {
			return unknown(err)
		} else if err != nil {
			e.log().Error(app+" "+version+" failed its health check, and rolling back to "+rowDesc+" was refused", "error", err)
			return "[the resolver failed its health check, and rolling back to " + rowDesc + how + " was refused: " + err.Error() + "]", true
		}
		conv = e.Driver.AwaitConverged(ctx, restored, e.convergeTimeout(spec.Spec{
			UpdateOrder: restored.UpdateOrder, StopGracePeriod: restored.StopGracePeriod,
		}))
	}
	e.log().Error(app+" "+version+" failed its health check; rolled back to "+rowDesc, "converged", conv.Status == swarm.ConvergeHealthy)
	// The egress grants are those of the version that serves again.
	if e.Egress != nil {
		e.Egress.Reconcile(ctx)
	}
	pending := ""
	if conv.Status != swarm.ConvergeHealthy {
		pending = ", though it has not converged yet: " + firstLineOf(conv.Event)
	}
	return "[rolled back: " + app + " " + version + " failed its health check, so its last ACTIVE deployment " +
		rowDesc + " " + did + how + pending + "]", true
}

// lastActive is the place's newest ACTIVE deployment besides exceptID, or nil when there is none.
func (e *Engine) lastActive(ctx context.Context, appName, envID, exceptID string) (*store.PdDeployment, error) {
	rows, err := store.New(e.Pool).ListDeploymentsForPlaceDesc(ctx, store.ListDeploymentsForPlaceDescParams{
		ApplicationName: appName, EnvironmentID: &envID,
	})
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		if r.Status == "ACTIVE" && r.ID != exceptID && tagOfRow(r) != "" {
			return &r, nil
		}
	}
	return nil, nil
}

// tagOfRow is the image tag a row was deployed from; rows older than the version column are
// tagged with their commit.
func tagOfRow(r store.PdDeployment) string {
	if v := deref(r.Version); v != "" {
		return v
	}
	return deref(r.CommitSha)
}

// restoredSpec is the previous deployment as it is put back: its own image, identity, routes and
// deployments.yml, on the credentials the claims hold now and the settings and certificate the
// failed deployment was handed. Asking qits-certificates again would go through the resolver that
// is down. Without its own deployments.yml it takes the failed release's, one release later.
func (e *Engine) restoredSpec(ctx context.Context, tier store.PdEnvironment, failed swarm.ServiceSpec, plan resolverRestore) swarm.ServiceSpec {
	previous := *plan.previous
	restored := failed
	// What the failed release retires may be read by the previous one, so that one's own file decides.
	stored := map[string]string{}
	maps.Copy(stored, failed.ExtraEnv)
	maps.Copy(stored, failed.WithheldEnv)
	restored.ExtraEnv, restored.WithheldEnv = stored, nil
	imageName := imageNameOf(failed.ImageRef)
	if s := plan.declared; s != nil {
		restored = declaredSpec(failed.ApplicationName, failed.ServiceName, tier, *s)
		restored.ProjectSlug = cmp.Or(plan.project.Slug, failed.ProjectSlug)
		restored.Component = failed.Component
		if imageName = s.Image; imageName == "" {
			imageName = failed.ApplicationName
		}
		restored.Variant = failed.Variant
		restored.ExtraEnv, restored.WithheldEnv = withholdRetired(stored, s.RetiredSettings)
		restored.SecretEnvKeys = failed.SecretEnvKeys
		restored.TrustAnchorsPEM, restored.TrustAnchorsDigest = failed.TrustAnchorsPEM, failed.TrustAnchorsDigest
		restored.Resources = failed.Resources
		if e.Certs != nil && s.TLS != spec.TLSNone {
			restored.Access.ServedHosts = e.Certs.ServedHosts(plan.project, tier.Name, deref(previous.BrowserHost))
			restored.CertificateSerial = failed.CertificateSerial
		}
	}
	restored.DeploymentID = previous.ID
	restored.CommitSha = deref(previous.CommitSha)
	// The previous deployment's repository; the failed one's when no request is on record for it.
	if repo := e.repositoryOf(ctx, previous.ID); repo != "" {
		restored.RepositoryID = repo
	} else {
		restored.RepositoryID = failed.RepositoryID
	}
	if hasPrivateVolumes(restored.Volumes) {
		if restored.ProjectSlug == "" {
			restored.ProjectSlug = plan.project.Slug
		}
		if restored.ProjectSlug != "" && restored.Component == "" {
			restored.Component = e.resolveComponent(ctx, restored.ProjectSlug, restored.RepositoryID, e.repoNameOfDeployment(ctx, previous.ID))
		}
	}
	restored.ImageRef = e.imageRef(imageName, tagOfRow(previous))
	restored.Routing = routingOfRow(previous)
	restored.TakesOverPredecessor, restored.PutsBack = false, true

	var bindings []swarm.ResourceBinding
	recorded, err := []swarm.ResourceBinding(nil), errors.New("no claims are kept")
	if e.Resources != nil {
		recorded, err = e.Resources.RecordedBindings(ctx, failed.ApplicationName, failed.EnvironmentName)
	}
	if err != nil {
		e.log().Warn("could not read the recorded claims for a restore; it is handed the failed deployment's", "application", failed.ApplicationName, "error", err)
		recorded = slices.DeleteFunc(slices.Clone(failed.Resources), func(b swarm.ResourceBinding) bool { return b.Name == domain.CertificateResource })
	}
	for _, b := range recorded {
		// A claim only the failed release added stays out of the previous one's environment.
		if plan.declared == nil || slices.ContainsFunc(plan.declared.Resources, func(r spec.ResourceSpec) bool { return r.Name == b.Name }) {
			bindings = append(bindings, b)
		}
	}
	if restored.Access.ServesTLS() {
		cert := plan.cert
		for _, b := range failed.Resources {
			if cert == nil && b.Name == domain.CertificateResource {
				cert = &b
			}
		}
		if cert != nil {
			bindings = append(bindings, *cert)
			restored.CertificateSerial = cert.Values["SERIAL"]
		}
	}
	restored.Resources = bindings
	return restored
}

func (e *Engine) imageRef(name, tag string) string {
	return fmt.Sprintf("registry.qits.%s/%s/%s:%s", e.PlatformDomain, e.ImageRepository, name, tag)
}

// imageOfRow is the image of a row's version, whose definition is s.
func (e *Engine) imageOfRow(r store.PdDeployment, s spec.Spec) string {
	return e.imageRef(cmp.Or(s.Image, r.ApplicationName), tagOfRow(r))
}

// imageNameOf is the repository's last segment of an image reference.
func imageNameOf(ref string) string {
	ref, _, _ = strings.Cut(ref, "@")
	ref = ref[strings.LastIndex(ref, "/")+1:]
	name, _, _ := strings.Cut(ref, ":")
	return name
}

// routingOfRow is a row's stored routing snapshot as the labels its service carried.
func routingOfRow(row store.PdDeployment) swarm.RouteLabels {
	routing := swarm.RouteLabels{ApiDocs: deref(row.ApiDocs)}
	if h := deref(row.BrowserHost); h != "" {
		routing.Hosts = []string{h}
	}
	for _, rt := range strings.Split(deref(row.Routes), ",") {
		if rt = strings.TrimSpace(rt); rt != "" {
			routing.Routes = append(routing.Routes, rt)
		}
	}
	if row.UpstreamPort != nil {
		routing.UpstreamPort = int(*row.UpstreamPort)
	}
	if nav := deref(row.NavigationEntries); nav != "" {
		routing.Navigation = spec.ParseNavigationEntries(nav)
	}
	return routing
}

// failureText is a convergence's detail as a row states it: the sentence in brackets, and the
// evidence on the lines below it.
func failureText(detail string) string {
	sentence, evidence, more := strings.Cut(detail, "\n")
	if !more {
		return "[" + sentence + "]"
	}
	return "[" + sentence + "]\n" + evidence
}

// declaredSpec is the part of a service that its application's deployments.yml decides.
func declaredSpec(appName, serviceName string, tier store.PdEnvironment, s spec.Spec) swarm.ServiceSpec {
	return swarm.ServiceSpec{
		ServiceName:      serviceName,
		EnvironmentID:    tier.ID,
		EnvironmentName:  tier.Name,
		ApplicationID:    domain.ApplicationKeyOf(&tier.ID, appName),
		ApplicationName:  appName,
		AvailableOnEnv:   s.AvailableOnEnv,
		Exposure:         s.Exposure,
		PlacementNetwork: placementOf(s.Exposure),
		Aliases:          append([]string{serviceName}, s.AliasesFor(tier.Name)...),
		HealthPath:       resolveHealthPath(appName, s),
		HealthCmd:        s.HealthCmd,
		UpdateOrder:      s.UpdateOrder,
		PublishMode:      s.PublishMode,
		Replicas:         s.Replicas,
		StopGracePeriod:  s.StopGracePeriod,
		Memory:           s.Memory,
		CapAdd:           s.CapAdd,
		Sysctls:          s.Sysctls,
		Volumes:          s.Volumes,
		Binds:            s.Binds,
		RetiredMounts:    s.RetiredMounts,
		Publishes:        s.Publishes,
		RenamedFrom:      s.RenamedFrom,
		Access: swarm.AccessShape{
			Ingress:           s.Ingress,
			TLS:               s.TLS,
			PublicName:        s.PublicName,
			PublicIngress:     s.PublicIngress,
			DNSResolver:       s.DNSResolver,
			CertificateReload: s.CertificateReload,
			TakesHostFrom:     s.TakesHostFrom,
		},
	}
}

// convergeTimeout is how long a deployment of s may take to converge.
func (e *Engine) convergeTimeout(s spec.Spec) time.Duration {
	timeout := e.Driver.Cfg.HealthTimeout
	if s.UpdateOrder == spec.UpdateOrderStopFirst {
		grace := s.StopGracePeriod
		if grace <= 0 {
			grace = spec.DefaultStopGracePeriod
		}
		timeout += max(2*grace, grace+30*time.Second)
	}
	return timeout
}

// resumeTimeout is convergeTimeout for a live service whose deployments.yml is not at hand.
func (e *Engine) resumeTimeout(ctx context.Context, service string) time.Duration {
	order, grace, replicas := e.Driver.UpdateShape(ctx, service)
	return e.convergeTimeout(spec.Spec{UpdateOrder: order, StopGracePeriod: grace}) + e.Driver.RollingTime(replicas)
}
