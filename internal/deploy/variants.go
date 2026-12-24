package deploy

// The variants a release declares (qits-5103): each is one more application, deployed from
// .config/qits/deployments.<variant>.yml of the same release.
//
// Every file is read before anything of the release is deployed, since the main application may be
// what the git host runs on (qits-2252). A file that the git host does not answer for holds the whole
// release, as the main file does. When the main file has answered for SpecRetryDeadline and a
// variant's still has not, the main application is deployed and the variant alone waits on. A file
// that is missing or cannot be used is the variant's failure and nothing else's.

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/hostclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
)

// declaredVariant is one variant of a release, with what the git host said of its file.
type declaredVariant struct {
	name, app  string
	source     string // its file, for a person
	spec       spec.Spec
	commitSha  string
	refused    string // why the file cannot be used, for good
	unanswered string // why the file is not known yet
}

// readFile reads a file of a release. Without a client nothing has answered.
func (e *Engine) readFile(ctx context.Context, in ReleaseInput, path string) (peers.BlobResult, error) {
	if e.GitHost == nil {
		return peers.BlobResult{}, &peers.BlobError{Message: "this deployer has no git host client", Retryable: true}
	}
	return e.GitHost.ReadBlob(ctx, in.Repo, "refs/tags/"+in.Version, path)
}

func mayAnswerLater(err error) bool {
	var be *peers.BlobError
	return errors.As(err, &be) && be.Retryable
}

func (e *Engine) readVariants(ctx context.Context, in ReleaseInput, mainApp string, main spec.Spec, names []string) []declaredVariant {
	out := make([]declaredVariant, 0, len(names))
	for _, name := range names {
		path := specPathOf(name)
		// Until its file names it, a variant has the name such a variant has by default.
		v := declaredVariant{name: name, app: mainApp + "-" + name, source: path + " of " + mainApp + "@" + in.Version, spec: spec.Defaults()}
		blob, err := e.readFile(ctx, in, path)
		switch {
		case err != nil && mayAnswerLater(err):
			v.unanswered = v.source + " (variant " + name + "): " + err.Error()
		case err != nil:
			v.refused = v.source + ": " + err.Error()
		case !blob.Found:
			v.refused = v.source + ": `variants:` names `" + name + "`, and the release has no " + path
		default:
			v.commitSha = blob.CommitSha
			parsed, err := spec.ParseVariant(blob.Content, v.source)
			if err == nil {
				parsed.Application = hostclaims.ApplicationName(v.app, parsed)
				err = spec.CheckVariant(parsed, name, mainApp, v.source)
			}
			if err != nil {
				v.refused = err.Error()
				break
			}
			parsed.Image = imageOfVariant(parsed, main, mainApp)
			v.app, v.spec = parsed.Application, parsed
		}
		out = append(out, v)
	}
	return out
}

// holdForVariants holds a release while the file of one of its variants does not answer, and reports
// whether it did. waited is the release's hold until now.
func (e *Engine) holdForVariants(ctx context.Context, in ReleaseInput, mainApp string, variants []declaredVariant, waited *specRetry) bool {
	i := slices.IndexFunc(variants, func(v declaredVariant) bool { return v.unanswered != "" })
	if i < 0 {
		return false
	}
	if stopping(ctx) {
		return true // the owed release stays, and the next process reads the files again
	}
	hold := &specRetry{input: in, firstAt: time.Now().UTC(), forVariant: true}
	if waited != nil && waited.forVariant && waited.input.Version == in.Version {
		if time.Since(waited.firstAt) > SpecRetryDeadline {
			return false
		}
		hold.firstAt, hold.heldRows = waited.firstAt, waited.heldRows
	} else {
		tiers, _ := e.designatedTiers(ctx)
		e.log().Warn("holding a release until the file of its variant can be read", "application", mainApp, "version", in.Version, "detail", variants[i].unanswered)
		hold.heldRows = e.recordHeldRows(ctx, in, mainApp, tiers, "[deployment spec unreadable: "+variants[i].unanswered+"]")
	}
	e.holdOnSpec(hold)
	return true
}

// deployVariants deploys the variants of a release whose main application was dealt with. One whose
// file still does not answer is held alone; recorded are those that have a row saying so.
func (e *Engine) deployVariants(ctx context.Context, in ReleaseInput, mainApp string, tiers []store.PdEnvironment, variants []declaredVariant, recorded []string) {
	var owed []string
	for _, v := range variants {
		if stopping(ctx) {
			return // the owed release stays, and the next process deploys what has no request yet
		}
		refusal := v.refused
		switch {
		case v.unanswered != "":
			owed = append(owed, v.name)
			if !slices.Contains(recorded, v.name) {
				e.log().Warn("holding a variant until its file can be read", "application", v.app, "version", in.Version, "detail", v.unanswered)
				e.recordHeldRows(ctx, in, v.app, tiers, "[deployment spec unreadable: "+v.unanswered+"]")
			}
			continue
		case refusal == "":
			if err := e.checkRepositoryBinding(ctx, v.app, mainApp, v.spec, in.Repo, v.source); err != nil {
				if stopping(ctx) {
					return
				}
				refusal = err.Error()
			}
		}
		if refusal != "" {
			e.refuseInTiers(ctx, in, v.app, tiers, v.spec, v.commitSha, v.name, "[variant "+v.name+" unusable: "+refusal+"]")
			continue
		}
		if e.Egress != nil {
			e.Egress.Record(ctx, in.Repo, v.app, in.Version, v.name)
		}
		if e.PublicClaims != nil {
			e.PublicClaims.Record(ctx, in.Repo, v.app, in.Version, v.name)
		}
		e.recordEndpoints(ctx, in.Repo, v.app, in.Version, v.name, v.spec)
		for _, tier := range tiers {
			e.deployInTier(ctx, in, v.app, tier, v.spec, v.commitSha, v.name)
		}
	}
	if len(owed) > 0 {
		e.holdOnSpec(&specRetry{input: in, firstAt: time.Now().UTC(), forVariant: true, variants: owed})
	}
}

// deployOwedVariants deploys the named variants of a release without its main application, which was
// dealt with before.
func (e *Engine) deployOwedVariants(ctx context.Context, in ReleaseInput, names, recorded []string) {
	e.takeSpecHold(in.ApplicationName)
	const path = ".config/qits/deployments.yml"
	mainApp, main := in.ApplicationName, spec.Defaults()
	refused, unanswered := "", ""
	blob, err := e.readFile(ctx, in, path)
	switch {
	case err != nil && mayAnswerLater(err):
		unanswered = err.Error()
	case err != nil:
		refused = err.Error()
	case !blob.Found:
		refused = "the release has no " + path
	default:
		if main, err = spec.Parse(blob.Content, path+" of "+in.ApplicationName); err != nil {
			refused = err.Error()
		}
		mainApp = hostclaims.ApplicationName(in.ApplicationName, main)
	}
	tiers, err := e.designatedTiers(ctx)
	if err != nil {
		unanswered = "the environments could not be read: " + err.Error()
	}
	var variants []declaredVariant
	if refused == "" && unanswered == "" {
		variants = e.readVariants(ctx, in, mainApp, main, names)
	} else {
		for _, name := range names {
			variants = append(variants, declaredVariant{name: name, app: mainApp + "-" + name, spec: spec.Defaults(), refused: refused, unanswered: unanswered})
		}
	}
	e.deployVariants(ctx, in, mainApp, tiers, variants, recorded)
}

// variantsWithoutRequest are the variants that a release's main request declares and that have no
// request of their own: the process that deployed the main application ended before them, or held
// them.
func (e *Engine) variantsWithoutRequest(ctx context.Context, o store.PdOwedRelease) ([]string, error) {
	rows, err := store.New(e.Pool).ListDeploymentRequestsByRepoVersion(ctx, store.ListDeploymentRequestsByRepoVersionParams{
		RepoID: o.RepoID, Version: o.Version, Column3: true,
	})
	if err != nil {
		return nil, err
	}
	var declared, requested []string
	for _, r := range rows {
		if deref(r.PackageName) != deref(o.PackageName) {
			continue
		}
		switch {
		case r.Variant != nil:
			requested = append(requested, *r.Variant)
		case r.DeployHold && r.DeclinedAt != nil:
			return nil, nil // a person said no to the release, its variants included
		case declared == nil && deref(r.DeclaredVariants) != "":
			declared = strings.Split(*r.DeclaredVariants, ",")
		}
	}
	return slices.DeleteFunc(declared, func(v string) bool { return slices.Contains(requested, v) }), nil
}
