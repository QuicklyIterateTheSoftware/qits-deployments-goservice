package publicclaims

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/egress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/peers"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

const (
	MaxCookiesPerApplication = 4
	MaxCookiesTotal          = 31
	RolloutDedupeWindow      = 30 * time.Minute
)

// ClaimTableDTO matches Java's PublicClaimTableDto byte-for-byte.
type ClaimTableDTO struct {
	Version int64          `json:"version"`
	Claims  []GrantedClaim `json:"claims"`
	Refused []RefusedClaim `json:"refused"`
	// Issuers are the principals whose granted claims come from a public.yml with `issuer: true`,
	// sorted (qits-5197). qits-public takes issuer-keys and ended lines from these and nobody else.
	// Left out when there is none: the released qits-public refuses a member it does not know.
	Issuers []string `json:"issuers,omitempty"`
}

// GrantedClaim matches PublicClaimTableDto.Claim (cookies omitted when empty via omitempty!).
type GrantedClaim struct {
	Principal       string   `json:"principal"`
	Application     *string  `json:"application"`
	Environment     *string  `json:"environment"`
	DeployedVersion *string  `json:"deployedVersion"`
	Prefix          string   `json:"prefix"`
	Cookies         []string `json:"cookies,omitempty"`
	// Access is key, or "" for open, which is left out (KeyOnly). Two deployed versions of one
	// application that claim the same prefix give the narrower one.
	Access string `json:"access,omitempty"`
	// Issuer: the claim's public.yml says `issuer: true`. Only the stored table has it; ForEnvironment
	// turns it into Issuers.
	Issuer bool `json:"issuer,omitempty"`
}

// RefusedClaim matches PublicClaimTableDto.Refused.
type RefusedClaim struct {
	Principal       string  `json:"principal"`
	Application     *string `json:"application"`
	Environment     *string `json:"environment"`
	DeployedVersion *string `json:"deployedVersion"`
	Reason          string  `json:"reason"`
}

type tableContent struct {
	Claims  []GrantedClaim `json:"claims"`
	Refused []RefusedClaim `json:"refused"`
}

// Service manages public.yml recording, claim table derivation, rollout checks, and port ownership.
type Service struct {
	Pool          *db.Pool
	GitHost       *peers.GitHostClient
	Driver        *swarm.Driver
	TrustAnchors  func() string // current QITS_TRUST_ANCHORS PEM
	QueueRedeploy func(ctx context.Context, app, envName, why string) error
	// NewHostCookies counts the cookie names of the public paths on the projects' public hosts
	// in an environment (endpoints.Service). A browser counts them with this host's.
	NewHostCookies func(ctx context.Context, environmentID string) (int, error)
	Log            *slog.Logger

	mu         sync.Mutex
	rolloutLog map[string]time.Time      // when a redeploy for a content was accepted
	refusals   map[string]rolloutRefusal // the refusal logged last, by environment and application
}

// rolloutRefusal is a redeploy that was not accepted: for which content, and why.
type rolloutRefusal struct{ content, reason string }

func (s *Service) log() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.Default()
}

// Record fetches and persists .config/qits/public[.variant].yml at refs/tags/<version>.
func (s *Service) Record(ctx context.Context, ref peers.RepositoryRef, appName, version, variant string) {
	if s.GitHost == nil || appName == "" || version == "" {
		return
	}
	path := ".config/qits/public.yml"
	if variant != "" {
		path = ".config/qits/public." + variant + ".yml"
	}
	id := appName + "@" + version
	blob, err := s.GitHost.ReadBlob(ctx, ref, "refs/tags/"+version, path)
	if err != nil {
		var be *peers.BlobError
		if errors.As(err, &be) && be.Retryable {
			if _, getErr := store.New(s.Pool).GetPublicDeclaration(ctx, id); getErr == nil {
				return
			}
		}
		reason := err.Error()
		_ = store.New(s.Pool).UpsertPublicDeclaration(ctx, store.UpsertPublicDeclarationParams{
			ID:              id,
			ApplicationName: appName,
			Version:         version,
			Claims:          nil,
			Refused:         &reason,
			ReadAt:          time.Now().UTC(),
		})
		return
	}
	if !blob.Found {
		_ = store.New(s.Pool).UpsertPublicDeclaration(ctx, store.UpsertPublicDeclarationParams{
			ID:              id,
			ApplicationName: appName,
			Version:         version,
			Claims:          []byte("[]"),
			Refused:         nil,
			ReadAt:          time.Now().UTC(),
		})
		return
	}
	decl, parseErr := ParseDeclaration(blob.Content, path+" of "+appName+"@"+version)
	claims := decl.Claims
	if parseErr != nil {
		reason := parseErr.Error()
		_ = store.New(s.Pool).UpsertPublicDeclaration(ctx, store.UpsertPublicDeclarationParams{
			ID:              id,
			ApplicationName: appName,
			Version:         version,
			Claims:          nil,
			Refused:         &reason,
			ReadAt:          time.Now().UTC(),
		})
		return
	}
	raw := encodeStoredClaims(claims)
	_ = store.New(s.Pool).UpsertPublicDeclaration(ctx, store.UpsertPublicDeclarationParams{
		ID:              id,
		ApplicationName: appName,
		Version:         version,
		Claims:          raw,
		Refused:         nil,
		ReadAt:          time.Now().UTC(),
	})
}

// Current builds (or returns unchanged cached) the ClaimTableDTO matching PublicClaimTables.current.
func (s *Service) Current(ctx context.Context) (ClaimTableDTO, error) {
	q := store.New(s.Pool)
	envs, err := q.ListEnvironments(ctx)
	if err != nil {
		return ClaimTableDTO{}, err
	}
	envNames := make(map[string]string, len(envs))
	for _, e := range envs {
		envNames[e.ID] = e.Name
	}
	rows, err := q.ListActiveAndDeployingDeployments(ctx)
	if err != nil {
		return ClaimTableDTO{}, err
	}
	storedTable, storedErr := q.GetPublicClaimTable(ctx)
	var prevDTO *ClaimTableDTO
	if storedErr == nil {
		var d ClaimTableDTO
		if json.Unmarshal(storedTable.Body, &d) == nil {
			prevDTO = &d
		}
	} else if !errors.Is(storedErr, pgx.ErrNoRows) {
		return ClaimTableDTO{}, storedErr
	}

	claims, refused, err := s.evaluate(ctx, q, rows, envNames, prevDTO)
	if err != nil {
		return ClaimTableDTO{}, err
	}
	hash := ContentHash(claims, refused)
	if storedErr == nil && storedTable.ContentHash == hash && prevDTO != nil {
		prevDTO.Issuers = issuersOf(prevDTO.Claims)
		return *prevDTO, nil
	}
	var prevVer *int64
	if storedErr == nil {
		v := storedTable.Version
		prevVer = &v
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	nextVer := egress.NextTableVersion(prevVer, now)
	dto := ClaimTableDTO{
		Version: nextVer,
		Claims:  claims,
		Refused: refused,
		Issuers: issuersOf(claims),
	}
	body, _ := json.Marshal(dto)
	if err := q.UpsertPublicClaimTable(ctx, store.UpsertPublicClaimTableParams{
		Version:     nextVer,
		ContentHash: hash,
		Body:        body,
		BuiltAt:     now,
	}); err != nil {
		return ClaimTableDTO{}, err
	}
	return dto, nil
}

// CookieRefusal simulates deploying app@version into entryEnvIDs and returns any cookie limit error.
func (s *Service) CookieRefusal(ctx context.Context, appName, version string, entryEnvIDs []string) string {
	q := store.New(s.Pool)
	envs, err := q.ListEnvironments(ctx)
	if err != nil {
		return ""
	}
	envNames := make(map[string]string, len(envs))
	for _, e := range envs {
		envNames[e.ID] = e.Name
	}
	rows, err := q.ListActiveAndDeployingDeployments(ctx)
	if err != nil {
		return ""
	}
	targetEnvs := map[string]bool{}
	for _, eid := range entryEnvIDs {
		targetEnvs[eid] = true
	}
	sim := make([]store.PdDeployment, 0, len(rows)+len(entryEnvIDs))
	for _, r := range rows {
		if r.ApplicationName == appName && r.EnvironmentID != nil && targetEnvs[*r.EnvironmentID] {
			continue
		}
		sim = append(sim, r)
	}
	for _, eid := range entryEnvIDs {
		eCopy := eid
		vCopy := version
		sim = append(sim, store.PdDeployment{
			ApplicationName: appName,
			EnvironmentID:   &eCopy,
			Version:         &vCopy,
			Status:          "QUEUED",
			Seq:             int64Ptr(math.MaxInt64),
		})
	}
	var prevDTO *ClaimTableDTO
	if stored, err := q.GetPublicClaimTable(ctx); err == nil {
		var d ClaimTableDTO
		if json.Unmarshal(stored.Body, &d) == nil {
			prevDTO = &d
		}
	}
	claims, refused, err := s.evaluate(ctx, q, sim, envNames, prevDTO)
	if err != nil {
		return ""
	}
	for _, r := range refused {
		if strings.HasPrefix(r.Reason, "public cookies over the limit: ") {
			envStr := ""
			if r.Environment != nil {
				envStr = *r.Environment
			}
			return fmt.Sprintf("%s (in %s, if %s@%s deploys)", r.Reason, envStr, appName, version)
		}
	}
	// With the new hosts, but only for a release that adds a name: another one is not to blame.
	for _, eid := range entryEnvIDs {
		names := cookieCount(claims, envNames[eid])
		if s.NewHostCookies == nil || names == 0 {
			continue
		}
		others, err := s.NewHostCookies(ctx, eid)
		if err != nil || names+others <= MaxCookiesTotal {
			continue
		}
		if had, err := s.CookieCount(ctx, eid); err != nil || names <= had {
			continue
		}
		return fmt.Sprintf("public cookies over the limit: this host and the projects' public hosts would have %d cookie names together, at most %d; %d are of theirs (in %s, if %s@%s deploys)",
			names+others, MaxCookiesTotal, others, envNames[eid], appName, version)
	}
	return ""
}

// CookieCount is how many cookie names the claims of an environment declare, each application's
// counted by itself as the limit does.
func (s *Service) CookieCount(ctx context.Context, environmentID string) (int, error) {
	q := store.New(s.Pool)
	env, err := q.GetEnvironmentByID(ctx, environmentID)
	if err != nil {
		return 0, err
	}
	rows, err := q.ListActiveAndDeployingDeployments(ctx)
	if err != nil {
		return 0, err
	}
	var prev *ClaimTableDTO
	if stored, err := q.GetPublicClaimTable(ctx); err == nil {
		var d ClaimTableDTO
		if json.Unmarshal(stored.Body, &d) == nil {
			prev = &d
		}
	}
	claims, _, err := s.evaluate(ctx, q, rows, map[string]string{env.ID: env.Name}, prev)
	return cookieCount(claims, env.Name), err
}

func cookieCount(claims []GrantedClaim, envName string) int {
	names := map[string]bool{}
	for _, c := range claims {
		if c.Environment != nil && *c.Environment == envName {
			for _, name := range c.Cookies {
				names[c.Principal+"|"+name] = true
			}
		}
	}
	return len(names)
}

func (s *Service) evaluate(ctx context.Context, q *store.Queries, rows []store.PdDeployment, envNames map[string]string, prev *ClaimTableDTO) ([]GrantedClaim, []RefusedClaim, error) {
	type cand struct {
		envID   string
		envName string
		app     string
		version string
		seq     int64
		holds   bool
	}
	// Dedupe to oldest seq per (envId, app, version).
	dedup := map[string]cand{}
	for _, r := range rows {
		if r.Version == nil || *r.Version == "" || r.EnvironmentID == nil {
			continue
		}
		envName, ok := envNames[*r.EnvironmentID]
		if !ok {
			continue
		}
		k := *r.EnvironmentID + "\n" + r.ApplicationName + "\n" + *r.Version
		rSeq := int64(math.MaxInt64)
		if r.Seq != nil {
			rSeq = *r.Seq
		}
		if existing, exists := dedup[k]; !exists || rSeq < existing.seq {
			dedup[k] = cand{
				envID:   *r.EnvironmentID,
				envName: envName,
				app:     r.ApplicationName,
				version: *r.Version,
				seq:     rSeq,
			}
		}
	}

	declIDs := make([]string, 0, len(dedup))
	for _, c := range dedup {
		declIDs = append(declIDs, c.app+"@"+c.version)
	}
	declMap := map[string]store.PdPublicDeclaration{}
	if len(declIDs) > 0 {
		decls, err := q.ListPublicDeclarationsByIDs(ctx, declIDs)
		if err != nil {
			return nil, nil, err
		}
		for _, d := range decls {
			declMap[d.ID] = d
		}
	}

	// Build previous holder set (envName|principal|prefix).
	prevHeld := map[string]bool{}
	if prev != nil {
		for _, cl := range prev.Claims {
			env := ""
			if cl.Environment != nil {
				env = *cl.Environment
			}
			prevHeld[env+"|"+cl.Principal+"|"+cl.Prefix] = true
		}
	}

	cands := make([]cand, 0, len(dedup))
	for _, c := range dedup {
		dec, ok := declMap[c.app+"@"+c.version]
		if !ok {
			continue
		}
		if dec.Refused == nil {
			for _, dc := range decodeStoredClaims(dec.Claims) {
				if prevHeld[c.envName+"|application:"+c.app+"|"+dc.Prefix] {
					c.holds = true
					break
				}
			}
		}
		cands = append(cands, c)
	}

	slices.SortFunc(cands, func(a, b cand) int {
		if a.holds != b.holds {
			if a.holds {
				return -1
			}
			return 1
		}
		if a.seq != b.seq {
			if a.seq < b.seq {
				return -1
			}
			return 1
		}
		if cmp := strings.Compare(a.app, b.app); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.version, b.version)
	})

	byEnvGranted := map[string][]GrantedClaim{}
	refused := make([]RefusedClaim, 0)

	for _, c := range cands {
		dec := declMap[c.app+"@"+c.version]
		principal := "application:" + c.app
		appCopy, envCopy, verCopy := c.app, c.envName, c.version

		if dec.Refused != nil {
			refused = append(refused, RefusedClaim{
				Principal:       principal,
				Application:     &appCopy,
				Environment:     &envCopy,
				DeployedVersion: &verCopy,
				Reason:          *dec.Refused,
			})
			continue
		}
		declared := decodeStoredClaims(dec.Claims)
		if len(declared) == 0 {
			continue
		}
		if prob := ValidateClaims(declared); prob != "" {
			refused = append(refused, RefusedClaim{
				Principal:       principal,
				Application:     &appCopy,
				Environment:     &envCopy,
				DeployedVersion: &verCopy,
				Reason:          "stored public.yml no longer passes: " + prob,
			})
			continue
		}

		// Overlap check against other principals in same env.
		existing := byEnvGranted[c.envName]
		overlapReason := ""
		for _, dc := range declared {
			for _, g := range existing {
				if g.Principal != principal && Overlaps(dc.Prefix, g.Prefix) {
					overlapReason = fmt.Sprintf("`%s` overlaps `%s` held by %s", dc.Prefix, g.Prefix, g.Principal)
					break
				}
			}
			if overlapReason != "" {
				break
			}
		}
		if overlapReason != "" {
			refused = append(refused, RefusedClaim{
				Principal:       principal,
				Application:     &appCopy,
				Environment:     &envCopy,
				DeployedVersion: &verCopy,
				Reason:          overlapReason,
			})
			continue
		}

		// Tentatively merge and check cookie limits.
		trial := slices.Clone(existing)
		for _, dc := range declared {
			merged := false
			for i := range trial {
				if trial[i].Principal == principal && trial[i].Prefix == dc.Prefix {
					trial[i].Cookies = unionStrings(trial[i].Cookies, dc.Cookies)
					trial[i].Access = KeyOnly(NarrowerAccess(trial[i].Access, dc.Access))
					trial[i].Issuer = trial[i].Issuer || dc.Issuer
					merged = true
					break
				}
			}
			if !merged {
				trial = append(trial, GrantedClaim{
					Principal:       principal,
					Application:     &appCopy,
					Environment:     &envCopy,
					DeployedVersion: &verCopy,
					Prefix:          dc.Prefix,
					Cookies:         slices.Clone(dc.Cookies),
					Access:          KeyOnly(dc.Access),
					Issuer:          dc.Issuer,
				})
			}
		}

		if cookieErr := checkCookieLimits(trial, principal); cookieErr != "" {
			refused = append(refused, RefusedClaim{
				Principal:       principal,
				Application:     &appCopy,
				Environment:     &envCopy,
				DeployedVersion: &verCopy,
				Reason:          cookieErr,
			})
			continue
		}
		byEnvGranted[c.envName] = trial
	}

	claims := make([]GrantedClaim, 0)
	for _, list := range byEnvGranted {
		claims = append(claims, list...)
	}
	slices.SortFunc(claims, func(a, b GrantedClaim) int {
		if cmp := compareNullStr(a.Environment, b.Environment); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.Prefix, b.Prefix)
	})
	slices.SortFunc(refused, func(a, b RefusedClaim) int {
		if cmp := strings.Compare(a.Principal, b.Principal); cmp != 0 {
			return cmp
		}
		if cmp := compareNullStr(a.Environment, b.Environment); cmp != 0 {
			return cmp
		}
		return compareNullStr(a.DeployedVersion, b.DeployedVersion)
	})
	return claims, refused, nil
}

func checkCookieLimits(claims []GrantedClaim, principal string) string {
	byPrincipal := map[string]map[string]bool{}
	for _, cl := range claims {
		if len(cl.Cookies) == 0 {
			continue
		}
		if byPrincipal[cl.Principal] == nil {
			byPrincipal[cl.Principal] = map[string]bool{}
		}
		for _, ck := range cl.Cookies {
			byPrincipal[cl.Principal][ck] = true
		}
	}
	if own := len(byPrincipal[principal]); own > MaxCookiesPerApplication {
		return fmt.Sprintf("public cookies over the limit: %s would declare %d cookie names, at most %d per application",
			principal, own, MaxCookiesPerApplication)
	}
	total := 0
	principals := make([]string, 0, len(byPrincipal))
	for p, set := range byPrincipal {
		total += len(set)
		principals = append(principals, p)
	}
	if total > MaxCookiesTotal {
		slices.Sort(principals)
		holders := make([]string, 0, len(principals))
		for _, p := range principals {
			holders = append(holders, fmt.Sprintf("%s (%d)", p, len(byPrincipal[p])))
		}
		return fmt.Sprintf("public cookies over the limit: the table would declare %d cookie names, at most %d in all; names held by %s",
			total, MaxCookiesTotal, strings.Join(holders, ", "))
	}
	return ""
}

// ForEnvironment filters a ClaimTableDTO to a single environment's rows keeping Version. Its
// Issuers are those of the environment, and its claims carry no Issuer: this is the table that
// qits-public is handed.
func ForEnvironment(table ClaimTableDTO, envName string) ClaimTableDTO {
	out := ClaimTableDTO{
		Version: table.Version,
		Claims:  make([]GrantedClaim, 0),
		Refused: make([]RefusedClaim, 0),
	}
	for _, c := range table.Claims {
		if c.Environment != nil && *c.Environment == envName {
			out.Claims = append(out.Claims, c)
		}
	}
	out.Issuers = issuersOf(out.Claims)
	for i := range out.Claims {
		out.Claims[i].Issuer = false
		out.Claims[i].Access = KeyOnly(out.Claims[i].Access)
	}
	for _, r := range table.Refused {
		if r.Environment != nil && *r.Environment == envName {
			out.Refused = append(out.Refused, r)
		}
	}
	return out
}

// issuersOf is the sorted principals of the claims that come from a file with `issuer: true`, nil
// for none.
func issuersOf(claims []GrantedClaim) []string {
	var out []string
	for _, c := range claims {
		if c.Issuer && !slices.Contains(out, c.Principal) {
			out = append(out, c.Principal)
		}
	}
	slices.Sort(out)
	return out
}

// digestClaim is what Digest hashes of a claim, the bytes of a GrantedClaim before qits-5197 as long
// as the access is open: the digest of such a table did not change, and no qits-public was
// restarted for nothing.
type digestClaim struct {
	Principal       string   `json:"principal"`
	Application     *string  `json:"application"`
	Environment     *string  `json:"environment"`
	DeployedVersion *string  `json:"deployedVersion"`
	Prefix          string   `json:"prefix"`
	Cookies         []string `json:"cookies,omitempty"`
	Access          string   `json:"access,omitempty"` // key only
}

// Digest fingerprints what qits-public decides by: principal, prefix, cookie names and a key access
// of the granted claims, and the issuers. The deployed versions and the refusals change with
// releases that change no path, and a new digest restarts qits-public (qits-5001).
func Digest(table ClaimTableDTO) string {
	claims := make([]digestClaim, len(table.Claims))
	for i, c := range table.Claims {
		claims[i] = digestClaim{Principal: c.Principal, Prefix: c.Prefix, Cookies: slices.Sorted(slices.Values(c.Cookies))}
		if c.Access == AccessKey {
			claims[i].Access = AccessKey
		}
	}
	issuers := table.Issuers
	if len(issuers) == 0 {
		issuers = nil
	}
	raw, _ := json.Marshal(struct {
		Claims  []digestClaim  `json:"claims"`
		Refused []RefusedClaim `json:"refused"`
		Issuers []string       `json:"issuers,omitempty"`
	}{Claims: claims, Issuers: slices.Sorted(slices.Values(issuers))})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// ContentHash hashes claims and refused arrays matching PublicClaimTables.digest.
func ContentHash(claims []GrantedClaim, refused []RefusedClaim) string {
	raw, _ := json.Marshal(tableContent{Claims: claims, Refused: refused})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// TrustAnchorsDigest hashes a PEM bundle identically to DeploymentDriver.trustAnchorsDigest.
func TrustAnchorsDigest(pem string) string {
	if strings.TrimSpace(pem) == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(pem))
	return hex.EncodeToString(sum[:])
}

// CheckRollout implements PublicNameRollout.check, queuing live redeploys when a public_name
// service's claims digest or trust-anchors digest has drifted. One that is refused is asked for again
// at the next look, and logged only when the refusal is a new one.
func (s *Service) CheckRollout(ctx context.Context) {
	if s.Driver == nil || s.QueueRedeploy == nil {
		return
	}
	// Each service with a public name is looked at for itself. One in a silent swarm has its turn when it is known again.
	svcs, _, ok := s.Driver.ServicesInReach(ctx)
	if !ok {
		return
	}
	table, err := s.Current(ctx)
	if err != nil {
		return
	}
	envs, err := store.New(s.Pool).ListEnvironments(ctx)
	if err != nil {
		return
	}
	envByID := make(map[string]string, len(envs))
	for _, e := range envs {
		envByID[e.ID] = e.Name
	}

	heldAnchors := ""
	if s.TrustAnchors != nil {
		heldAnchors = TrustAnchorsDigest(s.TrustAnchors())
	}

	now := time.Now()
	for _, svc := range svcs {
		if !strings.EqualFold(svc.Label(domain.LabelPublicName), "true") {
			continue
		}
		app := strings.TrimSpace(svc.Label(domain.LabelAppName))
		envID := strings.TrimSpace(svc.Label(domain.LabelEnvironment))
		envName := envByID[envID]
		if app == "" || envName == "" {
			continue
		}
		claimsDigest := Digest(ForEnvironment(table, envName))
		targetAnchors := heldAnchors
		if targetAnchors == "" {
			targetAnchors = svc.Label(domain.LabelTrustAnchors)
		}
		var why []string
		if svc.Label(domain.LabelPublicClaims) != claimsDigest {
			why = append(why, "the public claim table changed")
		}
		if targetAnchors != "" && svc.Label(domain.LabelTrustAnchors) != targetAnchors {
			why = append(why, "the trust-anchor bundle changed")
		}
		place := envID + "|" + app + "|"
		dedupeKey := place + claimsDigest + "|" + targetAnchors
		s.mu.Lock()
		// Only the last rollout asked for, and not yet seen live, is held back: a table can return
		// to an earlier content within the window.
		maps.DeleteFunc(s.rolloutLog, func(k string, _ time.Time) bool {
			return strings.HasPrefix(k, place) && (len(why) == 0 || k != dedupeKey)
		})
		if len(why) == 0 {
			delete(s.refusals, place)
			s.mu.Unlock()
			continue
		}
		if last, exists := s.rolloutLog[dedupeKey]; exists && now.Sub(last) < RolloutDedupeWindow {
			s.mu.Unlock()
			continue
		}
		s.mu.Unlock()
		err := s.QueueRedeploy(ctx, app, envName, strings.Join(why, " and "))
		if s.noteRollout(place, dedupeKey, now, err) {
			s.log().Warn("public-name rollout redeploy failed; it is tried again", "application", app, "environment", envName, "error", err)
		}
	}
}

// noteRollout remembers the answer to a redeploy asked for, and says whether it is a refusal to log.
func (s *Service) noteRollout(place, content string, at time.Time, err error) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil {
		if s.rolloutLog == nil {
			s.rolloutLog = map[string]time.Time{}
		}
		s.rolloutLog[content] = at
		delete(s.refusals, place)
		return false
	}
	refusal := rolloutRefusal{content: content, reason: err.Error()}
	if s.refusals[place] == refusal {
		return false
	}
	if s.refusals == nil {
		s.refusals = map[string]rolloutRefusal{}
	}
	s.refusals[place] = refusal
	return true
}

// ReleasePublishOwners removes any pd_publish_owner entries held by appName in envID.
func (s *Service) ReleasePublishOwners(ctx context.Context, envID, appName string) error {
	rows, err := store.New(s.Pool).ListPublishOwnersByEnvironment(ctx, envID)
	if err != nil {
		return err
	}
	for _, r := range rows {
		if r.ApplicationName == appName {
			if err := store.New(s.Pool).DeletePublishOwnerByID(ctx, r.ID); err != nil {
				return err
			}
		}
	}
	return nil
}

// encodeStoredClaims writes the list of pd_public_declaration.claims: a claim with no cookies, open
// and of no issuer is its prefix, any other one an object, {prefix, cookies, access, issuer} with
// only what is not the default. An older deployer reads the prefix and the cookies of either, and
// takes the rest as open and no issuer.
func encodeStoredClaims(claims []DeclaredClaim) []byte {
	arr := make([]any, 0, len(claims))
	for _, c := range claims {
		if len(c.Cookies) == 0 && c.Access == "" && !c.Issuer {
			arr = append(arr, c.Prefix)
		} else {
			arr = append(arr, c)
		}
	}
	raw, _ := json.Marshal(arr)
	return raw
}

func decodeStoredClaims(raw []byte) []DeclaredClaim {
	if len(raw) == 0 {
		return nil
	}
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil
	}
	out := make([]DeclaredClaim, 0, len(items))
	for _, it := range items {
		var s string
		if json.Unmarshal(it, &s) == nil {
			out = append(out, DeclaredClaim{Prefix: s})
			continue
		}
		var dc DeclaredClaim
		if json.Unmarshal(it, &dc) == nil && dc.Prefix != "" {
			if dc.Access == AccessOpen {
				dc.Access = ""
			}
			out = append(out, dc) // another access is refused by ValidateClaims
		}
	}
	return out
}

func unionStrings(a, b []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(a)+len(b))
	for _, s := range a {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	for _, s := range b {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

func int64Ptr(v int64) *int64 { return &v }

func compareNullStr(a, b *string) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}
	return strings.Compare(*a, *b)
}
