// Package publicedge asks the public ingress which paths are live (qits-5261), says where that differs
// from what is declared, and raises the alarm when it stays so. Only the ingress knows what is live: a
// path is, while its service holds a session there.
package publicedge

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/metric"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-integrations-golib/trust"
)

const (
	pollEvery = 30 * time.Second
	// An ingress that gives no status logs a line for each question, so it is asked less often.
	pollUnsupported = 5 * time.Minute
	pollWithin      = 45 * time.Second

	// downGrace is how long a path may be down, or claimed by two services, before the alarm: a restart
	// takes less.
	downGrace = 3 * time.Minute
	// undeclaredGrace is how long a path may be live that is not declared. During a deployment the
	// credential states the paths of both releases, so a new one may be live before the deployment has
	// settled.
	undeclaredGrace = 10 * time.Minute
	// After a longer gap between two answers the time in between does not count as down.
	maxGap = 90 * time.Second

	ratesOver = 5 * time.Minute
)

// The gauges that .config/qits/observability.yml has rules on.
const (
	MetricDown       = "qits.public.edge.paths.down"
	MetricUndeclared = "qits.public.edge.paths.undeclared"
	MetricSilent     = "qits.public.edge.silent"
	MetricConflicts  = "qits.public.edge.paths.conflicting"
)

// Service asks the ingress and keeps its last good answer, in memory.
type Service struct {
	// Declared are the paths that may have a public host (endpoints.Service.PlatformPaths).
	Declared func(ctx context.Context) ([]endpoints.Shown, error)
	// Running is a host to ask the ingress at, and whether one is deployed (publicingress.Service.Running).
	Running     func(ctx context.Context) (host string, deployed bool, err error)
	Certificate *trust.Workload
	Domain      string
	Log         *slog.Logger

	now func() time.Time                                        // the tests' clock
	ask func(ctx context.Context, host string) (*status, error) // the tests' ingress

	mu      sync.Mutex
	state   apigen.PublicEdgeState
	askedAt time.Time // of last
	last    *status
	samples []sample
	clocks  map[key]*clock
	// conflicts are those of last, by what they are between.
	conflicts map[conflict]conflict
	silent    time.Time // since when the ingress was asked and gave no answer, zero while it does
}

// key is one path of one application: two may have the same one while one takes it over.
type key struct{ host, path, application string }

func (p pathStatus) key() key {
	return key{p.Host, p.Path, strings.TrimPrefix(p.Principal, "application:")}
}

type sample struct {
	at       time.Time
	requests map[key]int64
}

// clock is a difference that lasts.
type clock struct {
	difference apigen.PublicEdgePathDifference
	since      time.Time // it was first seen
	counts     time.Time // the grace period began
	alarmed    bool
}

func (s *Service) log() *slog.Logger { return cmp.Or(s.Log, slog.Default()) }

func (s *Service) time() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

// Run asks until ctx ends. Nothing else waits for it: what fails here is only said in the answer.
func (s *Service) Run(ctx context.Context) {
	for {
		s.Poll(ctx)
		s.mu.Lock()
		wait := pollEvery
		if s.state == apigen.PublicEdgeStateUnsupported {
			wait = pollUnsupported
		}
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// Poll asks once.
func (s *Service) Poll(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, pollWithin)
	defer cancel()
	answer, err := s.question(ctx)
	switch {
	case errors.Is(err, errAbsent):
		s.failed(apigen.PublicEdgeStateAbsent, err)
		return
	case errors.Is(err, errUnsupported):
		s.failed(apigen.PublicEdgeStateUnsupported, err)
		return
	case err != nil:
		s.failed(apigen.PublicEdgeStateUnreachable, err)
		return
	}
	at := s.time()
	declared, err := s.Declared(ctx)
	if err != nil {
		s.log().Warn("the declared endpoints could not be read, so the public ingress is not compared with them now", "error", err)
	}
	s.answered(answer, at, declared, err == nil)
}

var (
	errAbsent = errors.New("no public ingress is deployed")
	// errSilent: the ingress was asked. What fails before that is no fault of it.
	errSilent = errors.New("the ingress gave no answer")
)

func (s *Service) question(ctx context.Context) (*status, error) {
	host, deployed, err := s.Running(ctx)
	switch {
	case err != nil:
		return nil, err
	case !deployed:
		return nil, errAbsent
	case host == "":
		return nil, errors.New("no public path is served, so there is no host to ask the ingress at")
	}
	ask := s.ask
	if ask == nil {
		if err := s.renew(ctx); err != nil {
			return nil, err
		}
		ask = asker{certificate: s.Certificate.GetClientCertificate, roots: trust.EnvPool()}.ask
	}
	answer, err := ask(ctx, host)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errSilent, err)
	}
	return answer, nil
}

// renew gets a workload certificate when there is none or two thirds of its life are over. While the
// one held is valid, a failure is not an error.
func (s *Service) renew(ctx context.Context) error {
	now := time.Now()
	held := func(c *tls.Certificate, share time.Duration) bool {
		return c != nil && c.Leaf != nil && now.Before(c.Leaf.NotBefore.Add(c.Leaf.NotAfter.Sub(c.Leaf.NotBefore)*share/3))
	}
	if held(s.Certificate.Current(), 2) {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := s.Certificate.Renew(ctx); err != nil && !held(s.Certificate.Current(), 3) {
		return fmt.Errorf("no workload certificate: %w", err)
	}
	return nil
}

func (s *Service) failed(state apigen.PublicEdgeState, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != state {
		s.log().Warn("the public ingress did not say what it serves", "state", state.String(), "error", err)
	}
	s.state = state
	switch {
	case state != apigen.PublicEdgeStateUnreachable || !errors.Is(err, errSilent):
		s.silent = time.Time{}
	case s.silent.IsZero():
		s.silent = s.time()
	}
}

func (s *Service) answered(answer *status, at time.Time, declared []endpoints.Shown, compare bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != apigen.PublicEdgeStateOk {
		s.log().Info("the public ingress says what it serves", "paths", len(answer.Paths), "startedAt", answer.StartedAt)
	}
	restarted := s.last == nil || !s.last.StartedAt.Equal(answer.StartedAt)
	// The paths are dark while the ingress restarts, and nobody knows what they were in a gap.
	again := restarted || at.Sub(s.askedAt) > maxGap
	s.state, s.last, s.askedAt, s.silent = apigen.PublicEdgeStateOk, answer, at, time.Time{}

	s.contend(answer.Conflicts)
	if restarted {
		s.samples = nil
	}
	now := sample{at: at, requests: map[key]int64{}}
	for _, p := range answer.Paths {
		now.requests[p.key()] = p.Requests
	}
	s.samples = append(slices.DeleteFunc(s.samples, func(old sample) bool { return at.Sub(old.at) > ratesOver }), now)

	if compare {
		s.watch(at, again, s.rows(declared))
	}
}

// contend keeps which conflicts there are. Each has one line when it begins, a WARN like the paths that
// are down, and one when it is over. The ingress says so in its own log, which nobody collects.
func (s *Service) contend(now []conflict) {
	conflicts := map[conflict]conflict{}
	for _, c := range now {
		conflicts[c.between()] = c
		if _, had := s.conflicts[c.between()]; !had {
			s.log().Warn("two services claim one public path, and the first one keeps it", c.attributes()...)
		}
	}
	for k, c := range s.conflicts {
		if _, still := conflicts[k]; !still {
			s.log().Info("a public path is claimed by one service again", c.attributes()...)
		}
	}
	s.conflicts = conflicts
}

func (c conflict) attributes() []any {
	return []any{"path", c.url(), "holder", application(c.Holder), "claimant", application(c.Claimant), "since", c.Since}
}

func (c conflict) url() string { return row{key: key{host: c.Host, path: c.Path}}.url() }

func application(principal string) string { return strings.TrimPrefix(principal, "application:") }

// projectOf is the project of a public host (publicingress.Host).
func projectOf(host string) string {
	project, _, _ := strings.Cut(host, ".")
	return project
}

// conflicting counts the conflicts that last: a service that is renamed runs beside its predecessor for a
// moment, and both have its paths. It is not known while the ingress cannot be asked.
func (s *Service) conflicting() (n int64, known bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conflicts {
		if s.time().Sub(c.Since) >= downGrace {
			n++
		}
	}
	return n, s.state == apigen.PublicEdgeStateOk
}

// watch keeps since when each difference lasts, and raises the alarm once for each that lasts too long.
//
// The alarm is a gauge with a rule, which opens the ticket and closes it. The log line is a WARN on
// purpose: the first ERROR of a kind is an error issue of its own in qits-observability, for which the
// desk is asked to file a second ticket, and which only a person can close.
func (s *Service) watch(at time.Time, again bool, rows []row) {
	clocks := map[key]*clock{}
	for _, r := range rows {
		difference := r.difference()
		c := s.clocks[r.key]
		if difference == apigen.PublicEdgePathDifferenceNone {
			if c != nil && c.alarmed {
				s.log().Info("a public path is as declared again", "url", r.url(), "application", r.application, "was", c.difference.String(), "since", c.since)
			}
			continue
		}
		if c == nil || c.difference != difference {
			c = &clock{difference: difference, since: at, counts: at}
		}
		clocks[r.key] = c
		grace, what := undeclaredGrace, "a public path that is not declared is live, longer than a deployment takes"
		if difference == apigen.PublicEdgePathDifferenceDown {
			grace, what = downGrace, "a declared public path is down: its service holds no session with the public ingress"
			if again {
				c.counts = at
			}
		}
		if !c.alarmed && at.Sub(c.counts) >= grace {
			c.alarmed = true
			s.log().Warn(what, "url", r.url(), "application", r.application, "since", c.since)
		}
	}
	s.clocks = clocks
}

// alarms counts the paths that the alarm is raised for. It is not known while the ingress cannot be asked.
func (s *Service) alarms() (down, undeclared int64, known bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != apigen.PublicEdgeStateOk {
		return 0, 0, false
	}
	for _, c := range s.clocks {
		switch {
		case !c.alarmed:
		case c.difference == apigen.PublicEdgePathDifferenceDown:
			down++
		default:
			undeclared++
		}
	}
	return down, undeclared, true
}

// silence is 1 once the ingress has given no answer for longer than a restart takes: then every public
// path may be down, and alarms says nothing of them.
func (s *Service) silence() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.silent.IsZero() || s.time().Sub(s.silent) < downGrace {
		return 0
	}
	return 1
}

// RegisterGauges registers one series for each alarm. While the ingress cannot be asked, those of the
// paths have no value.
func (s *Service) RegisterGauges(meter metric.Meter) error {
	down, err := meter.Int64ObservableGauge(MetricDown, metric.WithUnit("{path}"),
		metric.WithDescription("Public paths that are declared and stay down"))
	if err != nil {
		return err
	}
	undeclared, err := meter.Int64ObservableGauge(MetricUndeclared, metric.WithUnit("{path}"),
		metric.WithDescription("Public paths that stay live although they are not declared"))
	if err != nil {
		return err
	}
	conflicts, err := meter.Int64ObservableGauge(MetricConflicts, metric.WithUnit("{conflict}"),
		metric.WithDescription("Public paths that a service claims while another one holds them"))
	if err != nil {
		return err
	}
	silent, err := meter.Int64ObservableGauge(MetricSilent, metric.WithUnit("1"),
		metric.WithDescription("1 when the public ingress gives no answer and stays so"))
	if err != nil {
		return err
	}
	_, err = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		o.ObserveInt64(silent, s.silence())
		if d, u, known := s.alarms(); known {
			o.ObserveInt64(down, d)
			o.ObserveInt64(undeclared, u)
		}
		if n, known := s.conflicting(); known {
			o.ObserveInt64(conflicts, n)
		}
		return nil
	}, down, undeclared, conflicts, silent)
	return err
}

// row is one path, by what is declared, what the ingress says, or both.
type row struct {
	key
	declared *endpoints.Shown
	edge     *pathStatus
}

func (r row) url() string {
	return "https://" + r.host + ":" + strconv.Itoa(spec.PublicIngressPort) + r.path
}

func (r row) expected() bool { return r.declared != nil && r.declared.IsServed() }

// onDemand: its service opens the path only while somebody needs it, so it may be live or not.
func (r row) onDemand() bool { return r.declared != nil && r.declared.OnDemand }

func (r row) difference() apigen.PublicEdgePathDifference {
	switch live := r.edge != nil && r.edge.Live; {
	case r.expected() && !live && !r.onDemand():
		return apigen.PublicEdgePathDifferenceDown
	case live && !r.expected():
		return apigen.PublicEdgePathDifferenceUndeclared
	}
	return apigen.PublicEdgePathDifferenceNone
}

// rows joins declared with the last answer, sorted. The caller holds mu.
func (s *Service) rows(declared []endpoints.Shown) []row {
	byKey := map[key]row{}
	for i := range declared {
		e := &declared[i]
		k := key{publicingress.Host(e.ProjectSlug, s.Domain), e.Target, e.ApplicationName}
		// A path with other cookies is another endpoint: the one that is served says what is expected,
		// then the one that is deployed.
		if had := byKey[k].declared; had != nil && (had.IsServed() || !e.IsServed() && had.Deployed) {
			continue
		}
		byKey[k] = row{key: k, declared: e}
	}
	if s.last != nil {
		for i := range s.last.Paths {
			p := &s.last.Paths[i]
			r := byKey[p.key()]
			r.key, r.edge = p.key(), p
			byKey[r.key] = r
		}
	}
	out := make([]row, 0, len(byKey))
	for _, r := range byKey {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b row) int {
		return cmp.Or(cmp.Compare(a.host, b.host), cmp.Compare(a.path, b.path), cmp.Compare(a.application, b.application))
	})
	return out
}

// Live are the paths that are live by the last answer. They are not known while the ingress cannot be
// asked. endpoints.Service.List calls this, so it must not call back into the endpoints.
func (s *Service) Live() (live []endpoints.LivePath, known bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != apigen.PublicEdgeStateOk {
		return nil, false
	}
	for _, p := range s.last.Paths {
		if p.Live {
			live = append(live, endpoints.LivePath{Project: projectOf(p.Host), Application: application(p.Principal), Path: p.Path})
		}
	}
	return live, true
}

// Answer is what GET /deployments/api/public-edge answers.
func (s *Service) Answer(ctx context.Context) (apigen.PublicEdge, error) {
	declared, err := s.Declared(ctx)
	if err != nil {
		return apigen.PublicEdge{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	state := s.state
	if state.IsZero() {
		state = apigen.PublicEdgeStateUnreachable // not asked yet
	}
	var askedAt, startedAt *time.Time
	if s.last != nil {
		askedAt, startedAt = utc(&s.askedAt), utc(&s.last.StartedAt)
	}
	paths := []apigen.PublicEdgePath{}
	for _, r := range s.rows(declared) {
		paths = append(paths, s.shown(r, state == apigen.PublicEdgeStateOk))
	}
	conflicts := []apigen.PublicEdgeConflict{}
	if s.last != nil {
		for _, c := range s.last.Conflicts {
			conflicts = append(conflicts, apigen.PublicEdgeConflict{URL: c.url(), Holder: application(c.Holder), Claimant: application(c.Claimant), Since: c.Since.UTC()})
		}
	}
	return apigen.PublicEdge{State: state, AskedAt: askedAt, EdgeStartedAt: startedAt, Port: spec.PublicIngressPort, Paths: paths, Conflicts: conflicts}, nil
}

// shown is r as it is answered; asked is false while the ingress cannot be asked. The caller holds mu.
func (s *Service) shown(r row, asked bool) apigen.PublicEdgePath {
	project, refused := projectOf(r.host), false
	var id *string
	if e := r.declared; e != nil {
		project, id, refused = e.ProjectSlug, &e.ID, e.Refused != nil
	}
	var liveSince, lastRequestAt, differenceSince *time.Time
	var requests *int64
	if e := r.edge; e != nil {
		liveSince, requests, lastRequestAt = utc(e.LiveSince), &e.Requests, utc(e.LastRequestAt)
	}
	var live *bool
	difference := apigen.PublicEdgePathDifferenceUnknown
	if asked {
		is := r.edge != nil && r.edge.Live
		live, difference = &is, r.difference()
		if c := s.clocks[r.key]; c != nil && c.difference == difference {
			differenceSince = utc(&c.since)
		}
	}
	return apigen.PublicEdgePath{
		Host: r.host, Path: r.path, URL: r.url(), Project: project, Application: r.application, EndpointID: id,
		Expected: r.expected(), OnDemand: r.onDemand(), Live: live, Difference: difference, LiveSince: liveSince, DifferenceSince: differenceSince,
		Requests: requests, RequestsPerSecond: s.rate(r.key), LastRequestAt: lastRequestAt, Refused: refused,
	}
}

// rate is the requests per second over the samples. The caller holds mu.
func (s *Service) rate(k key) *float64 {
	first := slices.IndexFunc(s.samples, func(at sample) bool { _, ok := at.requests[k]; return ok })
	if first < 0 {
		return nil
	}
	from, to := s.samples[first], s.samples[len(s.samples)-1]
	last, ok := to.requests[k]
	seconds := to.at.Sub(from.at).Seconds()
	if !ok || seconds <= 0 || last < from.requests[k] {
		return nil
	}
	rate := float64(last-from.requests[k]) / seconds
	return &rate
}

func utc(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

// SetClock is for the tests.
func (s *Service) SetClock(now func() time.Time) { s.now = now }

// SetAsk is for the tests: ask answers with the JSON of a status.
func (s *Service) SetAsk(ask func(ctx context.Context, host string) ([]byte, error)) {
	s.ask = func(ctx context.Context, host string) (*status, error) {
		raw, err := ask(ctx, host)
		if err != nil {
			return nil, err
		}
		out := new(status)
		return out, json.Unmarshal(raw, out)
	}
}
