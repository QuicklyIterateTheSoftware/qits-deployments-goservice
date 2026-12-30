package publicedge

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"gopkg.in/yaml.v3"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-integrations-golib/trust"
)

// bench is the service with a clock, declared endpoints and an ingress that a test sets.
type bench struct {
	*testing.T
	s         *Service
	now       time.Time
	started   time.Time
	paths     []pathStatus
	conflicts []conflict
	declared  []endpoints.Shown
	fails     error
	absent    bool
	log       bytes.Buffer
}

func newBench(t *testing.T) *bench {
	b := &bench{T: t, now: time.Date(2026, 12, 25, 9, 0, 0, 0, time.UTC)}
	b.started = b.now.Add(-time.Hour)
	b.s = &Service{
		Declared: func(context.Context) ([]endpoints.Shown, error) { return b.declared, nil },
		Running:  func(context.Context) (string, bool, error) { return edgeHost, !b.absent, nil },
		Domain:   "example.org", Log: slog.New(slog.NewTextHandler(&b.log, nil)),
	}
	b.s.now = func() time.Time { return b.now }
	b.s.ask = func(context.Context, string) (*status, error) {
		if b.fails != nil {
			return nil, b.fails
		}
		return &status{StartedAt: b.started, Paths: append([]pathStatus{}, b.paths...), Conflicts: b.conflicts}, nil
	}
	return b
}

func declares(path string) endpoints.Shown {
	return endpoints.Shown{ID: "id" + path, EnvironmentName: "dev", ProjectSlug: "nodes", ApplicationName: "nodes-control",
		Kind: "https", Target: path, Deployed: true, State: apigen.DeclaredEndpointStateAllowed}
}

func serves(path string, live bool) pathStatus {
	return pathStatus{Host: edgeHost, Path: path, Principal: "application:nodes-control", Live: live}
}

// polls asks every 30 seconds for d.
func (b *bench) polls(d time.Duration) {
	for until := b.now.Add(d); b.now.Before(until); {
		b.now = b.now.Add(pollEvery)
		b.s.Poll(b.Context())
	}
}

// alarmed is how many alarms are raised, and how many were ever logged.
func (b *bench) alarmed(down, undeclared int64, logged int) {
	b.Helper()
	d, u, known := b.s.alarms()
	if n := strings.Count(b.log.String(), " url=") - strings.Count(b.log.String(), "as declared again"); !known || d != down || u != undeclared || n != logged {
		b.Fatalf("known %v, down %d, undeclared %d, logged %d; want %d, %d, %d\n%s", known, d, u, n, down, undeclared, logged, b.log.String())
	}
	if strings.Contains(b.log.String(), "level=ERROR") {
		b.Fatalf("an ERROR opens an issue of its own beside the rule's ticket: %s", b.log.String())
	}
}

func (b *bench) path(path string) apigen.PublicEdgePath {
	b.Helper()
	for _, p := range b.answer().Paths {
		if p.Path == path {
			return p
		}
	}
	b.Fatalf("no path %s", path)
	return apigen.PublicEdgePath{}
}

func (b *bench) answer() apigen.PublicEdge {
	b.Helper()
	got, err := b.s.Answer(b.Context())
	if err != nil {
		b.Fatal(err)
	}
	return got
}

func TestAPathThatStaysDownIsAnAlarmOnce(t *testing.T) {
	b := newBench(t)
	b.declared = []endpoints.Shown{declares("/join"), declares("/up")}
	b.paths = []pathStatus{serves("/join", true), serves("/up", true)}
	b.polls(time.Minute)
	b.alarmed(0, 0, 0)

	b.paths[0].Live = false // a restart of the service
	b.polls(2 * time.Minute)
	b.paths[0].Live = true
	b.polls(time.Minute)
	b.alarmed(0, 0, 0)

	b.paths[0].Live = false
	since := b.now.Add(pollEvery)
	b.polls(3 * time.Minute)
	b.alarmed(0, 0, 0)
	b.polls(time.Minute)
	b.alarmed(1, 0, 1)
	if p := b.path("/join"); p.Difference != apigen.PublicEdgePathDifferenceDown || !p.DifferenceSince.Equal(since) || *p.Live || !p.Expected {
		t.Errorf("%+v", p)
	}
	b.polls(time.Hour)
	b.started = b.now // the ingress is deployed again, and the path is still the one that was down
	b.polls(time.Hour)
	b.alarmed(1, 0, 1)

	b.paths[0].Live = true
	b.polls(time.Minute)
	b.alarmed(0, 0, 1)
	b.paths[0].Live = false
	b.polls(5 * time.Minute)
	b.alarmed(1, 0, 2)
}

func TestADeploymentOfTheIngressStartsTheGraceAgain(t *testing.T) {
	b := newBench(t)
	b.declared, b.paths = []endpoints.Shown{declares("/join")}, []pathStatus{serves("/join", false)}
	b.polls(2*time.Minute + 30*time.Second)
	b.started = b.now
	b.polls(3 * time.Minute)
	b.alarmed(0, 0, 0)
	b.polls(time.Minute)
	b.alarmed(1, 0, 1)
}

func TestTheTimeInWhichNobodyKnowsIsNotDown(t *testing.T) {
	b := newBench(t)
	b.declared, b.paths = []endpoints.Shown{declares("/join")}, []pathStatus{serves("/join", false)}
	b.polls(time.Minute)
	b.fails = errors.New("no route")
	b.polls(10 * time.Minute)
	b.fails = nil
	b.polls(2 * time.Minute)
	b.alarmed(0, 0, 0)
	b.polls(2 * time.Minute)
	b.alarmed(1, 0, 1)
}

// A path that the ingress does not know has no session there, like any other that is down.
func TestAPathTheIngressDoesNotKnowIsDown(t *testing.T) {
	b := newBench(t)
	b.declared = []endpoints.Shown{declares("/join")}
	b.polls(3 * time.Minute)
	b.alarmed(0, 0, 0)
	if p := b.path("/join"); p.Difference != apigen.PublicEdgePathDifferenceDown || p.Requests != nil {
		t.Errorf("%+v", p)
	}
	b.polls(time.Minute)
	b.alarmed(1, 0, 1)
}

func TestAPathNobodyDeclaresIsAnAlarmAfterADeployment(t *testing.T) {
	b := newBench(t)
	refused, why := declares("/closed"), "/closed does not fit"
	refused.Refused = &why
	b.declared = []endpoints.Shown{refused}
	b.paths = []pathStatus{serves("/closed", true), serves("/gone", true), serves("/quiet", false)}
	b.polls(10 * time.Minute)
	b.alarmed(0, 0, 0)
	b.polls(time.Minute)
	b.alarmed(0, 2, 2)
	if p := b.path("/gone"); p.Difference != apigen.PublicEdgePathDifferenceUndeclared || p.EndpointID != nil || p.Expected || p.Project != "nodes" || p.Application != "nodes-control" ||
		p.URL != "https://nodes.public.example.org:8443/gone" {
		t.Errorf("%+v", p)
	}
	if p := b.path("/quiet"); p.Difference != apigen.PublicEdgePathDifferenceNone || p.DifferenceSince != nil {
		t.Errorf("%+v", p)
	}
	b.paths[0].Live = false
	b.polls(time.Minute)
	b.alarmed(0, 1, 2)
	if p := b.path("/closed"); !p.Refused || p.Expected || *p.Live || p.Difference != apigen.PublicEdgePathDifferenceNone || *p.EndpointID != "id/closed" {
		t.Errorf("%+v", p)
	}
}

func TestWhileTheIngressCannotBeAskedNothingIsDown(t *testing.T) {
	b := newBench(t)
	b.declared = []endpoints.Shown{declares("/join")}
	if a := b.answer(); a.State != apigen.PublicEdgeStateUnreachable || a.AskedAt != nil || len(a.Paths) != 1 || a.Port != 8443 {
		t.Errorf("not asked yet: %+v", a)
	}
	b.paths = []pathStatus{serves("/join", false)}
	b.paths[0].Requests = 7
	b.polls(5 * time.Minute)
	b.alarmed(1, 0, 1)
	asked := b.now
	for _, c := range []struct {
		fails  error
		absent bool
		state  apigen.PublicEdgeState
	}{
		{errors.New("no route"), false, apigen.PublicEdgeStateUnreachable},
		{errUnsupported, false, apigen.PublicEdgeStateUnsupported},
		{nil, true, apigen.PublicEdgeStateAbsent},
	} {
		b.fails, b.absent = c.fails, c.absent
		b.polls(time.Hour)
		a, p := b.answer(), b.path("/join")
		if a.State != c.state || !a.AskedAt.Equal(asked) || p.Live != nil || p.Difference != apigen.PublicEdgePathDifferenceUnknown || p.DifferenceSince != nil || *p.Requests != 7 {
			t.Errorf("%s: %+v %+v", c.state, a, p)
		}
		if _, _, known := b.s.alarms(); known {
			t.Errorf("%s: the alarms are known", c.state)
		}
	}
}

func TestTheRateIsOverFiveMinutesOfOneIngress(t *testing.T) {
	b := newBench(t)
	b.declared, b.paths = []endpoints.Shown{declares("/join")}, []pathStatus{serves("/join", true)}
	rate := func() float64 {
		t.Helper()
		if r := b.path("/join").RequestsPerSecond; r != nil {
			return *r
		}
		return -1
	}
	poll := func(more int64) { b.paths[0].Requests += more; b.polls(pollEvery) }
	poll(1000)
	if rate() != -1 {
		t.Error("one sample has a rate")
	}
	poll(60)
	if rate() != 2 {
		t.Errorf("rate %v", rate())
	}
	for range 10 {
		poll(15)
	}
	if rate() != 0.5 {
		t.Errorf("rate %v: the first minute is over", rate())
	}
	b.started, b.paths[0].Requests = b.now, 0
	poll(3)
	if rate() != -1 {
		t.Error("the samples of the ingress before count")
	}
	poll(3)
	if rate() != 0.1 {
		t.Errorf("rate %v", rate())
	}
}

// Another application has the path now: until the process of the one before ends, that one is live.
func TestTwoApplicationsHaveOnePathForATime(t *testing.T) {
	b := newBench(t)
	successor := declares("/join")
	successor.ApplicationName = "successor"
	b.declared, b.paths = []endpoints.Shown{successor}, []pathStatus{serves("/join", true)}
	b.polls(time.Minute)
	a := b.answer()
	if len(a.Paths) != 2 || a.Paths[0].Application != "nodes-control" || a.Paths[0].Difference != apigen.PublicEdgePathDifferenceUndeclared ||
		a.Paths[1].Application != "successor" || a.Paths[1].Difference != apigen.PublicEdgePathDifferenceDown {
		t.Errorf("%+v", a.Paths)
	}
}

func TestOnlyLivePathsAreLive(t *testing.T) {
	b := newBench(t)
	wants := func(known bool, want ...endpoints.LivePath) {
		t.Helper()
		if got, is := b.s.Live(); is != known || !slices.Equal(got, want) {
			t.Fatalf("%v %v, want %v %v", got, is, want, known)
		}
	}
	wants(false) // not asked yet
	b.paths = []pathStatus{serves("/join", true), serves("/remembered", false)}
	b.polls(time.Minute)
	wants(true, endpoints.LivePath{Project: "nodes", Application: "nodes-control", Path: "/join"})
	for _, b.fails = range []error{errors.New("no route"), errUnsupported} {
		b.polls(time.Minute)
		wants(false)
	}
	b.fails, b.absent = nil, true
	b.polls(time.Minute)
	wants(false)
}

// The certificate service is down, or the database: the answer says so, and nothing else happens.
func TestWhatFailsIsOnlySaid(t *testing.T) {
	b := newBench(t)
	b.s.ask, b.s.Certificate = nil, &trust.Workload{}
	b.s.Poll(t.Context())
	if a := b.answer(); a.State != apigen.PublicEdgeStateUnreachable || !strings.Contains(b.log.String(), "no workload certificate") {
		t.Errorf("%+v %s", a, b.log.String())
	}
	b = newBench(t)
	b.paths = []pathStatus{serves("/join", true)}
	b.s.Declared = func(context.Context) ([]endpoints.Shown, error) { return nil, errors.New("no database") }
	b.polls(time.Hour)
	b.alarmed(0, 0, 0)
}

func TestTheRulesReadTheGauges(t *testing.T) {
	b := newBench(t)
	b.declared, b.paths = []endpoints.Shown{declares("/join")}, []pathStatus{serves("/join", false), serves("/gone", true)}
	b.conflicts = []conflict{{Host: edgeHost, Path: "/join", Holder: "application:nodes-control", Claimant: "application:other", Since: b.now}}
	reader := sdkmetric.NewManualReader()
	if err := b.s.RegisterGauges(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")); err != nil {
		t.Fatal(err)
	}
	gauges := func() map[string]int64 {
		var got metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &got); err != nil {
			t.Fatal(err)
		}
		out := map[string]int64{}
		for _, scope := range got.ScopeMetrics {
			for _, m := range scope.Metrics {
				for _, p := range m.Data.(metricdata.Gauge[int64]).DataPoints {
					out[m.Name] = p.Value
				}
			}
		}
		return out
	}
	if got := gauges(); len(got) != 1 || got[MetricSilent] != 0 {
		t.Errorf("not asked yet: %v", got)
	}
	b.polls(20 * time.Minute)
	got := gauges()
	b.fails = errors.New("no route")
	b.polls(4 * time.Minute)
	silent := gauges()
	if got[MetricSilent] != 0 || len(silent) != 1 {
		t.Errorf("with an answer %v, without one %v", got, silent)
	}
	got[MetricSilent] = silent[MetricSilent]
	raw, err := os.ReadFile("../../.config/qits/observability.yml")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Rules []struct{ Metric string }
	}
	if err := yaml.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	var edgeRules []struct{ Metric string }
	for _, r := range file.Rules {
		if strings.HasPrefix(r.Metric, "qits.public.edge.") {
			edgeRules = append(edgeRules, r)
		}
	}
	if len(got) != 4 || len(edgeRules) != 4 {
		t.Fatalf("gauges %v, rules %v", got, edgeRules)
	}
	for _, r := range edgeRules {
		if got[r.Metric] != 1 {
			t.Errorf("the rule on %s reads %v", r.Metric, got)
		}
	}
}

func TestAnIngressThatStaysSilentIsAnAlarm(t *testing.T) {
	b := newBench(t)
	b.fails = errors.New("no route")
	b.polls(3 * time.Minute)
	if b.s.silence() != 0 {
		t.Error("a restart takes that long")
	}
	b.polls(time.Minute)
	if b.s.silence() != 1 {
		t.Error("no alarm")
	}
	b.fails = nil
	b.polls(time.Minute)
	if b.s.silence() != 0 {
		t.Error("it answers again")
	}
	// Not the ingress's fault, or nothing to say.
	b.s.Running = func(context.Context) (string, bool, error) { return "", false, errors.New("docker is away") }
	b.polls(time.Hour)
	b.s.Running = func(context.Context) (string, bool, error) { return edgeHost, true, nil }
	quiet := b.s.silence()
	b.fails = errUnsupported
	b.polls(time.Hour)
	if quiet != 0 || b.s.silence() != 0 {
		t.Errorf("docker away: %d, unsupported: %d", quiet, b.s.silence())
	}
}

// qits-5263: two services of one project whose certificates state the same path.
func TestAConflictIsCountedAndSaidOnce(t *testing.T) {
	b := newBench(t)
	b.declared, b.paths = []endpoints.Shown{declares("/join")}, []pathStatus{serves("/join", true)}
	wants := func(n int64, begun, over int) {
		t.Helper()
		got, known := b.s.conflicting()
		log := b.log.String()
		if !known || got != n || strings.Count(log, "two services claim one public path") != begun || strings.Count(log, "by one service again") != over || strings.Contains(log, "level=ERROR") {
			t.Fatalf("known %v, %d; want %d, %d begun, %d over\n%s", known, got, n, begun, over, log)
		}
	}
	b.polls(time.Minute)
	wants(0, 0, 0) // as from an ingress that does not know conflicts
	since := b.now
	of := func(claimant string) conflict {
		return conflict{Host: edgeHost, Path: "/join", Holder: "application:nodes-control", Claimant: "application:" + claimant, Since: since}
	}
	b.conflicts = []conflict{of("a"), of("b")}
	b.polls(2 * time.Minute)
	wants(0, 2, 0) // a renamed service runs beside its predecessor
	b.polls(8 * time.Minute)
	wants(2, 2, 0)
	if got := b.answer().Conflicts; len(got) != 2 || got[0].URL != "https://nodes.public.example.org:8443/join" || got[0].Holder != "nodes-control" || got[0].Claimant != "a" || !got[0].Since.Equal(since) {
		t.Errorf("%+v", got)
	}
	since = b.now // the ingress is deployed again
	b.conflicts = []conflict{of("a"), of("b")}
	b.polls(3 * time.Minute)
	wants(2, 2, 0)

	b.fails = errors.New("no route")
	b.polls(time.Minute)
	if _, known := b.s.conflicting(); known {
		t.Error("it is known while the ingress cannot be asked")
	}
	b.fails, b.conflicts = nil, []conflict{of("b")}
	b.polls(time.Minute)
	wants(1, 2, 1)
	b.conflicts = nil
	b.polls(time.Minute)
	wants(0, 2, 2)
}

// qits-5479, qits-5395: only its service knows when such a path should be open.
func TestAPathThatOpensOnDemandIsNeverDown(t *testing.T) {
	b := newBench(t)
	door := declares("/join")
	door.OnDemand = true
	b.declared = []endpoints.Shown{door, declares("/up")}
	b.paths = []pathStatus{serves("/up", true)} // the ingress has never heard of /join
	wants := func(live bool) {
		t.Helper()
		b.polls(time.Hour)
		b.alarmed(0, 0, 0)
		p := b.path("/join")
		if !p.OnDemand || !p.Expected || *p.Live != live || p.Difference != apigen.PublicEdgePathDifferenceNone || p.DifferenceSince != nil {
			t.Fatalf("%+v", p)
		}
	}
	wants(false)
	b.paths = append(b.paths, serves("/join", true))
	wants(true)
	b.paths[1].Live = false
	wants(false)
	if b.path("/up").OnDemand {
		t.Error("/up is not on demand")
	}

	// Not declared any more, or refused, it must not be live: on_demand grants nothing.
	why := "/join does not fit"
	b.declared[0].Refused, b.paths[1].Live = &why, true
	b.polls(11 * time.Minute)
	b.alarmed(0, 1, 1)
	b.fails = errors.New("no route")
	b.polls(time.Minute)
	if p := b.path("/join"); p.Live != nil || p.Difference != apigen.PublicEdgePathDifferenceUnknown {
		t.Errorf("%+v", p)
	}
}
