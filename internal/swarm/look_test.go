package swarm

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
)

type noToken struct{}

func (noToken) Token(context.Context) (string, error) { return "", nil }

// slowNodes is a driver before a nodes-control that answers a question for the swarms only when it is let. It gives
// the number of the question as the swarm's first server, or a 502 when it is told false.
func slowNodes(t *testing.T, pace Pace) (d *Driver, asked *atomic.Int64, let chan bool) {
	asked, let = &atomic.Int64{}, make(chan bool)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/swarms") {
			_, _ = w.Write([]byte("[]"))
			return
		}
		n := asked.Add(1)
		if !<-let {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		_, _ = w.Write([]byte(`[{"id":"s","abilities":["live"],"liveAt":"` + time.Now().UTC().Format(time.RFC3339) + `","upstreamDns":["` + strconv.FormatInt(n, 10) + `"]}]`))
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(let) })
	d = NewDriver(Config{Log: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))})
	d.UseNodes(&NodesHome{Homes: &homes.Homes{}, Client: nodescontrol.New(srv.URL, "", noToken{}), Pace: pace})
	return d, asked, let
}

func until(t *testing.T, what string, is func() bool) {
	t.Helper()
	for range 500 {
		if is() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("never: " + what)
}

func TestAHangingNodesControlIsAskedOnceForAllAndNotAgainForAWhile(t *testing.T) {
	d, asked, let := slowNodes(t, Pace{Away: time.Hour, Fresh: time.Hour, Failed: time.Hour})
	answers := make(chan error, 5)
	for range 5 {
		go func() { _, err := d.look(context.Background()); answers <- err }()
	}
	until(t, "the question", func() bool { return asked.Load() == 1 })

	// Who has no time leaves, and the others still get the answer.
	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	left := make(chan error, 1)
	go func() { _, err := d.look(short); left <- err }()
	select {
	case err := <-left:
		if err == nil {
			t.Fatal("it is known")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a request waits behind the others")
	}

	let <- false
	for range 5 {
		select {
		case err := <-answers:
			if err == nil {
				t.Fatal("it is known")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("each waits for a question of its own")
		}
	}
	soon, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for range 26 {
		if p := d.Observe(soon, "dev-a"); !p.Unanswered {
			t.Fatalf("%+v", p)
		}
	}
	if n := asked.Load(); n != 1 {
		t.Fatalf("asked %d times", n)
	}

	d.Nodes.Pace.Failed = 0
	go func() { let <- true }()
	if _, err := d.look(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// The first one to ask may be the one that leaves.
func TestAQuestionGoesOnWithoutTheOneWhoAskedIt(t *testing.T) {
	d, asked, let := slowNodes(t, Pace{Away: time.Hour, Fresh: time.Hour})
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _, _ = d.look(ctx) }()
	until(t, "the question", func() bool { return asked.Load() == 1 })
	answer := make(chan error, 1)
	go func() { _, err := d.look(context.Background()); answer <- err }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	time.Sleep(20 * time.Millisecond)
	select {
	case let <- true:
	case <-time.After(2 * time.Second):
		t.Fatal("the question was given up")
	}
	if err := <-answer; err != nil || asked.Load() != 1 {
		t.Fatalf("%v, asked %d times", err, asked.Load())
	}
}

// What was asked before this process asked for a change does not say what became of it.
func TestAQuestionFromBeforeAChangeAnswersNobodyAfterIt(t *testing.T) {
	d, asked, let := slowNodes(t, Pace{Away: time.Hour, Fresh: time.Hour, Failed: time.Hour})
	answers := make(chan *facts, 2)
	look := func() { f, _ := d.look(context.Background()); answers <- f }
	go look()
	until(t, "the first question", func() bool { return asked.Load() == 1 })
	d.changed()
	go look()
	until(t, "a second question", func() bool { return asked.Load() == 2 })
	let <- true
	let <- true
	<-answers
	<-answers
	f, err := d.look(context.Background())
	if err != nil || len(f.swarm.UpstreamDNS) != 1 || f.swarm.UpstreamDNS[0] != "2" || asked.Load() != 2 {
		t.Fatalf("%+v, %v, asked %d times", f, err, asked.Load())
	}
}
