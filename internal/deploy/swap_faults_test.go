package deploy

// qits-5967: a rename that stops its predecessor first is broken off at every call to nodes-control and at every write to
// the tables. Whatever breaks, the predecessor is stopped once and put back at most once, and one of the two serves in the
// end.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

const swapFirst = idpOnly + "update_order: stop-first\n"

// beginSwap has the predecessor live, and the release that is to take its place on the worker.
func (h *renameHarness) beginSwap(healthy bool) (pred store.PdDeployment) {
	h.t.Helper()
	pred = h.deployPredecessor(idpOnly)
	h.docker.ResetCalls()
	h.events.reset()
	if !healthy {
		h.failConvergence(newSvc, nil)
	}
	h.spec(newVer, "application: "+newApp+"\nrenamed_from: "+oldApp+"\n"+swapFirst)
	h.e.queueRelease(h.input(rel{app: newApp, version: newVer}))
	return pred
}

// runUntil is the worker of a process that may be stopped.
func (h *renameHarness) runUntil(ctx context.Context) {
	for len(h.e.workCh) > 0 && ctx.Err() == nil {
		(<-h.e.workCh)(ctx)
	}
}

// restarted is the start of the next process, as Run does it.
func (h *renameHarness) restarted() {
	h.newProcess()
	h.driver.Cfg.HealthTimeout = time.Millisecond
	h.driver.FinishMoves(h.ctx)
	h.e.SweepInFlight(h.ctx)
	h.drain()
}

func (h *renameHarness) count(match func([]string) bool) (n int) {
	h.docker.Mu.Lock()
	defer h.docker.Mu.Unlock()
	for _, c := range h.docker.Calls {
		if match(c) {
			n++
		}
	}
	return n
}

// told are the events of a name. One that is sent again, since it could not be stored that it was sent, has the same id.
func (h *renameHarness) told(name string) (out []sentEvent) {
	seen := map[string]bool{}
	for _, ev := range h.events.named(name) {
		if !seen[ev.ID] {
			seen[ev.ID] = true
			out = append(out, ev)
		}
	}
	return out
}

func (h *renameHarness) openSwaps() []store.PdRenameSwap {
	h.t.Helper()
	out, err := h.q.ListRenameSwaps(h.ctx)
	if err != nil {
		h.t.Fatal(err)
	}
	return out
}

// wantUndone is that the rename has failed, and the predecessor serves.
func (h *renameHarness) wantUndone(pred store.PdDeployment) {
	h.t.Helper()
	d := h.deployments(newApp)[0]
	if d.Status != "FAILED" && d.Status != "IMAGE_MISSING" {
		h.t.Errorf("the successor is %s: %s", d.Status, deref(d.Detail))
	}
	if s := h.docker.Service(oldSvc); s == nil || s.DeploymentID != pred.ID {
		h.t.Errorf("the predecessor does not serve: %s", deref(d.Detail))
	}
	if there := h.docker.Service(newSvc) != nil; there != h.wasThere || h.wasThere && h.count(isCall("service", "rm", newSvc)) != 0 {
		h.t.Errorf("the failed successor is there: %v, and it was there before: %v", there, h.wasThere)
	}
	stops, back := h.count(isCall("service", "rm", oldSvc)), h.count(createOf(oldSvc))
	if stops > 1 || back != stops {
		h.t.Errorf("the predecessor was stopped %d times and put back %d times", stops, back)
	}
	if n := len(h.told("DeploymentFailed")); n != 1 {
		h.t.Errorf("DeploymentFailed was sent %d times", n)
	}
	if left := h.openSwaps(); len(left) != 0 {
		h.t.Errorf("left open: %+v", left)
	}
}

// wantSwapped is that the successor is live, and the predecessor retired.
func (h *renameHarness) wantSwapped() {
	h.t.Helper()
	if d := h.deployments(newApp)[0]; d.Status != "ACTIVE" {
		h.t.Errorf("the successor is %s: %s", d.Status, deref(d.Detail))
	}
	if s := h.docker.Service(newSvc); s == nil || h.docker.Service(oldSvc) != nil {
		h.t.Errorf("the successor serves: %v, the predecessor: %v", s != nil, h.docker.Service(oldSvc) != nil)
	}
	if d := h.deployments(oldApp)[0]; d.Status != "DECOMMISSIONED" || h.inCatalog(oldApp) {
		h.t.Errorf("the predecessor is %s, in the catalogue: %v", d.Status, h.inCatalog(oldApp))
	}
	stops, back, made := h.count(isCall("service", "rm", oldSvc)), h.count(createOf(oldSvc)), h.count(createOf(newSvc))
	if stops != 1 || back != 0 || made != 1 {
		h.t.Errorf("the predecessor was stopped %d times and put back %d times, the successor made %d times", stops, back, made)
	}
	var said []string
	for _, ev := range h.told("DeploymentActive") {
		said = append(said, ev.Payload["applicationName"].(string))
	}
	if !slices.Equal(said, []string{oldApp, newApp}) || len(h.events.named("DeploymentFailed")) != 0 {
		h.t.Errorf("announced %q, all %q", said, h.events.names())
	}
	if left := h.openSwaps(); len(left) != 0 {
		h.t.Errorf("left open: %+v", left)
	}
}

func (h *renameHarness) wantEnd(healthy bool, pred store.PdDeployment) {
	h.t.Helper()
	if healthy {
		h.wantSwapped()
	} else {
		h.wantUndone(pred)
	}
}

// wantNothingLost is that a row is not settled while neither of the two is there.
func (h *renameHarness) wantNothingLost() {
	h.t.Helper()
	if h.docker.Service(oldSvc) != nil || h.docker.Service(newSvc) != nil {
		return
	}
	if d := h.deployments(newApp)[0]; !inFlight(d) {
		h.t.Errorf("neither runs, and the row is %s: %s", d.Status, deref(d.Detail))
	}
}

// observed is what the observation does, a few times.
func (h *renameHarness) observed() {
	h.goOn()
	h.e.RetryRetirements(h.ctx)
	h.goOn()
}

// wantEndOrRefusal is wantEnd, and also takes that the release was refused before anything was stopped: a deployment needs
// more than the swap, and fails without some of it.
func (h *renameHarness) wantEndOrRefusal(healthy bool, pred store.PdDeployment) {
	h.t.Helper()
	if d := h.deployments(newApp)[0]; d.Status == "FAILED" && h.count(isCall("service", "rm", oldSvc)) == 0 {
		healthy = false
	}
	h.wantEnd(healthy, pred)
}

func outcomes(t *testing.T, run func(t *testing.T, healthy bool)) {
	for name, healthy := range map[string]bool{"a successor that fails": false, "a successor that is healthy": true} {
		t.Run(name, func(t *testing.T) { run(t, healthy) })
	}
}

// Both sweeps try every fault while the swap is on record. Before and after that a restart is what can go wrong.

// Each call to nodes-control in turn: from it on nothing is answered for a while, or its change is made and the answer is
// lost, or the deployer is stopped, before the call arrives or after it was made.
func TestARenameIsBrokenOffAtEachCallToNodesControl(t *testing.T) {
	begin := func(t *testing.T, healthy, there bool) (*renameHarness, store.PdDeployment) {
		h := newRenameHarness(t)
		if !there {
			return h, h.beginSwap(healthy)
		}
		h.wasThere = true
		h.beforeSwap()
		pred := h.beginSwap(true)
		h.failNew()
		return h, pred
	}
	each := func(t *testing.T, healthy, there bool) {
		h, pred := begin(t, healthy, there)
		begun, from, to := h.nodes.Asked, 0, 0
		h.breakTables(&faultyTables{at: -1, seen: func(opened bool) {
			h.nodes.Set(func() {
				if opened {
					from = h.nodes.Asked - begun
				} else {
					to = h.nodes.Asked - begun
				}
			})
		}})
		h.drain()
		h.wantEnd(healthy, pred)
		calls := h.nodes.Asked - begun
		if calls < 10 || from == 0 || to <= from || t.Failed() {
			t.Fatalf("%d calls, the swap is open from %d to %d", calls, from, to)
		}
		for name, fault := range map[string]struct{ done, down, stop, always bool }{
			"silence":                     {down: true},
			"the answer is lost":          {done: true, down: true},
			"stopped before it is made":   {down: true, stop: true, always: true},
			"stopped after it was made":   {done: true, stop: true, always: true},
			"stopped, and then a silence": {done: true, down: true, stop: true},
		} {
			t.Run(name, func(t *testing.T) {
				for k := 1; k <= calls; k++ {
					if !fault.always && (k < from || k > to) {
						continue
					}
					t.Run(fmt.Sprint(k), func(t *testing.T) {
						h, pred := begin(t, healthy, there)
						ctx, stop := context.WithCancel(h.ctx)
						defer stop()
						at := h.nodes.Asked + k
						h.nodes.Set(func() {
							h.nodes.Before = func(call int) {
								if call != at {
									return
								}
								h.nodes.Down = fault.down && !fault.done
								h.nodes.Lose = fault.done && !fault.stop
								if fault.stop {
									stop()
								}
							}
							h.nodes.After = func(call int) {
								if call == at {
									h.nodes.Down = fault.down
								}
							}
						})
						h.runUntil(ctx)
						h.nodes.Set(func() { h.nodes.Before, h.nodes.After = nil, nil }) // also waits for the call under way
						sent := len(h.nodes.Called())
						if fault.stop {
							h.restarted()
						}
						if fault.down {
							h.goOn()
							h.wantNothingLost()
							if now := len(h.nodes.Called()); fault.stop && now != sent {
								t.Errorf("%d changes were asked for in the silence", now-sent)
							}
							h.nodes.Set(func() { h.nodes.Down, h.nodes.Lose = false, false })
							h.driver.NodesAnswer(h.ctx)
						}
						h.observed()
						h.wantEndOrRefusal(healthy, pred)
					})
				}
			})
		}
	}
	outcomes(t, func(t *testing.T, healthy bool) { each(t, healthy, false) })
	t.Run("a successor that was there before, and fails", func(t *testing.T) { each(t, false, true) })
}

// faultyTables is a pool that fails one of the writes.
type faultyTables struct {
	mu     sync.Mutex
	armed  bool // a deployment has begun
	writes int
	at     int  // the write that breaks
	lose   bool // it is made, and its answer is lost
	outage bool // so does everything after it
	down   bool
	broke  func()
	opened int                // the write that stores a swap
	closed int                // the one that ends the transaction which deletes it
	seen   func(opened bool)  // is told of both
	conns  map[*pgx.Conn]bool // whose next answer is lost
}

var isWrite = regexp.MustCompile(`(?is)^(\s*--[^\n]*\n)*\s*(insert|update|delete|commit)\b`)

func (f *faultyTables) TraceQueryStart(ctx context.Context, conn *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.armed && strings.Contains(q.SQL, "UPDATE pd_deployment") && slices.ContainsFunc(q.Args, func(a any) bool { return a == "STARTING" }) {
		f.armed = true
	}
	breaks := f.down
	if f.armed && isWrite.MatchString(q.SQL) {
		f.writes++
		switch {
		case f.opened == 0 && strings.Contains(q.SQL, "INSERT INTO pd_rename_swap"):
			f.opened = f.writes
			if f.seen != nil {
				f.seen(true)
			}
		case f.opened > 0 && f.closed == 0 && strings.Contains(q.SQL, "DELETE FROM pd_rename_swap"):
			f.closed = -1
		case f.closed == -1 && strings.EqualFold(strings.TrimSpace(q.SQL), "commit"):
			f.closed = f.writes
			if f.seen != nil {
				f.seen(false)
			}
		}
		if f.writes == f.at {
			f.down = f.outage
			if f.broke != nil {
				defer f.broke()
			}
			if f.lose {
				conn.PgConn().Conn().(*cutConn).cut = true
				return ctx
			}
			breaks = true
		}
	}
	if breaks {
		out, cancel := context.WithCancelCause(ctx)
		cancel(errors.New("the test broke it"))
		return out
	}
	return ctx
}

func (f *faultyTables) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// cutConn ends once the database has said that a write is done.
type cutConn struct {
	net.Conn
	cut bool
}

var writeDone = regexp.MustCompile(`(INSERT \d+ \d+|UPDATE \d+|DELETE \d+|COMMIT)\x00`)

func (c *cutConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if err == nil && c.cut && writeDone.Match(b[:n]) {
		_ = c.Conn.Close()
		return 0, net.ErrClosed
	}
	return n, err
}

func (h *renameHarness) breakTables(f *faultyTables) {
	h.t.Helper()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(h.t))
	if err != nil {
		h.t.Fatal(err)
	}
	dial := cfg.ConnConfig.DialFunc
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &cutConn{Conn: conn}, nil
	}
	cfg.ConnConfig.Tracer = f
	cfg.MaxConns = 4
	pool, err := db.Open(h.ctx, cfg)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(pool.Close)
	h.e.Pool, h.e.Resources.Pool = pool, pool
	loaded, err := homes.Load(h.ctx, pool)
	if err != nil {
		h.t.Fatal(err)
	}
	h.driver.Nodes.Homes = loaded
}

// Each write to the tables from the begin of the deployment in turn: it is not made, or it is made and the answer is lost,
// or nothing in the tables can be reached for a while from there on. The deployer goes on, or is started again.
func TestARenameIsBrokenOffAtEachWriteToTheTables(t *testing.T) {
	outcomes(t, func(t *testing.T, healthy bool) {
		h := newRenameHarness(t)
		pred := h.beginSwap(healthy)
		counts := &faultyTables{at: -1}
		h.breakTables(counts)
		h.drain()
		h.wantEnd(healthy, pred)
		if counts.writes < 10 || counts.opened == 0 || counts.closed <= counts.opened || t.Failed() {
			t.Fatalf("%d writes, the swap is open from %d to %d", counts.writes, counts.opened, counts.closed)
		}
		for name, fault := range map[string]struct{ lose, outage, stop, always bool }{
			"it is not made":                        {},
			"its answer is lost":                    {lose: true},
			"nothing answers from there on":         {outage: true},
			"it is not made, and a restart":         {stop: true, always: true},
			"its answer is lost, and a restart":     {lose: true, stop: true, always: true},
			"its answer is lost, and nothing after": {lose: true, outage: true},
		} {
			t.Run(name, func(t *testing.T) {
				for k := 1; k <= counts.writes; k++ {
					if !fault.always && (k < counts.opened || k > counts.closed) {
						continue
					}
					t.Run(fmt.Sprint(k), func(t *testing.T) {
						h := newRenameHarness(t)
						pred := h.beginSwap(healthy)
						ctx, stop := context.WithCancel(h.ctx)
						defer stop()
						begun := len(h.nodes.Called())
						f := &faultyTables{at: k, lose: fault.lose, outage: fault.outage}
						if fault.stop {
							f.broke = stop
						}
						h.breakTables(f)
						h.runUntil(ctx)
						if fault.outage {
							h.goOn()
							h.wantNothingLost()
						}
						f.mu.Lock()
						f.down, f.broke, f.at = false, nil, -1
						f.mu.Unlock()
						if fault.stop {
							h.e.Pool, h.e.Resources.Pool = h.pool, h.pool
							h.restarted()
						}
						h.observed()
						if k == 1 && inFlight(h.deployments(newApp)[0]) {
							// That the deployment begins could not be stored, so nothing has begun: the next process does it.
							if n := len(h.nodes.Called()); n != begun || len(h.openSwaps()) != 0 {
								t.Fatalf("%d changes were asked for", n-begun)
							}
							h.restarted()
							h.observed()
						}
						h.wantEndOrRefusal(healthy, pred)
					})
				}
			})
		}
	})
}
