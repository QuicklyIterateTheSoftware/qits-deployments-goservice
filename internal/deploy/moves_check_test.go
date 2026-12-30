package deploy

// Why a service cannot move, in the words of the design (qits-5939).

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm/swarmtest"
)

// machine changes what nodes-control says of one node.
func (m *moving) machine(node string, change func(map[string]any)) {
	m.nodes.Set(func() {
		m.nodes.Machines = func(all []map[string]any) []map[string]any {
			for _, one := range all {
				if one["id"] == node {
					change(one)
				}
			}
			return all
		}
	})
}

func TestWhyAServiceCannotMove(t *testing.T) {
	hourAgo := time.Now().Add(-time.Hour).UTC().Truncate(time.Second)
	since := hourAgo.Format(time.RFC3339)
	yes := true
	for name, c := range map[string]struct {
		file   string // instead of movable
		app    string // instead of b
		change func(m *moving)
		status int // 409 when it is 0
		says   string
	}{
		"a volume": {change: func(m *moving) { m.old.Mounts = []string{"b-data|/data"} },
			says: "b keeps data on n1, in the volume b-data, so it stays there."},
		"two volumes": {change: func(m *moving) { m.old.Mounts = []string{"b-data|/data", "b-more|/more"} },
			says: "b keeps data on n1, in the volumes b-data, b-more, so it stays there."},
		"a path of the machine": {change: func(m *moving) { m.old.Mounts = []string{"/var/run/docker.sock|/var/run/docker.sock"} },
			says: "b uses /var/run/docker.sock of n1, so it stays there."},
		"the way to nodes-control": {app: "nodes-control", says: "The platform needs nodes-control on n1 to repair itself, so it stays there."},
		"the DNS":                  {app: "qits-dns", says: "The platform needs qits-dns on n1 to repair itself, so it stays there."},
		"the sign-in":              {app: "qits-idp-goservice", says: "The platform needs qits-idp-goservice on n1 to repair itself, so it stays there."},
		"the way out":              {app: "qits-egress-goservice", says: "The platform needs qits-egress-goservice on n1 to repair itself, so it stays there."},
		"the deployer":             {app: "qits-deployments-goservice", says: "The platform needs qits-deployments-goservice on n1 to repair itself, so it stays there."},
		"the old copy ends first":  {file: strings.Replace(movable, "start-first", "stop-first", 1), says: "Only one copy of b may run (update_order: stop-first), so it cannot move without a break."},
		"no TLS":                   {file: "host: b\n" + plain + "exposure: private\n", says: "b serves no TLS by a name of its own, so nobody could reach it on another node."},
		"the database": {file: movable + "resources: postgresql:db\n",
			says: "b uses the database, and workstation may not reach it (port 5432 of qits-private is not open there): qits nodes shares set"},
		"the database, open to another node only": {file: movable + "resources: postgresql:db\n",
			change: func(m *moving) {
				m.nodes.Set(func() {
					m.docker.Share.RestrictedPorts = []nodescontrol.RestrictedPort{{Port: 5432, Nodes: []nodescontrol.NodeRef{{ID: "other-node", Target: "other-node"}}}}
				})
			},
			says: "b uses the database, and workstation may not reach it (port 5432 of qits-private is not open there): qits nodes shares set"},
		"no swarm": {change: func(m *moving) {
			m.nodes.Set(func() {
				m.nodes.Machines = func(all []map[string]any) []map[string]any {
					all[1]["id"] = "without"
					return all
				}
			})
		}, says: "workstation has no swarm. Create one first: qits nodes swarms create"},
		"no shared network": {change: func(m *moving) { m.nodes.Set(func() { m.other.Share = nil }) },
			says: "workstation shares no network, so nobody could reach b there: qits nodes shares set"},
		"outside of the range for devices": {change: func(m *moving) { m.nodes.Set(func() { m.other.Share.Subnet = "10.77.0.0/20" }) },
			says: "The network of workstation is outside of 10.231.0.0/16, so phones and laptops could not reach b there."},
		"the port is closed": {change: func(m *moving) { m.nodes.Set(func() { m.other.Share.Ports = nil }) },
			says: "Nobody could reach b on workstation: port 443 of apps is not open there."},
		"another node does not use it": {change: func(m *moving) { m.nodes.Set(func() { m.other.Share.Uses = []nodescontrol.ShareUse{} }) },
			says: "n1 does not use the network of workstation, so it could not reach b there: qits nodes shares use"},
		"it does not use that of the platform": {change: func(m *moving) { m.nodes.Set(func() { m.docker.Share.Uses = []nodescontrol.ShareUse{} }) },
			says: "workstation does not use the network of n1, so b could not reach the platform there: qits nodes shares use"},
		"the node is away": {change: func(m *moving) { m.machine("workstation", func(n map[string]any) { n["lastContactAt"] = hourAgo }) },
			says: "workstation has not answered since " + since + "."},
		"its swarm is away": {change: func(m *moving) { m.other.Silent(hourAgo) }, says: "workstation has not answered since " + since + "."},
		"maintenance": {change: func(m *moving) {
			m.machine("workstation", func(n map[string]any) { n["maintenance"] = map[string]any{"since": hourAgo} })
		}, says: "workstation is in maintenance."},
		"another architecture": {change: func(m *moving) {
			m.machine("workstation", func(n map[string]any) { n["capabilities"] = map[string]any{"architecture": "arm64"} })
		}, says: "b is built for amd64, and workstation is arm64."},
		"no room": {change: func(m *moving) {
			code, message := "no-space", "workstation has 100 MiB left"
			m.nodes.Set(func() { m.nodes.Room = &nodescontrol.Room{Code: &code, Message: &message} })
		}, says: "no-space: workstation has 100 MiB left"},
		"a deployment is under way": {change: func(m *moving) { m.seedDeployment(depSeed{app: "b", version: "2.0.0", status: "STARTING"}) },
			says: "A deployment of b is under way."},
		"another move": {change: func(m *moving) {
			if _, err := m.pool.Exec(m.ctx, `INSERT INTO pd_move (id, application_name, environment_id, environment_name, service, node, from_node, from_swarm, from_id, to_node, to_swarm, to_id,
				own_swarm, word_start, word_name, word_back, step, step_since, created_at, created_by)
				VALUES (gen_random_uuid(), 'other', 'e', 'dev', 'dev-other', '', '', '', '', '', '', '', '', '', '', '', 'testing', now(), now(), '')`); err != nil {
				m.t.Fatal(err)
			}
		}, says: "other is being moved; one move at a time."},
		"new settings": {change: func(m *moving) {
			m.nodes.Set(func() { m.nodes.Comparison = &nodescontrol.Comparison{Found: &yes, ReplacesTasks: &yes} })
		}, says: "The settings of b changed since its last deployment: redeploy it first."},
		"a namesake there": {change: func(m *moving) {
			m.other.Put("dev-b", &fakeSvc{Image: "x/other:1", Tasks: "Running", ByHand: true})
		}, says: "b cannot run on workstation: workstation has another service dev-b already"},
		"it does not run": {change: func(m *moving) {
			m.docker.Mu.Lock()
			defer m.docker.Mu.Unlock()
			m.old.Tasks = "Failed"
		}, says: "b does not run on n1 now, so there would be no way back."},
		"the name leads elsewhere": {change: func(m *moving) { m.stuck = "A 192.0.2.1" }, says: "The name of b does not lead to it now ("},

		"no such node":        {change: func(m *moving) { m.node = "nowhere" }, status: http.StatusNotFound, says: "No such node: nowhere"},
		"no such application": {app: "unheard", status: http.StatusNotFound, says: "nothing has ever been deployed for "},

		"nodes-control is silent": {change: func(m *moving) { m.nodes.Set(func() { m.nodes.Down = true }) }, status: http.StatusBadGateway, says: "it is not known whether"},
		"qits-dns is silent":      {change: func(m *moving) { m.down = true }, status: http.StatusBadGateway, says: "qits-dns did not say"},
		"the shares are not said": {change: func(m *moving) { m.nodes.Set(func() { m.nodes.NoShares = true }) }, status: http.StatusBadGateway, says: "it is not known whether"},
		"the settings are not compared": {change: func(m *moving) {
			m.nodes.Set(func() { m.nodes.Comparison = &nodescontrol.Comparison{Found: &yes} })
		}, status: http.StatusBadGateway, says: "did not compare"},
		"the architecture is not said": {change: func(m *moving) {
			m.machine("workstation", func(n map[string]any) { n["capabilities"] = nil })
		}, status: http.StatusBadGateway, says: "does not say the architecture"},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMoving(t)
			m.node = "workstation"
			app := "b"
			if c.file != "" {
				m.spec("1.1.0", c.file)
				m.announce(rel{app: "b", version: "1.1.0"})
				m.isNow("b", "1.1.0 ACTIVE")
				m.docker.ResetCalls()
			}
			if c.app != "" {
				if app = c.app; app != "unheard" {
					m.atNodes(app)
					m.spec("1.0.0", movable)
				}
			}
			if c.change != nil {
				m.docker.Mu.Lock()
				m.old = m.docker.Services["dev-b"]
				m.docker.Mu.Unlock()
				c.change(m)
			}
			status := c.status
			if status == 0 {
				status = http.StatusConflict
			}
			before := m.docker.Service("dev-b")
			for _, check := range []bool{true, false} {
				_, began, err := m.e.Move(m.ctx, domain.ApplicationKeyOf(&m.env.ID, app), m.node, check, "somebody")
				var refused *domain.HTTPError
				if began || !errors.As(err, &refused) || refused.Status != status || !strings.HasPrefix(refused.Message, c.says) && (status == http.StatusConflict || !strings.Contains(refused.Message, c.says)) {
					t.Errorf("check %v: %v", check, err)
				}
			}
			if rows, err := m.q.ListMoves(m.ctx, 10); err != nil || len(rows) > 0 && rows[0].ApplicationName != "other" {
				t.Errorf("%v %v", rows, err)
			}
			if m.docker.Service("dev-b") != before || len(m.docker.CallsLike("service"))+len(m.other.CallsLike("service")) > 0 {
				t.Error("something was changed")
			}
		})
	}
}

// A check changes nothing and asks for no certificate, and a service that is there already does not move.
func TestAMoveThatIsOnlyCheckedOrDoneAlready(t *testing.T) {
	m := newMoving(t)
	asked := len(m.certSrv.recorded())
	got, began, err := m.e.Move(m.ctx, m.id(), "workstation", true, "somebody")
	if err != nil || began || got.ID != nil || got.From != "n1" || got.To != "workstation" || got.Step != apigen.MoveStepChecking {
		t.Fatalf("%+v %v %v", got, began, err)
	}
	got, began, err = m.e.Move(m.ctx, m.id(), "n1", false, "somebody")
	if err != nil || began || got.ID != nil || got.Step != apigen.MoveStepDone || deref(got.Reason) != "b is on n1 already." {
		t.Fatalf("%+v %v %v", got, began, err)
	}
	if list, err := m.e.Moves(m.ctx); err != nil || len(list) > 0 {
		t.Fatalf("%v %v", list, err)
	}
	for _, d := range []*swarmtest.Docker{m.docker, m.other} {
		if calls := d.CallsLike("service"); len(calls) > 0 {
			t.Errorf("%v", calls)
		}
	}
	if len(m.nodes.Defined()) != 1 || len(m.certSrv.recorded()) != asked {
		t.Error("something was asked for")
	}

	m.begin()
	if _, _, err := m.e.Move(m.ctx, m.id(), "workstation", false, "somebody"); err == nil || err.Error() != "b is being moved; one move at a time." {
		t.Errorf("a second one: %v", err)
	}
	m.isMoved()
	list, err := m.e.Moves(m.ctx)
	if err != nil || len(list) != 1 || list[0].Result == nil || *list[0].Result != apigen.MoveResultMoved || list[0].From != "n1" || *list[0].StartedBy != "somebody" {
		t.Errorf("%+v %v", list, err)
	}
}
