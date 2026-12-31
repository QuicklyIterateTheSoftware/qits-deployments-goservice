package contracts_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-integrations-golib/contracts"

	nodescontrolgm "qits.wohlben.eu/qits-deployments-goservice/internal/contracts/foreign/nodescontrol"
	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
)

// stateBearer is a provider state's Authorization value as the client's token source.
type stateBearer string

func (b stateBearer) Token(context.Context) (string, error) {
	return strings.TrimPrefix(string(b), "Bearer "), nil
}

// nodesRequest has every field that a definition of this service can have, as internal/swarm/definition.go
// makes it.
func nodesRequest(swarm, name string) nodescontrol.Request {
	key := nodescontrol.Secret("not-a-real-key")
	return nodescontrol.Request{
		Consumer: nodescontrol.Consumer, Swarm: swarm, Name: name, Deployment: "deployment-2", Replicas: 1,
		Image:         "registry.example.org/example:2",
		RegistryLogin: &nodescontrol.RegistryLogin{Username: "puller", Password: "not-a-real-password"},
		MemoryMb:      256, Init: true,
		Environment:     map[string]string{"OTEL_SERVICE_NAME": "example", "OTEL_RESOURCE_ATTRIBUTES": "service.version=2"},
		Secrets:         map[string]nodescontrol.Secret{"TOKEN": "not-a-real-token"},
		Labels:          map[string]string{"qits.platform.deployments.application": "dev:example"},
		ContainerLabels: map[string]string{"qits.platform.deployments.deployment": "deployment-2"},
		Capabilities:    []string{"NET_ADMIN"}, Sysctls: map[string]string{"net.core.somaxconn": "1024"},
		Networks: []nodescontrol.Network{{Name: "example-net", Aliases: []string{"example"}}},
		DNS:      &nodescontrol.DNS{Resolver: &nodescontrol.Resolver{Service: "dev-dns", Network: "example-net"}},
		Ports:    []nodescontrol.Port{{Target: 8080, Published: 18080, Protocol: "tcp", Mode: "host"}},
		Project:  "qits", Component: "example",
		Directories: []nodescontrol.Directory{{Name: "data", Path: "/data"}},
		Binds:       []nodescontrol.Bind{{Source: "/etc/ssl/certs", Path: "/etc/ssl/certs", ReadOnly: true}},
		SecretFiles: []nodescontrol.SecretFile{{Secret: "example-tls-1-key", Path: "tls.key", Content: &key, Mode: 0o444, Labels: map[string]string{"app": "example"}}},
		Health:      &nodescontrol.Health{Command: "curl -fsS http://localhost:8080/ready || exit 1", IntervalSeconds: 3, Retries: 3, StartPeriodSeconds: 60},
		Update:      nodescontrol.Update{Order: "stop-first", MonitorSeconds: 30}, StopGraceSeconds: 10, TimeoutSeconds: 180,
		Volatile: nodescontrol.Volatile{Environment: []string{"OTEL_RESOURCE_ATTRIBUTES"}, ContainerLabels: []string{"qits.platform.deployments.deployment"}},
	}
}

// nodesControlPact is how the service has nodes-control run a service (qits-5343). Its states are asked by
// an admin; this service comes with qits:system, which passes the same routes.
func nodesControlPact(t *testing.T) contracts.ConsumerPact {
	gm := contracts.MustReadGoldenMasters(t, nodescontrolgm.FS, "nodes-control-goservice")
	const (
		by            = ", asked by an admin"
		healthy       = "a healthy service" + by
		updating      = "a service that is being updated" + by
		watched       = "a service that is healthy and still watched" + by
		updated       = "a service that was updated" + by
		unknown       = "no such service" + by
		compareAnswer = "a swarm whose manager answers what a definition would change" + by
	)
	var (
		move    = contracts.OnOperation("moveServiceHome")
		compare = contracts.OnOperation("compareServiceHome")
		restart = contracts.OnOperation("restartApplication")
		scale   = contracts.OnOperation("scaleApplication")
		retire  = contracts.OnOperation("retireApplication")
		another = contracts.OnOperation("moveApplication")
		refused = []string{"code", "message"}
		service = []string{"id", "generation", "state", "problem", "versionBefore"}
		results = []string{"[].generation", "[].operation", "[].deployment", "[].outcome", "[].kept", "[].problem", "[].reason", "[].failedTasks", "[].requestedAt", "[].healthySince"}
	)
	raw := func(v any) []byte {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	// row is a call whose answer is a refusal with code, or none when it is "".
	row := func(trigger contracts.Trigger, state, operation, code string, body any, reads []string, call func(context.Context, *nodescontrol.Client, map[string]string) error) contracts.GoldenRow {
		r := contracts.GoldenRow{Trigger: trigger, State: state, OperationID: operation, Variant: state,
			Client: "internal/nodescontrol.Client.call", RequestHeaders: map[string]string{"Authorization": "{authorization}"}, Consumes: reads}
		if code != "" {
			r.Consumes, r.Exact = refused, []string{"code"}
		}
		if body != nil {
			r.Body, r.BodyType = raw(body), "application/json"
		}
		r.Call = func(ctx context.Context, base string, op contracts.Operation) error {
			err := call(ctx, nodescontrol.New(base, "", stateBearer(op.Params["authorization"])), op.Params)
			switch {
			case code == "" || err != nil && !nodescontrol.Is(err, code):
				return err
			case err == nil:
				return fmt.Errorf("it was not refused with %s", code)
			}
			return nil
		}
		return r
	}
	// anyLength says of lists that their length is nodes-control's matter: it may have a further ability, machine or
	// network without a change here (nodes-76).
	anyLength := func(r contracts.GoldenRow, lists ...string) contracts.GoldenRow {
		r.AnyLength = lists
		return r
	}
	put := func(trigger contracts.Trigger, state, code string) contracts.GoldenRow {
		req := nodesRequest("laptop", "dev-example")
		return row(trigger, state, "putService", code, req, service, func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
			_, err := c.Put(ctx, p["service"], req)
			return err
		})
	}
	// putThere is a service in the swarm of another node: its network has to be there, and its DNS servers are named.
	putThere := func(trigger contracts.Trigger, state string) contracts.GoldenRow {
		req := nodesRequest("laptop", "dev-example")
		req.DNS = &nodescontrol.DNS{Servers: []string{"10.231.0.1", "192.0.2.53"}}
		r := row(trigger, state, "putService", "", req, service, func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
			_, err := c.Put(ctx, p["service"], req)
			return err
		})
		r.Variant += " (in the swarm of another node)"
		return r
	}
	shares := func(trigger contracts.Trigger) contracts.GoldenRow {
		return anyLength(row(trigger, "a shared network whose trial has passed"+by, "listShares", "", nil, []string{"shares[].node.id", "shares[].node.target", "shares[].network", "shares[].subnet", "shares[].dns", "shares[].ports",
			"shares[].uses[].node.id", "shares[].uses[].setting", "shares[].uses[].state"},
			func(ctx context.Context, c *nodescontrol.Client, _ map[string]string) error {
				got, err := c.Shares(ctx)
				if err == nil && (len(got) == 0 || got[0].Node.ID == "" || got[0].Network == "" || got[0].Subnet == "" || got[0].DNS == nil ||
					!slices.Contains(got[0].Ports, 443) || len(got[0].Uses) == 0 || got[0].Uses[0].Node.ID == "" || got[0].Uses[0].State == nil) {
					err = fmt.Errorf("the shared networks read %+v", got)
				}
				return err
			}), "shares", "shares[].ports", "shares[].uses")
	}
	// machines are the nodes that a service can move to.
	machines := func(trigger contracts.Trigger) contracts.GoldenRow {
		r := row(trigger, "nodes"+by, "listNodes", "", nil, []string{"[].id", "[].kind", "[].target", "[].name", "[].joinedAt", "[].lastContactAt", "[].publicAddresses", "[].maintenance", "[].capabilities.architecture"},
			func(ctx context.Context, c *nodescontrol.Client, _ map[string]string) error {
				got, now, err := c.Nodes(ctx)
				if err == nil && (now.IsZero() || !slices.ContainsFunc(got, func(n nodescontrol.Node) bool {
					return n.ID != "" && n.Kind != "" && n.Target != "" && n.JoinedAt != nil && n.LastContactAt != nil && n.Capabilities != nil
				})) {
					err = fmt.Errorf("the nodes read %+v", got)
				}
				return err
			})
		r.KeepsElements = []string{"$"} // a node that has not joined yet has no times
		return r
	}
	pinEndpoint := func(trigger contracts.Trigger, state, code string) contracts.GoldenRow {
		var reads []string
		if code == "" {
			reads = []string{"id", "kind", "target", "name", "publicAddresses[].address", "publicEndpoint.managementPort", "publicEndpoint.certFingerprint", "publicEndpoint.pinnedAt", "publicEndpoint.enrollExpiresAt"}
		}
		r := row(trigger, state, "pinPublicEndpoint", code, nil, reads,
			func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
				got, err := c.PinPublicEndpoint(ctx, p["node"], p["certDer"], p["hmac"])
				if err == nil && code == "" && (!got.IsPublicEndpoint() || got.PinnedFingerprint() == "" || len(got.IPv4Addresses()) == 0) {
					return fmt.Errorf("pinned node read %+v", got)
				}
				return err
			})
		if code == "" {
			r.AnyLength = []string{"publicAddresses"}
		}
		return r
	}
	get := func(trigger contracts.Trigger, state string, known bool) contracts.GoldenRow {
		reads := service
		if !known {
			reads = refused
		}
		return row(trigger, state, "getService", "", nil, reads, func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
			_, found, err := c.Get(ctx, p["service"])
			if err == nil && found != known {
				err = fmt.Errorf("the service was found: %v", found)
			}
			return err
		})
	}
	// ending is a service whose id is taken again only once nobody knows it any more.
	ending := func(trigger contracts.Trigger, state string) contracts.GoldenRow {
		r := row(trigger, state, "getService", "", nil, []string{"id", "generation", "state"}, func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
			s, found, err := c.Get(ctx, p["service"])
			if err == nil && (!found || s.State != nodescontrol.StateEnding) {
				err = fmt.Errorf("found %v, and it is %q", found, s.State)
			}
			return err
		})
		r.Exact = []string{"state"}
		return r
	}
	// swarms is what the deployer reads of what runs, before everything it does.
	swarms := func(trigger contracts.Trigger) contracts.GoldenRow {
		r := row(trigger, healthy, "listSwarms", "", nil, []string{"[].id", "[].actingManager.target", "[].liveAt", "[].nodes[].id", "[].nodes[].hostname", "[].nodes[].state", "[].nodes[].availability",
			"[].nodes[].changedAt", "[].upstreamDns", "[].abilities"}, func(ctx context.Context, c *nodescontrol.Client, _ map[string]string) error {
			got, _, err := c.Swarms(ctx)
			if err == nil && (len(got) != 1 || got[0].LiveAt == nil || len(got[0].Nodes) == 0 || got[0].Nodes[0].ChangedAt == nil || len(got[0].Abilities) == 0) {
				err = fmt.Errorf("the swarms read %+v", got)
			}
			return err
		})
		return anyLength(r, "$", "[].abilities", "[].nodes", "[].upstreamDns")
	}
	// unmanaged are the services that nodes-control does not have.
	unmanaged := func(trigger contracts.Trigger) contracts.GoldenRow {
		return anyLength(row(trigger, "a service that nobody has taken over"+by, "listSwarms", "", nil, []string{"[].id", "[].unmanaged[].name", "[].unmanaged[].application", "[].unmanaged[].image"},
			func(ctx context.Context, c *nodescontrol.Client, _ map[string]string) error {
				got, _, err := c.Swarms(ctx)
				if err == nil && (len(got) == 0 || len(got[0].Unmanaged) == 0 || got[0].Unmanaged[0].Name == "" || got[0].Unmanaged[0].Application == "") {
					err = fmt.Errorf("the swarms read %+v", got)
				}
				return err
			}), "$", "[].unmanaged")
	}
	services := func(trigger contracts.Trigger) contracts.GoldenRow {
		return anyLength(row(trigger, "a service that was taken over"+by, "listServices", "", nil, []string{"[].id", "[].consumer", "[].swarm", "[].name", "[].wanted", "[].state", "[].running", "[].live.labels", "[].live.image", "[].live.replicas",
			"[].live.networks[].name", "[].live.networks[].address", "[].live.dns", "[].live.updatedAt"}, func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
			got, err := c.Services(ctx, "qv1t2x0k9m3c7r5b8n4d6f0gh")
			if err == nil && (len(got) != 1 || got[0].Live == nil || got[0].Live.Image == "" || len(got[0].Live.Networks) == 0) {
				err = fmt.Errorf("the services read %+v", got)
			}
			return err
		}), "$", "[].live.dns", "[].live.networks")
	}
	outcome := func(trigger contracts.Trigger, state, deployment, want string) contracts.GoldenRow {
		r := row(trigger, state, "listServiceResults", "", nil, results, func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
			got, _, err := c.Results(ctx, p["service"], deployment)
			if err == nil && (len(got) == 0 || got[0].Outcome != want) {
				err = fmt.Errorf("the results read %+v", got)
			}
			return err
		})
		r.Exact = []string{"[].outcome"}
		r.KeepsElements = []string{"$"}
		return r
	}
	comparison := func(trigger contracts.Trigger, state, code string) contracts.GoldenRow {
		req := nodesRequest("laptop", "dev-example")
		r := row(trigger, state, "compareService", code, req, []string{"found", "replacesTasks", "problem", "changes[].field", "changes[].name", "changes[].change", "changes[].replacesTasks", "problems"},
			func(ctx context.Context, c *nodescontrol.Client, _ map[string]string) error {
				got, err := c.Compare(ctx, req)
				if err == nil && (got.Found == nil || got.ReplacesTasks == nil || len(got.Changes) == 0) {
					err = fmt.Errorf("the comparison reads %+v", got)
				}
				return err
			})
		r.KeepsElements = []string{"$.changes"} // not every change has a name
		r.AnyLength = []string{"problems"}
		return r
	}
	takeOver := func(state, code string) contracts.GoldenRow {
		return row(move, state, "takeOverService", code, map[string]string{"consumer": nodescontrol.Consumer, "swarm": "laptop", "application": "dev:example"}, service,
			func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
				_, err := c.TakeOver(ctx, p["service"], "laptop", "dev:example")
				return err
			})
	}
	end := func(trigger contracts.Trigger, state, operation string, known bool) contracts.GoldenRow {
		var reads []string
		if !known {
			reads = refused
		}
		return row(trigger, state, operation, "", nil, reads, func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
			do := c.Remove
			if operation == "handBackService" {
				do = c.HandBack
			}
			found, err := do(ctx, p["service"])
			if err == nil && found != known {
				err = fmt.Errorf("the service was found: %v", found)
			}
			return err
		})
	}
	bounce := func(state, code string) contracts.GoldenRow {
		return row(restart, state, "restartService", code, map[string]string{"deployment": "restart-1"}, service,
			func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
				_, err := c.Restart(ctx, p["service"], "restart-1")
				return err
			})
	}
	decided := nodesRequest("laptop", "dev-example")
	decided.Deployment = "deployment-1"
	return gm.Pact(t, pactConsumer, nil,
		put(appReleased, "a service that nobody requested"+by, ""),
		put(appReleased, healthy, ""),
		put(appReleased, updating, nodescontrol.CodeUpdateRunning),
		put(appReleased, "a service that was removed"+by, nodescontrol.CodeEnded),
		put(appReleased, "a swarm service past the allotment, asked by a service of the project qits", nodescontrol.CodeNoSpace),
		put(move, "a service that was taken over"+by, ""),
		put(appReleased, "a healthy service in a swarm that is away"+by, ""),
		putThere(appReleased, "a service that nobody requested"+by),
		shares(appReleased),
		get(appReleased, healthy, true),
		swarms(appReleased),
		unmanaged(appReleased),
		services(appReleased),
		anyLength(row(appReleased, "a swarm without services"+by, "listSwarmVolumeNodes", "", nil, []string{"[].id", "[].hostname", "[].state", "[].availability"},
			func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
				got, err := c.VolumeNodes(ctx, p["swarm"], "example-data")
				if err == nil && (len(got) != 1 || got[0].Hostname == "") {
					err = fmt.Errorf("the nodes read %+v", got)
				}
				return err
			}), "$"),
		anyLength(row(appReleased, "a service that nobody requested"+by, "listOrphans", "", nil, []string{"[].kind", "[].id", "[].name"},
			func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
				got, err := c.OrphanServices(ctx)
				if err == nil && len(got) != 1 {
					err = fmt.Errorf("the orphans read %v", got)
				}
				return err
			}), "$"),
		get(appReleased, unknown, false),
		ending(appReleased, "a service that was removed"+by),
		ending(move, "a service that was handed back"+by),
		outcome(appReleased, healthy, "", nodescontrol.OutcomeHealthy),
		outcome(appReleased, updating, "", nodescontrol.OutcomePending),
		outcome(appReleased, watched, "", nodescontrol.OutcomePending),
		outcome(appReleased, "a service whose tasks were kept"+by, "deployment-2", nodescontrol.OutcomeHealthy),
		anyLength(outcome(appReleased, "a service that was rolled back"+by, "deployment-2", nodescontrol.OutcomeRolledBack), "[].failedTasks"),
		outcome(appReleased, "a service whose image is missing"+by, "deployment-1", nodescontrol.OutcomeFailed),
		outcome(move, "a service that was taken over"+by, "", nodescontrol.OutcomeHealthy),
		outcome(move, "a service whose takeover failed"+by, "", nodescontrol.OutcomeFailed),
		row(appReleased, updated, "rollBackService", "", map[string]string{"deployment": "rollback-1"}, service,
			func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
				_, err := c.Rollback(ctx, p["service"], "rollback-1")
				return err
			}),
		// Once it is back there is no version before any more. The result and what runs say that it is (StandingOf).
		row(appReleased, "a service whose version before was put back"+by, "getService", "", nil,
			append(slices.Clone(service), "result.operation", "result.deployment", "result.outcome", "live.labels", "live.image", "tasks[].wanted", "tasks[].state", "tasks[].image", "tasks[].deployment"),
			func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
				s, _, err := c.Get(ctx, p["service"])
				if err == nil && (s.VersionBefore != nil || len(s.Tasks) != 1 || s.Tasks[0].Wanted != "running" || s.Tasks[0].State != "running" || s.Tasks[0].Deployment == nil || *s.Tasks[0].Deployment != "deployment-1" || s.Live == nil || s.Result == nil || s.Result.Operation != nodescontrol.OperationDeploy ||
					s.Result.Deployment == nil || *s.Result.Deployment != "rollback-1" || s.Result.Outcome != nodescontrol.OutcomeHealthy) {
					err = fmt.Errorf("it reads %+v", s)
				}
				return err
			}),
		// A deployment that has a result is not taken again. The answer has the result of another one then (putNodes).
		row(appReleased, updated, "putService", "", decided, append(slices.Clone(service), "result.operation", "result.deployment", "result.outcome"),
			func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
				s, err := c.Put(ctx, p["service"], decided)
				if err == nil && (s.Result == nil || s.Result.Deployment == nil || *s.Result.Deployment != "deployment-2") {
					err = fmt.Errorf("it reads %+v", s)
				}
				return err
			}),
		row(appReleased, healthy, "rollBackService", nodescontrol.CodeNoVersionBefore, map[string]string{"deployment": "rollback-1"}, nil,
			func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
				_, err := c.Rollback(ctx, p["service"], "rollback-1")
				return err
			}),
		bounce(healthy, ""),
		bounce(updating, nodescontrol.CodeUpdateRunning),
		row(scale, healthy, "putServiceReplicas", "", map[string]any{"replicas": 0, "deployment": "scale-1"}, service,
			func(ctx context.Context, c *nodescontrol.Client, p map[string]string) error {
				_, err := c.Scale(ctx, p["service"], 0, "scale-1")
				return err
			}),
		comparison(appReleased, compareAnswer, ""),
		comparison(compare, compareAnswer, ""),
		comparison(move, compareAnswer, ""),
		takeOver("a service that nobody has taken over"+by, ""),
		takeOver("a service that is being taken over"+by, ""),
		takeOver("a service that was taken over"+by, ""),
		end(move, "a service that was taken over"+by, "handBackService", true),
		end(move, "a service whose takeover failed"+by, "handBackService", true),
		end(move, unknown, "handBackService", false),
		// A service moves to another node: what the check asks, the new copy, and the end of the old one.
		machines(another),
		shares(another),
		swarms(another),
		services(another),
		comparison(another, compareAnswer, ""),
		putThere(another, "a service that nobody requested"+by),
		get(another, healthy, true),
		outcome(another, healthy, "", nodescontrol.OutcomeHealthy),
		end(another, healthy, "removeService", true),
		end(another, unknown, "removeService", false),
		ending(another, "a service that was removed"+by),
		// The new node is silent: the removal is taken all the same.
		end(another, "a healthy service in a swarm that is away"+by, "removeService", true),
		// Moving public-ingress to a public-endpoint node enrolls and pins its certificate (qits-5995).
		pinEndpoint(another, "an unpinned public-endpoint"+by, ""),
		pinEndpoint(another, "an unpinned public-endpoint, asked with a wrong hmac", nodescontrol.CodeHMACMismatch),
		pinEndpoint(another, "a pinned public-endpoint"+by, nodescontrol.CodeEnrollmentNotOpen),
		end(retire, healthy, "removeService", true),
		end(retire, unknown, "removeService", false),
	)
}
