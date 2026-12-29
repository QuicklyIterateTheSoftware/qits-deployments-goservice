package swarm

import (
	"strings"
	"testing"

	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
)

func TestTheGuardRefusesEveryCommandThatWritesAServiceOfAnotherHome(t *testing.T) {
	const id = "0123456789abcdefghijklmno"
	for args, refused := range map[string]bool{
		"service update --detach --image x:2 dev-a":                          true,
		"service update --detach --force dev-a":                              true,
		"service update --detach --replicas 0 dev-a":                         true,
		"service update --detach --dns-add 10.0.0.1 dev-a":                   true,
		"service update --label-rm qits.nodes.id dev-a":                      true,
		"service rollback --detach dev-a":                                    true,
		"service rm dev-a":                                                   true,
		"service rm dev-b dev-a":                                             true,
		"service remove dev-a":                                               true,
		"service scale dev-a=0":                                              true,
		"service scale dev-b=1 dev-a=0":                                      true,
		"service create --detach --name dev-a x:1":                           true,
		"service create --detach --name=dev-a x:1":                           true,
		"service rm " + id:                                                   true, // whose it is cannot be seen
		"stack deploy -c f qits":                                             true,
		"service update --detach --image x:2 dev-b":                          false,
		"service create --name dev-b --network name=n,alias=dev-a x:1":       false,
		"service inspect --format {{.ID}} dev-a":                             false,
		"service ps dev-a":                                                   false,
		"service logs --tail 100 dev-a":                                      false,
		"service ls":                                                         false,
		"inspect dev-a":                                                      false,
		"network create -d overlay n":                                        false,
		"run --rm --network qits-private postgres psql -h dev-a -c select 1": false,
	} {
		words := strings.Split(args, " ")
		if got := writtenAway(words, []homes.Home{{Service: "dev-a", State: homes.TakingOver}}) != ""; got != refused {
			t.Errorf("docker %s: refused %v, want %v", args, got, refused)
		}
		if writtenAway(words, nil) != "" {
			t.Errorf("docker %s is refused, though every service is at home in Docker", args)
		}
	}
}
