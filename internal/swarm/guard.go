package swarm

// One writer for each service (qits-5343). Every docker command of this process goes through Driver.Runner,
// those of internal/resources and internal/dbdrops too, so that is where a command is refused that would
// write a service which nodes-control has. The driver sends such a write to nodes-control before it comes
// here (home.go), so a refusal is a fault of the deployer, and never the way it works.

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/homes"
)

// ErrOtherHome is a docker command that was not run, since another one writes the service.
var ErrOtherHome = errors.New("nodes-control writes this service, so docker is not asked to")

// guard is a Runner that refuses the writes to services which are not at home in Docker.
type guard struct {
	Runner
	homes *homes.Homes
}

func (g guard) Run(ctx context.Context, env []string, stdin string, name string, args ...string) (CmdResult, error) {
	if service := writtenAway(args, g.homes.Away()); service != "" {
		return CmdResult{}, fmt.Errorf("docker %s %s: %w", args[0], args[1], fmt.Errorf("%s: %w", service, ErrOtherHome))
	}
	return g.Runner.Run(ctx, env, stdin, name, args...)
}

// readsService are the subcommands of `docker service` that change nothing.
var readsService = []string{"inspect", "logs", "ls", "ps", "list"}

// dockerID is what docker calls a service itself, whole or as it lists it.
var dockerID = regexp.MustCompile(`^(?:[0-9a-z]{12}|[0-9a-z]{25})$`)

// writtenAway is the service among away that args would write, "" when there is none. A command that names a
// service by docker's id is counted as one of them: which one it is cannot be seen.
func writtenAway(args []string, away []homes.Home) string {
	if len(away) == 0 || len(args) < 2 {
		return ""
	}
	if args[0] == "stack" && !slices.Contains([]string{"ls", "ps", "services", "config"}, args[1]) {
		return away[0].Service // it writes services that it does not name
	}
	if args[0] != "service" || slices.Contains(readsService, args[1]) {
		return ""
	}
	for i, a := range args[2:] {
		word := strings.TrimPrefix(a, "--name=")
		if args[1] == "scale" {
			word, _, _ = strings.Cut(word, "=")
		}
		for _, home := range away {
			if word == home.Service {
				return home.Service
			}
		}
		last := i == len(args)-3
		if args[1] != "create" && (last || args[1] == "rm" || args[1] == "scale") && dockerID.MatchString(word) {
			return away[0].Service
		}
	}
	return ""
}
