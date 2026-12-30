# nodes-control golden masters (copy)

- Copy of the golden masters of nodes-control-goservice, release `2026.1229.233351`, project `nodes`.
- A copy, because no repository of the project qits may name a module of another project in go.mod or go.sum
  (qits-5177).
- nodes-control-goservice verifies the published pact of this service in its own release.
- What this service calls: the swarm services, section 16 of nodes-control's `docs/contract.md`
  (`internal/contracts/nodescontrol_pact_test.go`).
- Refresh it by hand when the calls change, from a clone of nodes-control-goservice:

      rm -rf golden-masters && git -C <clone> archive <version> golden-masters | tar x
