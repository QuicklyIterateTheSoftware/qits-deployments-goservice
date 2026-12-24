# This repository

> Replace this file with a description of what this component is and does.

This is a **component repository** of a qits project. It was created blank and attached to its
project's wrapper repository as a submodule, at `components/<component>/<repository>` — the
directory says which component it belongs to, and its name tells a reader the role it plays
(`-service`, `-daemon`, `-frontend`, `-app`, `-cli`, `-oci`, `-javalib`/`-jslib`). The name decides
nothing: what kind of component it is is stated in `.config/qits/repository.yml`
(`repository: { archetype: DAEMON }`) or when it is created.

The wrapper is the project: a repository that is not one of its `.gitmodules` entries is not part of
the project, and reconciling the wrapper is what puts a stray one back.

## Files

- `.config/qits/repository.yml` — this repository's qits configuration: its actions and bootstrap
  chain. It is read in-container per workspace from your branch's checkout, so editing it is an
  ordinary commit.
- `.gitignore` — build output and local state, per language. Add yours as the component grows.

## API

`docs/openapi.yml` is the source. `internal/apigen`, the types and routes, is generated from it and
committed with it (qits-4859):

```bash
go run qits.wohlben.eu/qits-integrations-golib/openapigen generate   # after a change in docs/openapi.yml
```

The release refuses stale code, and any route registered by hand that `openapigen.yaml` does not
name with a reason.

## Manual deployment

A release request can hold its deployment (`qits release-request hold-deploy`). Agents, the desk or
people then choose when the release deploys, to coordinate it with other work:
`qits deployments requests approve`, or `decline`. It is not a review; that happens on the release
request.

## Retired applications

`qits deployments retire` stops an application; its repository stays and goes on releasing. A release
that the platform opened by itself, such as a dependency bump or a new memory limit, does not deploy a
retired application again. The deployment list shows it as `DECOMMISSIONED`, with the reason, and
`DeploymentSkipped` announces it. A release that somebody asked for, also one that has a bump in it,
deploys the application again and ends the retirement. qits-release says which it is (`automatic` of
the release request): while it does not answer or does not say, the release waits; if it does not know
the request, the deployment is held for a person, as in "Manual deployment".

## Public endpoints

The paths and ports a release declares are public with its deployment, without another answer. A person
can close one: [docs/endpoints.md](docs/endpoints.md).
