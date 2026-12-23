# Declared public endpoints

A service states what it wants reachable from outside in `.config/qits/endpoints.yml` (a variant:
`endpoints.<variant>.yml`). The deployer reads it at the release tag, and a person approves each new
endpoint. No path is exposed because of this file yet; `endpoints.Service.Served` is what may be. `public.yml`, the path prefixes on
`public.qits.<domain>`, is another file with its own table.

```yaml
version: 1
endpoints:
  - https: /join        # a path prefix on the public host of the service's project
    cookies: [state]    # optional
  - port: 27812/udp     # must match a `publishes:` entry of deployments.yml
```

- A path and a cookie name follow the rules of `public.yml`, at most 4 cookie names per application.
- `port` is the published port with its protocol, `tcp` or `udp`.
- An unknown key, version or form refuses the whole file. `endpoints: []` declares none.

## Who has an endpoint

- Two services of one project cannot have overlapping paths in one environment (`/join` and
  `/join/x` overlap). Services of different projects can: each project has its own host.
- A port with its protocol has one service on the whole platform. That another service publishes it
  is enough, also when it does not declare it as an endpoint.
- The service that has an endpoint deployed keeps it. The other's is refused until it is free: when
  its holder is retired or deployed without it, the one that has waited longest gets it.
- A port that the release does not publish is refused.
- A port in `publishes:` is an endpoint also when the file does not name it, or there is no file.
- An application that is stopped keeps its endpoints. A retired one has none. A renamed one hands
  them to its successor.
- An endpoint is the same one across versions. Another path, port, project or set of cookies is
  another endpoint.

## A person approves it

- An approval holds for exactly one endpoint: environment, project, application, path or port with
  protocol, and cookies. The same endpoint in a new version needs none, a changed one does.
- **A waiting path** is not public. Its service is deployed and runs.
- **A waiting port** holds the deployment, since swarm opens the port with the service: a release, an
  approved release, a redeploy, a rollback, a rename, a variant and what a restart left. The held
  deployment request says so and goes on once a person approves. Nothing is changed until then.
- **A refused path or port** is free for others. Held deployments are declined, and a release that
  still publishes the port fails with the reason. A port that is open already cannot be refused.
- Only a person's own sign-in decides: `qits deployments endpoints approve|refuse`, or
  `qits deployments requests approve` for a held deployment with its ports. An agent, a desk and a
  service get 403 whatever roles they have (`internal/api/person.go`), and so does a token that does
  not say what it is.
- An approval ends when the application is deployed with a valid file that no longer names the
  endpoint, or is retired. An invalid file, or one that could not be read, ends nothing.
- `443/tcp` of `qits-public` and `47812/udp` of `qits-gateway`, in the project `qits`, are approved by
  rule (`approvedByRule` in `internal/endpoints/approval.go`).

An update of a running service does not change its published ports: swarm keeps those it was created
with. A release without a `publishes:` entry therefore ends the approval but does not close the port;
retiring the application does.

## What is reported

A refused path never fails a deployment. The reason is on the deployment (`qits deployments list`) and
in `qits deployments endpoints list`, whose JSON also has the files that are invalid or could not be
read. With such a file the application keeps the endpoints it had.
