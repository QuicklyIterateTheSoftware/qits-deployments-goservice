# Declared public endpoints

A service states what it wants reachable from outside in `.config/qits/endpoints.yml` (a variant:
`endpoints.<variant>.yml`). The deployer reads it at the release tag, and a person approves each new
endpoint. The approved paths are served by the public ingress (below). `public.yml`, the path prefixes
on `public.qits.<domain>`, is another file with its own table.

```yaml
version: 1
endpoints:
  - https: /join        # a path prefix on the public host of the service's project
    cookies: [state]    # optional
  - port: 27812/udp     # must match a `publishes:` entry of deployments.yml
```

- A path and a cookie name follow the rules of `public.yml`, at most 4 cookie names per application.
- `port` is the published port with its protocol, `tcp` or `udp`. A port has one spelling, here and in
  `publishes:`: `0443` and `+443` are refused.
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
- A path is that of a service with everything below it. Where `/a` is approved and `/a/b` of the same
  service is refused or waits, `/a` serves `/a/b` all the same: the list and the answer say so.
- An endpoint is the same one across versions. Another path, port, project or set of cookies is
  another endpoint.

## A person approves it

- An approval holds for exactly one endpoint: environment, project, application, path or port with
  protocol, and cookies. The same endpoint in a new version needs none, a changed one does.
- **A waiting path** is not public. Its service is deployed and runs.
- **A waiting port** holds the deployment, since swarm opens the port with the service: a release, an
  approved release, a redeploy, a rollback, a rename, a variant and what a restart left. The held
  deployment request says so and goes on once a person approves. Nothing is changed until then.
- The answer is asked for again right before a service is changed, so a port that is refused during the
  image pull is not opened.
- The list shows the container port behind a published port. It is not part of what is approved: a
  release that changes it alone needs no new approval.
- **A refused path or port** is free for others. Held deployments are declined, and a release that
  still publishes the port fails with the reason.
- Only a person's own sign-in decides: `qits deployments endpoints approve|refuse`, or
  `qits deployments requests approve` for a held deployment with its ports. An agent, a desk and a
  service get 403 whatever roles they have (`internal/api/person.go`), and so does a token that does
  not say what it is.
- An approval ends when the application is deployed with a valid file that no longer names the
  endpoint, or is retired. An invalid file, or one that could not be read, ends nothing.
- `443/tcp` of `qits-public` and `47812/udp` of `qits-gateway`, in the project `qits`, are approved by
  rule (`approvedByRule` in `internal/endpoints/approval.go`).

## An open port

The published ports of a running service follow its deployed release (qits-5069):

- A release without a `publishes:` entry closes the port, one with a new approved entry opens it. An
  update that changes no port states none, so docker leaves them as they are.
- **Refusing a port that is open closes it**, without a deployment: the worker updates the service to
  one without the port, after the deployment that is running, if any. That restarts the service. A
  task that fails then is not rolled back, since that would open the port again. If the port is open
  all the same, because swarm rolled a failed release back, it is closed with the next observation at
  the latest.
- The version that publishes a refused port keeps running without it and cannot be deployed again, also
  not for a setting or a certificate. Approved again, the port opens with the next deployment.
- Refusing `443/tcp` of `qits-public` or `47812/udp` of `qits-gateway` shuts the public host or the
  tunnel.
- docker removes a published port by its container port and mode. Where a release drops one of two
  published ports of the same container port, the service is created again.
- The list has every port that docker reports as published, whatever is declared, and says of each
  whether it is `open`. One that no deployed release publishes has no answer to give.

## The public ingress

One service serves the approved paths, each project's on `https://<project>.public.<domain>:8443`: the
application `public-ingress` of the repository `public-ingress-goservice` in the project `public`. Its
deployments.yml states `public_ingress: true`, which is refused for every other service. It also needs
`exposure: isolated`, `tls: own`, `publishes: 8443:8443` and `publish_mode: host`, and no `host`,
`public_name`, `renamed_from` or `certificate_reload: memory`. Its health is asked on container port
8080 alone, at `health_path` (`/q/health/ready` has to be stated, the default carries the
application's name). Its port waits for a person like any
other.

It is on no private network, so its deployment hands it everything:

| Variable | Content |
|---|---|
| `QITS_PUBLIC_ENDPOINT_TABLE` | the endpoints that are deployed, approved and not refused, as JSON sorted by host and path. No version is in it |
| `QITS_TLS_CERT_FILE`, `QITS_TLS_KEY_FILE` | its own certificate for `*.public.<domain>`, never the shared one |
| `QITS_TRUST_ANCHORS` | as for every service |

```json
{"version":1,"hosts":[{"host":"nodes.public.example.org","project":"nodes","endpoints":[
  {"path":"/join","principal":"application:nodes-control","application":"nodes-control","environment":"dev","cookies":["state"]}]}]}
```

- A service that declares an https endpoint is handed `QITS_PUBLIC_ENDPOINT_HOST`
  (`<project>.public.<domain>`) and `QITS_PUBLIC_ENDPOINT_PORT` (`8443`), approved or not. It registers
  its paths there. None of these variables can be a setting.
- The ingress is deployed again when the table, its certificate or the trust anchors change, and is
  dark for seconds then. A changed table waits until nothing has changed for a minute, five minutes at
  most, so that several changes are one deployment. A release that changes no endpoint causes none.
- A table that takes an endpoint away does not wait. If its deployment fails, it is tried again after
  one minute, then two, four and so on, 30 at most. Until the running ingress has the new table, the
  list says that the path is `stillServed`, also when nobody declares it any more.
- The ingress admits an application by its name alone. When another repository releases a name that was
  decommissioned, its deployment stays QUEUED while the running ingress still serves the earlier one,
  for ten minutes at most.
- Linux takes 128 KiB as one environment string. An approval that would make the table longer is
  refused with 409, and a table that is too long is handed to nobody: the ingress keeps the one it has.
- While the endpoints cannot be read, neither the ingress nor a service is deployed with a guess.
- When `qits-certificates` does not know the project `public` yet or cannot answer, the ingress's
  deployment stays QUEUED and asks again for ten minutes.
- The deployer is the name source of the hosts: `GET /deployments/api/public-names`
  ([name-sources.md](name-sources.md)). The wrapper of the project `public` has to list it.
- Only the platform's environment has public hosts.
- Browsers count the cookies of all hosts of a domain together. So the names in `public.yml` and those
  of the approved endpoints may be 31 together. An approval above that is refused with 409, and so is
  a release that adds a name to its `public.yml`.

## What is reported

A refused path never fails a deployment. The reason is on the deployment (`qits deployments list`) and
in `qits deployments endpoints list`, whose JSON also has the files that are invalid or could not be
read. With such a file the application keeps the endpoints it had.
