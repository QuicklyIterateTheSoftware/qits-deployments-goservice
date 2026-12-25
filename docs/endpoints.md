# Declared public endpoints

A service states what it wants reachable from outside in `.config/qits/endpoints.yml` (a variant:
`endpoints.<variant>.yml`). The deployer reads it at the release tag. What it declares is
reviewed on the release request, and is public once the release is deployed, without another answer. The
paths are served by the public ingress (below). `public.yml`, the path prefixes
on `public.qits.<domain>`, is another file with its own table.

```yaml
version: 1
issuer: true            # optional, false when absent: the service issues download keys
endpoints:
  - https: /join        # a path prefix on the public host of the service's project
    cookies: [state]    # optional
    access: open        # optional, open when absent
  - https: /join/sh
    access: key         # only a request with a valid download key
  - port: 27812/udp     # must match a `publishes:` entry of deployments.yml
```

- A path and a cookie name follow the rules of `public.yml`, at most 4 cookie names per application.
- `access` of a path is `open` or `key` (qits-5197). With `key` the public ingress forwards only a
  request that carries a valid download key. A path that no endpoint covers needs a key too. Paths of
  one service may lie within each other with another access each, `/join` open and `/join/sh` key: the
  ingress takes the longest path that a request lies within. A port has no `access`.
- `issuer: true` lets the service hand the ingress its download-key lines: the ingress takes them only
  from the `issuers` of its host's table.
- `port` is the published port with its protocol, `tcp` or `udp`. A port has one spelling, here and in
  `publishes:`: `0443` and `+443` are refused.
- An unknown key, version or form refuses the whole file. `endpoints: []` declares none.

## Who has an endpoint

- Two services of one project cannot have overlapping paths in one environment (`/join` and
  `/join/x` overlap). Services of different projects can: each project has its own host.
- A port with its protocol has one service on the whole platform. That another service publishes it
  is enough, also when it does not declare it as an endpoint. A deployment that publishes a port of
  another service fails before it changes anything.
- The service that has an endpoint deployed keeps it. The other's is refused until it is free: when
  its holder is retired or deployed without it, the one that has waited longest gets it.
- A port that the release does not publish is refused.
- A port in `publishes:` is an endpoint also when the file does not name it, or there is no file.
- An application that is stopped keeps its endpoints. A retired one has none. A renamed one hands
  them to its successor.
- A path is that of a service with everything below it. Where `/a` is public and `/a/b` of the same
  service is refused, `/a` serves `/a/b` all the same: the list and the answer say so.
- The cookie names of all public hosts and the size of the ingress's table have a limit (below). A path
  that does not fit is not public, the list says why, and it gets its place by itself once there is
  room. What is public already keeps its place; then the one declared first comes first, then the order
  of the names.
- An endpoint is the same one across versions. Another path, port, project or set of cookies is
  another endpoint. What no deployed release declares is never opened. Another `access` or `issuer` is
  the same endpoint: a release that changes only them keeps its id and a person's refusal.

## A person can close it

`qits deployments endpoints refuse` closes one path or port by hand, now and in every later version.
`qits deployments endpoints approve` opens it again; nothing else needs an approval. That holds for
`access` and `issuer` too: a path that goes from `key` to `open`, or a release that declares
`issuer: true`, is reviewed on its release request like a new endpoint, and asks nothing more. From
`open` to `key` narrows. A refusal holds whatever the access is.

- The refusal is for the path or port of an application in an environment. It holds with other cookies,
  after a release or a retirement that dropped it, and for the successor of a rename. The list keeps it
  for that long, with `deployed: false` while no deployed release declares it.
- It is for exactly that path: a later release may declare a longer one or the parent.
- Refusing a nested key-only path takes it out of the table, so until no open path is left (qits-5197
  step 5) it then falls under an open parent prefix of the same application: `/join/sh` refused is
  answered by `/join`, without a key.
- **A refused path** is free for others. Its service is deployed and runs.
- **A refused port** is free for others. A deployment that still publishes it fails with the reason,
  since swarm opens the port with the service: a release, a redeploy, a rollback, a rename and what a
  restart left. That is asked again right before a service is changed, so a port that is refused during
  the image pull is not opened.
- Only a person's own sign-in refuses and opens again. An agent, a desk and a service get 403 whatever
  roles they have (`internal/api/person.go`), and so does a token that does not say what it is.
- An invalid file, or one that could not be read, closes nothing: the application keeps what it has.

## An open port

The published ports of a running service follow its deployed release (qits-5069):

- A release without a `publishes:` entry closes the port, one with a new entry opens it. An
  update that changes no port states none, so docker leaves them as they are.
- **Refusing a port that is open closes it**, without a deployment: the worker updates the service to
  one without the port, after the deployment that is running, if any. That restarts the service. A
  task that fails then is not rolled back, since that would open the port again. If the port is open
  all the same, because swarm rolled a failed release back, it is closed with the next observation at
  the latest.
- The version that publishes a refused port keeps running without it and cannot be deployed again, also
  not for a setting or a certificate. Opened again, the port opens with the next deployment.
- Refusing `443/tcp` of `qits-public` or `47812/udp` of `qits-gateway` shuts the public host or the
  tunnel.
- docker removes a published port by its container port and mode. Where a release drops one of two
  published ports of the same container port, the service is created again.
- The list has every port that docker reports as published, whatever is declared, and says of each
  whether it is `open`. One that no deployed release publishes is `undeclared` and has no
  answer to give.

## The public ingress

One service serves the paths, each project's on `https://<project>.public.<domain>:8443`: the
application `public-ingress` of the repository `public-ingress-goservice` in the project `public`. Its
deployments.yml states `public_ingress: true`, which is refused for every other service. It also needs
`exposure: isolated`, `tls: own`, `publishes: 8443:8443` and `publish_mode: host`, and no `host`,
`public_name`, `renamed_from` or `certificate_reload: memory`. Its health is asked on container port
8080 alone, at `health_path` (`/q/health/ready` has to be stated, the default carries the
application's name).

It is on no private network, so its deployment hands it everything:

| Variable | Content |
|---|---|
| `QITS_PUBLIC_ENDPOINT_TABLE` | the endpoints that are deployed and not refused, as JSON sorted by host and path. No version is in it. An endpoint with `access: key` has `"access":"key"`; a host has `"issuers"`, the sorted principals of its endpoints whose release says `issuer: true`. Both are left out otherwise: the released ingress refuses to start on a member it does not know (public-138), so a table in which nothing is key and nobody an issuer is byte for byte the one from before qits-5197 |
| `QITS_TLS_CERT_FILE`, `QITS_TLS_KEY_FILE` | its own certificate for `*.public.<domain>`, never the shared one |
| `QITS_TRUST_ANCHORS` | as for every service |

```json
{"version":1,"hosts":[{"host":"nodes.public.example.org","project":"nodes","endpoints":[
  {"path":"/join","principal":"application:nodes-control","application":"nodes-control","environment":"dev","cookies":["state"]},
  {"path":"/join/sh","principal":"application:nodes-control","application":"nodes-control","environment":"dev","cookies":[],"access":"key"}],
  "issuers":["application:nodes-control"]}]}
```

- A service that declares an https endpoint is handed `QITS_PUBLIC_ENDPOINT_HOST`
  (`<project>.public.<domain>`) and `QITS_PUBLIC_ENDPOINT_PORT` (`8443`), refused or not. It registers
  its paths there. None of these variables can be a setting.
- The ingress is deployed again when the table, its certificate or the trust anchors change, and is
  dark for seconds then. A changed table waits until nothing has changed for a minute, five minutes at
  most, so that several changes are one deployment. A release that changes no endpoint causes none.
- A table that takes an endpoint away does not wait, nor one that makes an open path key, adds a key
  path within an open one, or takes an issuer away. If its deployment fails, it is tried again after
  one minute, then two, four and so on, 30 at most. Until the running ingress has the new table, the
  list says that the path is `stillServed`, also when nobody declares it any more.
- The ingress admits an application by its name alone. When another repository releases a name that was
  decommissioned, its deployment stays QUEUED while the running ingress still serves the earlier one,
  for ten minutes at most.
- Linux takes 128 KiB as one environment string. A path that would make the table longer is
  not public. A table that is too long all the same is handed to nobody: the ingress keeps the one it has.
- While the endpoints cannot be read, neither the ingress nor a service is deployed with a guess.
- When `qits-certificates` does not know the project `public` yet or cannot answer, the ingress's
  deployment stays QUEUED and asks again for ten minutes.
- The deployer is the name source of the hosts: `GET /deployments/api/public-names`
  ([name-sources.md](name-sources.md)). The wrapper of the project `public` has to list it.
- **The hosts point to the public name of the node that the ingress runs on**,
  `public.<node>.nodes.<domain>` (qits-5017). `<node>` is the node's swarm hostname in lower case, and
  the project `nodes` has to know the machine by the same name. They point to `node.<domain>` before that.
  - Once a minute the deployer asks whether the ingress answers there: a TLS connection to port 8443 with a
    valid certificate for one of its hosts. Only then the hosts change to that name. So the node's
    public address is recorded and in the DNS before anything points to it.
  - They go back to `node.<domain>` only when the ingress answers there and no longer at the node's name.
    While it is dark or DNS fails, nothing changes. A change is in the DNS within a few minutes, since
    qits-dns reads the names every three.
  - Before the recorded address of the ingress's node is changed or taken away, expect the hosts to be out
    of reach for these minutes. A move to another node is the same as a first one.
- Only the platform's environment has public hosts.
- Browsers count the cookies of all hosts of a domain together. So the names in `public.yml` and those
  of the public paths may be 31 together. A path whose cookies are above that is not public, and a
  release that adds a name above it to its `public.yml` is refused.

## What the ingress really serves

A path is live only while its service holds a session with the ingress, so only the ingress knows which
ones are. The deployer asks it every 30 seconds (qits-5261, `internal/publicedge`), the way services
register: TLS to a host of its table on port 8443, with the workload certificate of this service, and
`{"op":"status"}` on the control stream. It sends no bearer there. The ingress answers only the
application that its `QITS_PUBLIC_STATUS_PRINCIPAL` names: `application:qits-deployments-goservice`, the
name in that certificate.

`qits deployments public-edge show`, `GET /deployments/api/public-edge`, shows each path beside what is
declared:

- `down`: declared, deployed and not refused, but not live. So is a path of an application that was scaled
  to zero.
- `undeclared`: live, but not expected.
- `unknown`: the ingress could not be asked just now. `state` says why: `unreachable`, `unsupported` (it is
  too old for the question, or allows another application to ask; it is then asked every five minutes) or
  `absent`. The figures are those of the last good answer, at `askedAt`.
- The answer and the samples for the requests per second are in memory: a restart of this service begins
  again. Nothing here holds up a deployment or the readiness of this service.

**The alarm.** A path that is `down` for three minutes opens a ticket. A restart of its service takes less,
and a new start of the ingress begins the three minutes again. A path that the ingress does not have in its
table yet, and one that is `undeclared` (`stillServed` in the list above), has ten minutes, since a changed table takes up
to five until it is deployed.

- The service counts these paths in the gauges `qits.public.edge.paths.down` and
  `qits.public.edge.paths.undeclared`. The rules in `.config/qits/observability.yml` open one ticket each,
  for however many paths, and close it 10 or 20 minutes after the last one is over.
- Each path also has one line in the log, a WARN. An ERROR would be an error issue of its own in
  qits-observability, for which the desk is asked to file a second ticket.
- While the ingress cannot be asked, the gauges of the paths have no value, and an open ticket on them
  closes. An ingress that gives no answer for three minutes has an alarm of its own: the gauge
  `qits.public.edge.silent` and the rule `public-edge-silent`.

## What is reported

A refused path never fails a deployment. The reason is on the deployment (`qits deployments list`) and
in `qits deployments endpoints list`, whose JSON also has the files that are invalid or could not be
read. With such a file the application keeps the endpoints it had.

## public.yml: access and issuer

`public.yml`, the path prefixes on `public.qits.<domain>`, has the same two (qits-5197):

```yaml
version: 1
issuer: true             # optional, false when absent
claims:
  - prefix: /onboarding/api/redeem
    cookies: [state]     # optional
    access: key          # optional, open when absent
```

- `access` is `open` or `key`, `issuer` `true` or `false`; any other value, or either twice, refuses the
  file, as an unknown key does. Prefixes of one file may lie within each other with another access each.
- `QITS_PUBLIC_CLAIM_TABLE`, the table qits-public is handed, has `"access":"key"` on a key claim and a
  top-level `"issuers"`, the sorted principals of the environment's granted claims whose file says
  `issuer: true`. Both are left out otherwise, as in the ingress's table: the released qits-public
  refuses a member it does not know.

```json
{"version":1766650000000,"claims":[{"principal":"application:qits-onboarding","application":"qits-onboarding",
  "environment":"dev","deployedVersion":"2026.1225.1","prefix":"/onboarding/api/redeem","cookies":["state"],"access":"key"}],
  "refused":[],"issuers":["application:qits-onboarding"]}
```

- Two deployed versions of one application that claim the same prefix, during a deployment, give the
  narrower access, and either's `issuer: true` counts.
- `GET /deployments/api/public-claims` answers the same for every environment, but always with
  `access` (`open` or `key`) and `issuers` (`[]` for none).
- qits-public is deployed again when the access of a claim or the issuers change; a table that is all open
  and has no issuer keeps the digest it had before qits-5197.
