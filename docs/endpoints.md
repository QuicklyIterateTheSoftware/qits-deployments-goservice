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
    on_demand: true     # optional, false when absent: open only while the service needs it
  - port: 27812/udp     # must match a `publishes:` entry of deployments.yml
```

- A path and a cookie name follow the rules of `public.yml`, at most 4 cookie names per application.
- `access` of a path is `open` or `key` (qits-5197). With `key` the public ingress forwards only a
  request that carries a valid download key. A path that no endpoint covers needs a key too. Paths of
  one service may lie within each other with another access each, `/join` open and `/join/sh` key: the
  ingress takes the longest path that a request lies within. A port has no `access`.
- `on_demand: true` says that the service itself opens and closes the path: it holds a session with the
  ingress only while somebody needs it, such as a join while an invitation is open (qits-5479, qits-5395).
  That such a path is not live is no fault ([below](#what-the-ingress-really-serves)). It allows nothing
  that the path without it does not. **A deployer older than this refuses the whole file for it**, so the
  deployer that knows it has to be live before a release that uses it. A port has no `on_demand`.
- `issuer: true` lets the service hand the ingress its download-key lines: the ingress takes them only
  from a service whose certificate states it for that host.
- `port` is the published port with its protocol, `tcp` or `udp`. A port has one spelling, here and in
  `publishes:`: `0443` and `+443` are refused.
- A port of the machine (`publish_mode: host`, the default) needs `update_order: stop-first`. Without it the file
  is refused: two tasks cannot have one port (qits-5343).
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
  service is refused, `/a` serves `/a/b` all the same: the list says so.
- The cookie names of all public hosts and what one service's credential can state have a limit (below). A path
  that does not fit is not public, the list says why, and it gets its place by itself once there is
  room. What is public already keeps its place; then the one declared first comes first, then the order
  of the names.
- An endpoint is the same one across versions. Another path, port, project or set of cookies is
  another endpoint. What no deployed release declares is never opened. Another `access`, `issuer`
  or `on_demand` is the same endpoint: a release that changes only them keeps its id.
- A new path or port, one that goes from `key` to `open`, and `issuer: true` are reviewed on the release
  request. Nothing else is asked, and nothing but a release or a retirement closes one again.

## An open port

The published ports of a running service follow its deployed release (qits-5069):

- A release without a `publishes:` entry closes the port, one with a new entry opens it. An
  update that changes no port states none, so docker leaves them as they are.
- docker removes a published port by its container port and mode. Where a release drops one of two
  published ports of the same container port, the service is created again.
- **In host mode a container port can have one host port.** docker binds the last one alone and still
  reports both as published, so the list would call a closed port open (qits-5347).
- The list has every port that docker reports as published, whatever is declared, and says of each
  whether it is `open`. One that no deployed release publishes is `undeclared`.

## The public ingress

One service serves the paths, each project's on `https://<project>.public.<domain>:8443`, and without
a port where it publishes 443 too: the
application `public-ingress` of the repository `public-ingress-goservice` in the project `public`. Its
deployments.yml states `public_ingress: true`, which is refused for every other service. It also needs
`exposure: isolated`, `tls: own` and `publish_mode: host`, and no `host`,
`public_name`, `renamed_from` or `certificate_reload: memory`. It publishes `8443:8443`, or
`443:8444, 8443:8443` in any order, and nothing else. So 443 has a container port of its own:
`443:8443` beside `8443:8443` would leave one of them closed ([above](#an-open-port)). The deployer
asks the ingress on 8443 in both cases, and `public-edge` shows that address. Its health is asked on container port
8080 alone, at `health_path` (`/q/health/ready` has to be stated, the default carries the
application's name).

It is on no private network. Which paths a service may publish it learns from that service's certificate
([below](#what-a-services-credential-states)), and its deployment hands it the rest:

| Variable | Content |
|---|---|
| `QITS_TLS_CERT_FILE`, `QITS_TLS_KEY_FILE` | its own certificate for `*.public.<domain>` and `public.qits.<domain>`, never the shared one. The hosts it serves are those that this covers |
| `QITS_SERVED_HOSTS` | the same two names, in this order |
| `QITS_TRUST_ANCHORS` | as for every service |

- A service that declares an https endpoint is handed `QITS_PUBLIC_ENDPOINT_HOST`
  (`<project>.public.<domain>`) and `QITS_PUBLIC_ENDPOINT_PORT` (`443` or `8443`), refused or not. It
  registers its paths there and makes its public links from them. Neither can be a setting.
- **The port is 443 only while the ACTIVE release of the ingress publishes it**, else 8443 (qits-5347). The
  deployer reads that from what it stored of this release. If it cannot, it logs a WARN and hands out 8443,
  which is open in both cases.
  - A service takes another port with its next deployment, which then starts a new process also for an
    unchanged image. Nothing is deployed because the port changed.
  - **After a rollback of the ingress to 8443 alone**, services that were handed 443 cannot register there
    until they are deployed again. `qits deployments settings preview` shows both ports, the one that runs
    and the next one.
- **What deploys the ingress**: its own releases, a new certificate of its own and new trust anchors. It is
  dark for seconds then. Changed trust anchors wait until nothing has changed for a minute, five minutes
  at most. A public path that is new, changed or gone deploys only the service that declares it.
- **There is no table of the paths any more** (qits-5263). Before, the ingress was handed one as
  `QITS_PUBLIC_ENDPOINT_TABLE` and was deployed again with each change of it. An ingress that still has the
  label `qits.platform.deployments.public-endpoints` still has a table and is deployed again at once,
  without it. If that fails, it is tried again after one minute, then two, four and so on, 30 at most.
  The ingress still reads the variable, so it is refused as a setting: it would grant paths.
- **The ingress must not go back to a version older than 2026.1225.221506**: older ones refuse to start
  without a table. To do so all the same, first go back to a deployer that hands the table over.
- While the endpoints cannot be read, no service is deployed with a guess.
- When `qits-certificates` does not know the project `public` yet or cannot answer, the ingress's
  deployment stays QUEUED and asks again for ten minutes.
- **The second name is the old host** `public.qits.<domain>` of qits-public (qits-5347): the ingress serves it
  as an alias of `qits.public.<domain>`. No service is told it. qits-4989 removes it. The first
  deployment of the ingress after this orders the certificate with both names, and waits for it (below).
- **A temporary certificate never replaces a trusted one** (qits-5347). Until Let's Encrypt has issued,
  `qits-certificates` answers with a temporary one of the platform's own CA. Nobody outside trusts it, and
  no service can register its paths. Only the first deployment, with no ingress running, may start with it.
  - While the running ingress has a trusted one, every deployment of it waits as above: a release, a
    redeploy, a rollback, new trust anchors. After ten minutes it is FAILED with the reason. The running
    ingress goes on unchanged, for as long as no trusted certificate comes. So during an outage of Let's
    Encrypt no release of the ingress goes out if its certificate has to be issued anew.
  - Once the trusted one is issued, the running version is deployed again with it. A newer release that
    failed meanwhile is not: deploy it again.
  - The label `qits.platform.deployments.certificate-temporary` marks an ingress that runs with a temporary
    one. Without it, an ingress that has a certificate counts as trusted.
- The deployer is the name source of the hosts: `GET /deployments/api/public-names`
  ([name-sources.md](name-sources.md)). The wrapper of the project `public` has to list it.
- **The hosts point to the public name of the node that the ingress runs on**,
  `public.<node>.nodes.<domain>` (qits-5017). `<node>` is the node's swarm hostname in lower case, and
  the project `nodes` has to know the machine by the same name. They point to `node.<domain>` before that.
  - Once a minute the deployer asks whether the ingress answers there: a TLS connection to port 8443 with a
    valid certificate for one of the public hosts. Only then the hosts change to that name. So the node's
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

### Moving a port to another service, and back

No port moves by itself: its holder is deployed without it first, then the other service with it. The way
back is a rollback of each in the reverse order, with the same check of the ports. A `stop-first`
application is away during its rollback, so it needs `acceptDowntime: true`
(`POST /deployments/api/applications/{applicationId}/rollback`), which the reason in the event then says.
The deployer itself is never rolled back.

## What a service's credential states

What a service may publish is part of its own credential (qits-5263): the deployer states it on
the service's client at qits-idp, `PUT /idp/api/service-clients/{clientId}/public-endpoints`. The idp puts
it into the service's bearer, and qits-certificates into its workload certificate. **The public ingress
admits a service by that certificate alone**: a path that is not stated cannot be registered.

```json
{"host":"nodes.public.example.org","issuer":false,"paths":[{"path":"/join","access":"open","cookies":["state"]}]}
```

- It has every path that the deployed release declares, in the platform's environment. `access` is always
  written; a file without it, as an older tag has it, means `open`.
- A path that is refused only because **another service of the project has an overlapping one** is stated all
  the same (`pd_endpoint.contested`): the ingress decides who holds it. One that is refused for another
  reason, such as the limit of the cookie names, is not.
- A statement has at most 4 KiB, 32 paths and 4 cookie names. A path that does not fit beside the others of
  its service is refused, and the list says why.
- **During a deployment** both releases run, so before the service is changed the deployer states the paths
  of both: with `key` where one of them says so, and the cookies of both. A path that the new release drops
  is `key` if the new release has it within a `key` path. If both do not fit together, the new release's
  are stated alone. If the statement cannot be written, the deployment fails and nothing was changed.
- **After it**, and at each observation, the client states exactly what the deployed release declares. That
  also repairs what a failed deployment or a lost write has left. A deployment that is under way
  (`STARTING`) is left alone, and so is an application whose file is not known.
- A process learns of a change only with its next bearer or certificate. So a release that may publish
  something else than the running one always starts a new process, also with an unchanged image.
- Only the clients that the deployer has provisioned itself are written. A service without `idp:client`
  has no statement, so its paths are not public.
- With an idp that is too old for the route, the deployer logs a WARN and deploys all the same. Nothing is
  stated then, so the ingress admits nothing, and that is no reason to stop deployments.
- When another repository releases a name that was decommissioned, it does not wait for the ingress: the
  service's client states only what its own release declares.

## What the ingress really serves

A path is live only while its service holds a session with the ingress, so only the ingress knows which
ones are. The deployer asks it every 30 seconds (qits-5261, `internal/publicedge`), the way services
register: TLS to one of the public hosts on port 8443, with the workload certificate of this service, and
`{"op":"status"}` on the control stream. It sends no bearer there. The ingress answers only the
application that its `QITS_PUBLIC_STATUS_PRINCIPAL` names: `application:qits-deployments-goservice`, the
name in that certificate.

`qits deployments public-edge show`, `GET /deployments/api/public-edge`, shows each path beside what is
declared:

- `down`: declared, deployed and not refused, but not live. So is a path of an application that was scaled
  to zero. A path with `on_demand: true` is never `down`, live or not (`onDemand` in the answer): only its
  service knows when it should be open, so nobody else notices that it does not open, or that it stays open.
- `undeclared`: live, but not expected. In `qits deployments endpoints list` such a path is `stillServed`, also
  when nobody declares it any more. That is unknown (null) while the ingress cannot be asked.
- `unknown`: the ingress could not be asked just now. `state` says why: `unreachable`, `unsupported` (it is
  too old for the question, or allows another application to ask; it is then asked every five minutes) or
  `absent`. The figures are those of the last good answer, at `askedAt`.
- The answer and the samples for the requests per second are in memory: a restart of this service begins
  again. Nothing here holds up a deployment or the readiness of this service.

**The alarm.** A path that is `down` for three minutes opens a ticket. A restart of its service takes less,
and a new start of the ingress begins the three minutes again. A path that is `undeclared` has ten minutes:
during a deployment the credential states the paths of both releases, so a new path may be live before the
deployment has settled.

- The service counts these paths in the gauges `qits.public.edge.paths.down` and
  `qits.public.edge.paths.undeclared`. The rules in `.config/qits/observability.yml` open one ticket each,
  for however many paths, and close it 10 or 20 minutes after the last one is over.
- Each path also has one line in the log, a WARN. An ERROR would be an error issue of its own in
  qits-observability, for which the desk is asked to file a second ticket.
- Two services whose credentials state one path are a conflict, which the ingress reports (`conflicts` in
  `-o json`; none from an ingress that is too old for it). The first one keeps the path. The gauge
  `qits.public.edge.paths.conflicting` counts those that last for three minutes, since a renamed service
  runs beside its predecessor for a moment, and the rule `public-path-conflict` opens a ticket. The log has a WARN when one begins and a line when it is over.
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
  - prefix: /join/sh
    cookies: [state]     # optional
    access: key          # optional, open when absent
```

- `access` is `open` or `key`, `issuer` `true` or `false`; any other value, or either twice, refuses the
  file, as an unknown key does. Prefixes of one file may lie within each other with another access each.
- `QITS_PUBLIC_CLAIM_TABLE`, the table qits-public is handed, has `"access":"key"` on a key claim and a
  top-level `"issuers"`, the sorted principals of the environment's granted claims whose file says
  `issuer: true`. Both are left out otherwise: the released qits-public
  refuses a member it does not know.

```json
{"version":1766650000000,"claims":[{"principal":"application:nodes-control","application":"nodes-control",
  "environment":"dev","deployedVersion":"2026.1225.1","prefix":"/join/sh","cookies":["state"],"access":"key"}],
  "refused":[],"issuers":["application:nodes-control"]}
```

- Two deployed versions of one application that claim the same prefix, during a deployment, give the
  narrower access, and either's `issuer: true` counts.
- `GET /deployments/api/public-claims` answers the same for every environment, but always with
  `access` (`open` or `key`) and `issuers` (`[]` for none).
- qits-public is deployed again when the access of a claim or the issuers change; a table that is all open
  and has no issuer keeps the digest it had before qits-5197.
