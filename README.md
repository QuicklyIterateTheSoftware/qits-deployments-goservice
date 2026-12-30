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

## Releases that are asked for

A release is stored in `pd_owed_release` before it is accepted, and stays owed until its deployment is on
record, so a restart of this service loses none. That holds for a release off the bus, for one announced at
`POST /deployments/api/events/software-released`, and for `qits deployments start` (qits-5297).

- After a start the releases that wait are deployed at once, the oldest first and before those that arrive
  meanwhile. The next version of this service, and what must be deployed alone, waits until Swarm has its
  verdict on this service's own update (qits-5570).
- This service's own deployment is settled by its next process. When nodes-control keeps the task, since nothing
  changed that it runs, there is no next process, and the running one settles it (qits-5768).
- A deployment that needs something which cannot be reached (the database server, qits-certificates, qits-idp,
  the registry) changes nothing and stays `QUEUED`, with the reason in its `detail`. It is tried again every
  30 s for 10 minutes, counted from this service's start if that is later, and then fails. A refusal fails it
  at once (qits-5570).
- A deployment that a restart interrupted is not repeated while nodes-control does not say what became of it, nor
  when the service turns out to run it (qits-5570).
- An announcement at the door deploys its version whatever is on record for it: also one that failed, or
  one that runs. A caller that may have to send it again gives it an `idempotencyKey`: under the same key
  it is deployed once, also across a restart. The same key for another release is a 400.
- A 503 says that it could not be stored and nothing was started.
- It is dropped only when a newer version was announced or deployed after it.
- A version that is refused gets no deployment, only a request: `UNMET`, settled, with the reason as
  `gateDetail`. The log has the reason too, as a warning. A repository without a `deployments.yml` is refused
  at every release off the bus, so that is no warning (qits-5531).

## What a deployment's end sets off

The event of a verdict (`DeploymentActive`, `DeploymentFailed`, `DeploymentSkipped`) and the cleaning up after a
cutover are rows of `pd_pending_verdict`, written in the transaction of the verdict (qits-5758). So a restart
in between loses neither: the next process does what is left, first thing.

- They are announced in the order of `seq`, under the id and time that are stored. One that is sent a second
  time is therefore the same event to qits-events. One that neither qits-events nor the outbox takes is kept,
  with all later ones, and tried again at every observation and before every deployment.
- The cleaning up is dropped when its deployment is no longer the live one, and waits while a newer one of the
  same application starts.
- The table is empty unless something is wrong: a row that stays is an event that nobody has heard, or with
  `event_name` NULL, cleaning up that is still to be done.

## Manual deployment

A release request can hold its deployment (`qits release-request hold-deploy`). Agents, the desk or
people then choose when the release deploys, to coordinate it with other work:
`qits deployments requests approve`, or `decline`. It is not a review; that happens on the release
request.

The git host deletes the tag of a release that is older than a day and not among the newest few, never its
commit. So a request keeps the commit of its release (`pd_deployment_request.commit_sha`), and a held one is
deployed from there with its own settings (qits-5523). When neither the tag nor the commit can be found, the
approval is refused with a 409 and the request stays held: release the application again. A 502 says that the
git host did not answer. The door for announcements refuses a version without a tag too. A release that has a
tag, but never had a `deployments.yml`, deploys with the defaults there, unless the service had one before.

`GET /deployments/api/deployment-requests?held=true` lists what is held now, over all projects. A release that a
newer one took the place of is not in it (qits-5515).

### The live stream

`GET /deployments/api/live?project=<slug>` (qits-5603, `internal/feed`) tells an open page which applications of
a project have a changed deployment or deployment request, a hold or a decline among them. It says no more: the
page reads the lists again. Nothing that writes has to tell it. While a stream is open, a look every two seconds
compares the rows that are recent (48 h) or not over, so it also tells what the other process writes during a
deployment. It is for open pages; what a part or a person acts on later stays an event.

### Starting by itself

A held deployment can wait for one thing and then start by itself (qits-5209):

```bash
qits deployments requests auto-resolve --request <id> --when-request qits-ci-rr-141       # is FINALIZED
qits deployments requests auto-resolve --request <id> --when-toggle new-ui --value on     # has this value; true and false work too
qits deployments requests auto-resolve off --request <id>
```

- It blocks nothing: `approve` and `decline` work as before. Setting it again replaces it.
- The release request can be of any project; `releaseRequestProjectSlug` of the answer names it.
- A release request that was replaced is followed to its successor. One that was withdrawn, or a toggle
  that is gone, can never be met: the deployment stays held, and an issue says why.
- A toggle is read as "everybody else". USER rules do not apply, STATIC and TIME rules do.
- Deployments that would wait for each other are refused with a 409 that says how.
- Nothing is polled. The durable listener `pd-auto-resolve` hears `ReleaseRequestStateChanged` and
  `ToggleChanged`, and what the event names is then read from its owner. Every criterion is read once at
  the start of the service, and again with growing pauses after a read that failed. `pd-auto-resolve` is one
  of the six durable listeners: five in `internal/bus`, and the one of the public certificate. Its name is
  stored; never change it.
- qits-toggles is found at `QITS_DEPLOYMENTS_TOGGLES_URL`, or without it at `https://toggles.qits.<QITS_DOMAIN>`.
- `GET /deployments/api/claims/toggles` lists the toggles that are waited for, so that none of them is
  retired.
- The check for deployments that wait for each other relies on a single instance of this service
  (`update_order: stop-first`).

**Rolling this service back** to a version that does not know this: look at the held deployments that wait
first. They stay held and no longer start by themselves. Their issues are filed again within minutes, and
starting them by hand works. What they wait for is kept: once this version or a newer one runs again, it is
read again, and what was met meanwhile starts.

## Bad versions

Swarm rolls a new version back by itself when it does not become healthy, or when it ends within 30 seconds
after it did (60 for qits-dns). A version that crashes later is started again by Swarm and stays
(qits-5570). When that happens in the first 5 minutes after the deployment became ACTIVE, this service logs
one error, `<application> crashed soon after its deployment and was not rolled back`, with the version, the exit
code and Swarm's reason. The error becomes an issue (`qits observe issues list`), and the deployment has the
same in its detail. Going back is up to a person: `qits deployments rollback`. A task that ended because the
service was restarted, scaled or deployed again, or because its node went away, is not a crash.

## Many deployments in a row

One deployment starts at a time, in the order they were queued. The next one starts as soon as the new version
of the last one is healthy, while Swarm still watches that one for its 30 seconds (qits-5570). Until nodes-control
has its verdict the watched one is `STARTING`; then it is `ACTIVE`, which is when `DeploymentActive` is sent, or
`ROLLED_BACK`. So up to three deployments are `STARTING` at once: two watched ones and the one that starts.
One that waits for another is still `QUEUED`.

The next one waits for the verdict on the last one when that one

- is needed by others while they start: it is the public ingress or the resolver, publishes a port, is the
  database server, or serves the host of the registry, qits-idp, the git host, qits-projects or
  qits-certificates;
- takes, changes or gives up a host, is renamed, or is deployed for the first time;
- is the same application;
- has public endpoints or ports, and the next one has some too.

This service, the resolver, the service with the public name, and what others need and is `stop-first` start
only when nothing is watched. So does an alignment of the resolver. When this service restarts in the middle,
the new process settles what was watched before it deploys anything.

## nodes-control writes the services

This service has no access to Docker (qits-5768). nodes-control creates, changes and removes every service, and says
what runs. This service decides what runs, sends nodes-control the complete definition, and waits for its result.

- **What runs** it reads from `GET /nodes/api/swarms` and `GET /nodes/api/services`. "Not known" is never "none": while
  nodes-control does not answer, or the manager of the swarm has said nothing for a minute, nothing is concluded,
  changed or removed. It is asked again, and a WARN says it when that lasts.
  A failure is remembered for 3 s, and all who ask at the same moment share one question.
- **Several swarms** (qits-5935). `pd_service_home` has the swarm of each service; empty is the platform's own, which
  this service finds out itself. When another one says nothing for a minute, only the services at home there are
  unknown: their deployments wait, they are never taken for removed, and a WARN names the swarm once. All others are
  deployed as ever. What needs every service of the platform waits too: a rename of an environment, and the retirement
  of one that may have a service there.
- **A service in another swarm** (qits-5936) gets the network that its node shares (`qits nodes shares list`), in place
  of the platform's own, and that network has to be there already. Its DNS servers are the first address of the shared
  `qits-private`, where the platform's DNS answers, then those of the machine there. Without such a share or without a
  certificate the deployment fails, says what is missing, and changes nothing. While nodes-control does not say what is
  shared, it waits. A new address of qits-dns moves only services in the platform's own swarm.
- **When it says nothing of one service,** the homes list, a retirement, the DNS check and the open ports go on. That
  service is named, and never taken for removed: what may concern it waits, such as its own retirement.
- **The image** is asked for at the registry before anything is changed. When the registry does not answer, the
  deployment waits. One of a service that the registry itself needs goes on.
- **Networks** are part of a definition. nodes-control creates a missing one and removes it when nobody uses it. A new
  environment has none before its first deployment.
- **Values of secrets** come back from nobody. The settings preview says only whether they change.
- **A resolver that failed** is put back to its last ACTIVE deployment, once for each failed release (qits-5956). One
  that runs or is on its way is left alone. While nodes-control does not say what the resolver has, nothing is sent, and
  the row stays `STARTING`. The whole rule is at `StandingOf` (`internal/swarm/driver.go`). nodes-control takes a
  deployment again by its own name only while that is the last healthy one. Else it is requested as
  `<deployment>~<failed deployment>`, and its labels stay the same.
- **A failed deployment** has up to three failed tasks in its detail, each with the last 6 KiB of its log. More say
  `qits swarm services show --service <name>` and `qits swarm containers logs`.

A service that was made by hand is not known to nodes-control. It runs on, a WARN names it, and until it is moved it is
refused a deployment, a restart, a scale and a removal. The others are deployed as ever. Two calls look and one moves:

```bash
qits deployments homes list
qits deployments homes compare --application qits-stt-goservice --environment dev              # changes nothing
qits deployments homes move --application qits-stt-goservice --environment dev --to nodes
```

- `NODE` is the node in whose swarm a service runs.
- The home `nodes` is the only one. `docker` in the list says that nodes-control does not have the service, and a move
  there is refused. `pd_service_home` keeps the id of each service at nodes-control.
- A move first asks nodes-control what it would change. It does not begin when a task would be
  replaced, when something would fail, or when that is not known: the answer is a 409 with the comparison. It is
  compared once more right before the takeover, and `homes list` has the `problem` if it then stops.
- nodes-control takes the service over with its task, and then gets its complete definition, as the live
  deployment made it. Without a definition it could not put the service back when it disappears.
- The id at nodes-control is stored before nodes-control is asked. During a move
  (`taking-over`, `handing-back`, `removing`) the deployments of the service wait. This service
  goes on with the move after a restart and with every observation. A takeover that fails is handed back; the
  next one has a new id.
- While nodes-control does not answer, a deployment stays `QUEUED` with `[waiting for nodes-control …]`, without a
  time limit. Other services are deployed meanwhile, nodes-control itself too.
- A deployment of nodes-control, the service `<environment>-nodes-control`, is refused before anything is changed when
  it would serve another host than `nodes.<QITS_DOMAIN>`, where this service calls it (qits-5916). The usual cause is
  that the `project.yml` of its project does not say `supports_environments: false`. A project event changes no
  running service, but the names that this service lists: while they would take that host from nodes-control, the list
  is answered with `unavailable`, and qits-dns keeps the one before. With `QITS_DEPLOYMENTS_NODES_URL` nothing is checked.
- Before a definition is sent, also a second time, this service reads `results?deployment=<id>` (qits-5908). When
  nodes-control has a request of the deployment, nothing is sent: a decided result is the verdict, and a pending one
  is waited for. The newest result with the operation `deploy` counts. When the read is not answered, the deployment
  waits, however old it is.
- The deploy worker does not wait with them. The first call without an answer has 15 seconds of patience, and until
  nodes-control answers again nothing else has any. Every 10 seconds, beside the worker, this service asks whether
  what waits can go on: nodes-control answers, a manager of the swarm calls it, and no other request for the
  service is under way.
- A deployment that has waited for more than 15 minutes, or a move that has not ended after 15, is told of once: a
  WARN in the log, and an issue in the project of the application, as a held deployment has one. It names
  the service, since when, and what to do, and is resolved when the wait is over. `pd_nodes_wait` keeps
  this, so a restart neither counts anew nor tells twice.
- A service that ended at nodes-control, or that neither of the two has any more, gets a new id with its next
  deployment, which waits until the old one has ended. One that still runs under its id keeps it, as after
  nodes-control lost its database: the next deployment tells nodes-control its definition again.
- A rename makes a service with the new name, and the old one is removed. When both cannot run at once, the new one is
  made only after nodes-control has confirmed that the old one is gone.
- Such a rename is on record (`pd_rename_swap`, qits-5967) from before the old service is stopped until the deployment is
  settled: which deployment to put back, its id at nodes-control, and, once the new one has failed, the reason. After a
  restart the record says how to go on. Without a failure, the new service is waited for or made; with one, it is never
  made again, and the old one is put back once. Its new id says whether that was done already. While nodes-control does
  not say what runs, nothing is sent, and the deployment stays `STARTING` or `QUEUED`. So it does while the node has no
  room for the old service. A release of the old application waits until the rename is settled. After 15 minutes somebody
  is told: a newer release of the new application goes on with the rename, and `qits deployments retire` gives the old
  one up.

### A service moves to another node

`POST /deployments/api/applications/{id}/move` with `{"node": "workstation"}` moves a service to the swarm of another
node, without a break (qits-5939). With `"check": true` it only says whether that could be done, or the first reason
against it. `GET /deployments/api/moves` has the last 100 moves. The design is on the epic qits-5145, page *Moving a service*.

| Step | What happens | On to the next |
| --- | --- | --- |
| `checking` | every check once more, where no deployment runs | nothing speaks against it |
| `starting` | the settings are compared once more, then the new copy starts; its name waits (label `…name-waits`) | nodes-control says healthy |
| `testing` | this service asks it by its name, with TLS, at its new address | an answer below 500, within a minute |
| `switching` | the label goes, so qits-dns leads to the new copy | every view has the new address, within 3 minutes |
| `draining` | both run, since the old address may still be cached | 75 s, then the new copy and the name once more |
| `ending` | the new home is stored, then the old copy ends | the old copy is gone |
| `done` | `result` is `moved` or `failed`, with the `reason` | |

- **The way back.** The old copy runs untouched until `ending`. When a step fails after the name went over, the name goes
  back first (`switching-back`, `draining-back`), then the new copy is removed (`removing`). After `ending` there is no way
  back: move it to the first node again.
- **Without an answer** of nodes-control or qits-dns a move waits (`waiting` has since when). Before `switching` it gives up
  after 10 minutes. Later it waits as long as it takes, and one WARN says so.
- **A new node that falls asleep** after `testing` has 10 minutes too, enough for a restart with an update. Then the move
  goes to `removing`, if the old copy is known to run; else it waits. The node cannot be told that the name waits again,
  but nodes-control takes the removal of its copy at once and keeps it. From then on that copy is `ending`, so qits-dns
  does not lead to it any more, and the node removes it when it is back. The move ends once the name leads to the old copy.
  A node that is back in time goes on, and `draining` begins anew.
- **A restart** goes on with the step in `pd_move`. Every request has its own word there, since nodes-control decides
  each word once.
- **Meanwhile** a deployment of this service waits as `QUEUED`, and its other actions are refused. All other services are
  deployed as always. One service moves at a time. New settings end the move: they would go live with it.
- **These stay where they are:** what has data, a path or a port of its machine, what may run only once
  (`update_order: stop-first`), what serves no TLS by a name, and what the platform needs to repair itself.
- A service that is renamed later starts in the platform's own swarm again.

### On a new platform

The bootstrap starts some services by hand, as `qits_<environment>-<application>`, then nodes-control and an agent, and
only then this service deploys (qits-5767). It needs no Docker socket at any moment. Without nodes-control it starts,
creates the environment, and keeps settings, and that is all it can do. A first deployment

1. stores a new id of the service;
2. when there is a hand-started copy, asks nodes-control whether it would take the service once the copy is gone
   (`POST /nodes/api/services/comparison?replaces=qits_<name>`), and gets a new token of qits-idp;
3. has nodes-control take over the copy and remove it, and waits until it is gone;
4. waits until no task of either name runs any more on this machine, so that a private volume never has two writers
   and the memory of the copy does not count any more;
5. requests the service.

It goes on where it was after a restart, and while nodes-control is away it waits. When nodes-control would refuse the
service, or the copy cannot be taken over, the copy stays as it is, and the deployment fails with the reason. A
hand-started copy never counts as a deployment, also when its image is of the same version.

The question before the removal finds that there is no room (`no-space`, `no-memory-limit`), that another service there
has the name, that the request is invalid or too large, and what lets the definition fail, such as a network that
is missing. A nodes-control that is older than nodes-75 does not say whether there is room, and the copy goes without
that. It never goes without a comparison: when the agent is too old to make one, the deployment fails, and when there is
no answer, or one that says why there is no comparison, it waits for up to 15 minutes and then fails with the reason.
That limit is only for these two. While the agent of the manager's node is away (`node-away`), or nodes-control itself, the
deployment waits without end, and goes on by itself when the agent is back. After 15 minutes it is told of: a WARN and an
issue, as above.
The question does not find what changes after it: somebody else takes the room or the name, or nodes-control does not
answer any more. When there is no room only after the copy went, the deployment waits for it. A service that
runs under its own name already is not replaced in this way.

The copy may be what a retry needs. What was read of the release is stored with every deployment ("The definition of a
deployment"), and a retry asks the git host for nothing, also after a restart. The prepared request
is kept in memory, since it has secrets. It is sent again without qits-idp, for as long as this process runs and its
token is valid. After a restart a retry needs Postgres, nodes-control, qits-idp, and qits-certificates when the service has
a certificate. So when this process ends between the removal of the copy of qits-idp or qits-certificates and the
request, nobody can go on by itself. **Then start the copy again by hand**, as the bootstrap did: the same
`qits_<environment>-<application>` with the same label `qits.platform.deployments.application=<environment>:<application>` and
the same volumes, and without `qits.nodes.id`. First look that no service `<environment>-<application>` is there, since
the two must not run together. The waiting deployment, or the next one, then replaces the copy as before.

What the bootstrap has to do, in this order:

1. **Every service that it starts by hand gets the service label**
   `qits.platform.deployments.application=<environment>:<application>`, such as `dev:qits-idp-service`, with the name of the
   environment and not its id, which does not exist yet. The value has to be on one service only. The label
   `qits.platform.deployments.deployment` stays away: it says that a deployment made the service.
2. **The hand-started copy of this service gets `QITS_ENVIRONMENT=<environment>`**, so that it knows its own service, and its
   sign-in at qits-idp. It gets no Docker socket and no group of Docker. `QITS_DEPLOYMENTS_NEW_SERVICE_HOME` and
   `QITS_PLATFORM_DEPLOYMENTS_REGISTRY_AUTH` mean nothing any more. They are ignored, also as stored settings.
3. When nodes-control answers and its agent is the manager of the swarm, **nodes-control, Postgres and this service move**,
   one after the other. They keep their service and its name, and only get labels:
   `PUT /deployments/api/applications/<application>/home?environment=<environment>` with `{"home":"nodes"}`, for `nodes-control`,
   `qits-oci-postgresql-private` and `qits-deployments-goservice`. The role `qits:system` may do it. The answer is a 202 before
   anything is done. `GET /deployments/api/service-homes` says how far it is: go on when the service is `nodes`; when it
   is `docker` with a `problem`, that is why it was not moved. The same call again is right at any time. Before its first
   deployment this service knows the application only from the running service and its label. So a 404 says that no
   such service runs, and a 502 that it is not known what runs: then ask again. No other call takes such an application by
   its name.
   Without the move the first deployment of Postgres or of nodes-control fails if there is only its copy, since
   it cannot be replaced without itself.
4. Then the first deployments, as before: nodes-control first, the others after it.
5. In a second run, no service with the label `qits.nodes.id` may be in the stack: `docker stack deploy` would write
   over the labels of nodes-control.
6. When the platform is set up again with its volumes, nodes-control still has the services of before. Every entry
   whose id is not the label `qits.nodes.id` of a service in the swarm is removed there (`DELETE /nodes/api/services/<id>`),
   also when the swarm has a service of that name, such as nodes-control started by hand again. Otherwise the name stays
   taken, and the move or the first deployment fails. It is done before the agent joins, and none may be `ending`
   before step 3. The homes stored here need no change: a move or a deployment gives the service a new id.

At the end every service in `GET /deployments/api/service-homes` has the home `nodes`.

### By hand

When nodes-control is broken and a service has to go back now, on its machine:

```bash
docker service update --image <old image> <name>
```

Not `docker service rollback`: right after a takeover the version before has the same image, so the rollback
changes no image. What is changed by hand stays until the next deployment. So deploy the old version once
nodes-control works again.

**The label `qits.nodes.id` was removed by hand.** nodes-control then does not write the service, and its deployments
fail and say so. Somebody took the label off on purpose or by mistake, so this service never takes it over by itself.
When it was a mistake, this one call takes it over again, also when `homes list` says `nodes`:

```bash
qits deployments homes move --application <application> --environment <environment> --to nodes
```

**nodes-control has lost its database.** The services run on with their labels. Deploy each one again
(`qits deployments redeploy`): it is requested under the id that it has.

**nodes-control itself is down.** Then nothing can be deployed, nodes-control neither. Start its last good image with the
command above.

### Settings

| Variable | Without it |
| --- | --- |
| `QITS_DEPLOYMENTS_NODES_URL` | `https://nodes.<QITS_DOMAIN>`, dialled at `<environment>-nodes-control:443` first |
| `QITS_DEPLOYMENTS_NODES_SWARM` | the only swarm that nodes-control has; of several the one with services of this deployer |
| `QITS_DEPLOYMENTS_DNS_URL` | `https://dns.qits.<QITS_DOMAIN>/dns/api`, asked during a move which address a name has |
| `QITS_ENVIRONMENT`, `QITS_APPLICATION` | this service does not know which one is its own, and deploys nothing; the application is `qits-deployments-goservice` |

## The definition of a deployment

A deployment goes on with what it began with, and an update takes no data away without words (qits-5906).

- **It is read once.** What the `deployments.yml` said is stored with the row of the deployment (`pd_prepared_spec`,
  no secret). Every later try uses that, also after a restart: a tag can be gone by then, a repository can have
  another name, and a git host that starts may not know it yet. Only a deployment that a version before this one
  queued is read again, at its commit.
- **No file is not the defaults for a service that had one.** When the file is missing or empty, and what was
  deployed last of the application or its repository had one, nothing is deployed, and the reason says so. This holds
  for a release by hand, an approval and a deployment that is tried again. A repository that never had the file
  still deploys with the defaults by hand, and is refused off the bus.
- **An update that would drop a volume or a bind of the running service is refused**, before anything is changed.
  A mount counts as dropped too when another volume or directory would take its path. nodes-control drops it with
  the update. When it is meant, the
  release says so with the paths in the container:

```yaml
retired-mounts: /data, /old/socket
```

  The volume itself stays on the machine. Take the line out again in the release after: as long as it is there,
  nothing protects these paths. A deployer from before this refuses a file with the line.
- A rollback to a version from before a mount is refused in the same way, since that version cannot say it. Release
  a new version with the line instead.
- Not refused: retiring and decommissioning, which are no updates, what a failed deployment puts back, and
  read-only mounts of a service that was started by hand, at its first deployment. A rename makes another service,
  which takes over the volumes of the old one as before.

## Retired settings

When a release stops reading a setting, it says so in `.config/qits/deployments.yml`, and the stored value
goes away by itself (qits-5378):

```yaml
retired-settings: SHOP_OLD_URL, SHOP_OLD_TOKEN
```

- A deployment of such a release starts without the stored values, and the settings preview lists them as
  removed. The values stay stored, so a rollback to a version that reads them still gets them.
- Once a deployment is ACTIVE, the values that no version needs any more are deleted: this version retires the
  setting, so does the version that served before it, and so does every other version that served in the last
  24 hours. So the first release that retires a setting deletes nothing. Leave the line in for the next ones.
- A setting that was set again after the retirement began is kept: the version that was live when it was set
  already retires it. The log names it at every deployment; delete it by hand if nobody needs it. One that the
  live release does not name any more is kept too.
- The file of an earlier version is read at the commit it was deployed from, since the git host deletes the
  tag of a release after a day. When it cannot be read, nothing is deleted and the log has a warning. The next
  deployment of the application tries again. None of this fails a deployment.
- The log and the detail of the deployment name what was deleted, never a value.
- A key is refused that the deployer owns, that is listed twice, or that `image_defaults` or `inherit_settings`
  of the same file names too.
- A variant is an application of its own with settings of its own. Its file, `deployments.<variant>.yml`,
  retires those; the line of the main file does not reach them.
- A deployer from before this refuses the whole file, as it does with every key it does not know. So after a
  rollback of the deployer, releases that have the line cannot be deployed.

## Retired applications

`qits deployments retire` stops an application; its repository stays and goes on releasing. A release
that the platform opened by itself, such as a dependency bump or a new memory limit, does not deploy a
retired application again. The deployment list shows it as `DECOMMISSIONED`, with the reason, and
`DeploymentSkipped` announces it. A release that somebody asked for, also one that has a bump in it,
deploys the application again and ends the retirement. qits-release says which it is (`automatic` of
the release request): while it does not answer or does not say, the release waits; if it does not know
the request, the deployment is held for a person, as in "Manual deployment".

Its databases go too (qits-5690). `retire` gives each one a date 7 days ahead and names both in its answer;
the hourly sweep after that date drops the database and its role. An application that only `decommission`
settled gets the date from the next sweep. Volumes stay.

- `qits deployments retire … --keep-database` holds the databases of that application, with the retirement or
  later, until `--no-keep-database`, which gives a new date 7 days ahead. Without either, a hold and a date
  stay as they are. The newest request counts.
- A deployment ends a date when it begins. It ends a hold only once it is ACTIVE: a release that fails, or that is
  skipped because the application is retired, ends no hold.
- The sweep claims a database before it deletes it (reason `dropping`). A `--keep-database` that comes after
  that is refused with a 409, and so is the approval of a held release: approve it again when the drop is over.
  An approval that comes before the claim keeps the database. When a drop failed and nobody can say whether it
  ran, the row stays `dropping` until the next hourly sweep finishes it.
- A database that several applications claim goes with the last of them.
- A hold is a row of `pd_resource_drop` with the reason `held` and the drop date 9999-12-31.
- **Rolling this service back** to a version that does not know holds: it drops no held database at once, but
  it forgets a hold at the next release of the application, also a failed or skipped one, and gives a new date
  7 days ahead. So before such a rollback name the held databases in `QITS_DEPLOYMENTS_DATABASE_DROP_HOLD`. They
  are in `SELECT r.database_name FROM pd_resource_drop x JOIN pd_resource r ON r.id = x.resource_id WHERE x.reason = 'held'`.
  Once this version or a newer one runs again, hold each one again with `--keep-database`.
- `QITS_DEPLOYMENTS_DATABASE_DROP_HOLD` names databases that are never dropped, whoever retires what. It needs
  a deployment of this service.

## Databases of applications

This service creates and drops the databases of applications with SQL over connections of its own (qits-5766),
as the superuser of `<environment>-qits-oci-postgresql-private`. It does not need nodes-control for it.

- Each job has its own connection and ends after 2 minutes at the latest. Each statement is sent alone, as
  `CREATE DATABASE` and `DROP DATABASE` refuse a transaction.
- A password is in no statement, log or error: a role gets the SCRAM verifier of its password.
- No connection, SQLSTATE `08…`, `57P01` to `57P03`, `53300` and a timeout mean that the server is not reached:
  the deployment waits. Every other answer of Postgres fails it, with the words of Postgres in its detail.
- A drop never forces: Postgres refuses it while somebody is connected, and the next hourly sweep tries again.
  When nobody can say how a drop ended, the row stays `dropping`, as above. After the first time that a server
  is not reached, a sweep asks it nothing more.
- A database with another owner is given to its role. The log names the owner before.

**The start checks the sign-in.** A version that cannot sign in as the admin ends with
`cannot sign in to the database server as its admin`, before it changes or deploys anything, and Swarm rolls it
back: it could deploy no application with a database, so not its own repair either. This holds at every start, so
when the password of `postgres` is changed, set the new one here at the same time. If this service does not start
because of that, set it on the machine:
`docker service update --env-add QITS_PLATFORM_DEPLOYMENTS_POSTGRES_ADMIN_PASSWORD=<password> dev-qits-deployments-goservice`,
and store it as its setting too. Without an admin password nothing is checked, and no database is created or dropped.

## The project in a service's credential

The deployer states at qits-idp which project each service belongs to (qits-5401), so the service's
own bearer has the claim `service_project`, by which others may decide. It does so before a new
process starts, and with each observation for every service that names another project or none. It
stops no deployment: what could not be written is tried again. Only a credential that still names
another project does, as the new process would act as one of that.

The project that a release or an event names is not believed: every service can send both. It is stated
only when qits-projects knows the project and the git host has the repository in it. For the same reason
the settings of qits-idp that say who may state it, or manage service clients, are refused as settings
here, and a stored one is ignored.

## Public endpoints

The paths and ports a release declares are public with its deployment, without another answer:
[docs/endpoints.md](docs/endpoints.md). `qits deployments public-edge show` says which paths the
public ingress really serves.
