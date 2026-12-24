# Name sources

A project states in its wrapper which services know the names under its domain. Each of them is a
**name source** and answers the format below. qits-dns reads the sources and serves the names. The
deployer (`GET /deployments/api/names`) is one source; nothing here is special to it. For the project
`public` it is a second one: `GET /deployments/api/public-names` answers one public name for each
project with a served endpoint, a CNAME to where the ingress is ([endpoints.md](endpoints.md)).

## Request

    GET <path>?project=<slug>

- `<path>` is the source's own path, as the wrapper states it.
- `project` is the project's slug. A source answers for that project only. The parameter has this name
  in every source; a query that is already in the path stays.
- No credential is needed. The names and addresses go into the public zone anyway. A source is
  reachable on the private network only.

## A list: 200

```json
{
  "project": "acme",
  "names": [
    { "name": "@", "exposure": "private", "target": { "service": "dev-acme-landing" } },
    { "name": "api.dev", "exposure": "private", "target": { "service": "dev-acme-api" } },
    { "name": "node1", "exposure": "private", "target": { "addresses": ["100.96.0.4", "fd00::4"] } },
    { "name": "www", "exposure": "public", "target": { "cname": "node.example.org" } }
  ]
}
```

- `project` repeats the slug that was asked for.
- `names` is always the **whole** list. A name that is missing is removed, and `[]` says that the
  project has no names here, so all of this source's names are removed.
- `name` is relative to the project's domain, in lower case, without a trailing dot. It may have
  several labels. `@` is the project's own domain. Each name is listed once.
- `exposure` is `public` or `private`.
- `target` has exactly one member:

| Member | The name answers |
|---|---|
| `addresses` | these IPv4 and IPv6 addresses, at least one |
| `service` | the current address of a deployed service, given by its name on the private network. The reader looks it up |
| `cname` | whatever another name answers. A full name without a trailing dot; it may lie outside the project |

Members that a reader does not know are ignored, but a target without exactly one known member makes
the whole answer invalid.

## No list: every other answer

```json
{ "code": "unavailable", "message": "the database cannot be read" }
```

| Status | `code` | Meaning |
|---|---|---|
| 400 | `invalid-request` | `project` is missing, repeated or no slug |
| 404 | `unknown-project` | there is no such project |
| 503 | `unavailable` | the source cannot give the whole list now |

None of them says anything about the names, so the reader keeps the last list it has. The same holds for
an answer that is cut short, is not this format, names another project, or is a 404 without the code
`unknown-project` (a source that does not have this path yet).

A source that cannot determine every name answers `unavailable`. It never answers a shorter list.

## When a list changed

A source publishes an event when its list changes, and the reader then reads again. The reader also
reads every few minutes, which covers a change without an event.
