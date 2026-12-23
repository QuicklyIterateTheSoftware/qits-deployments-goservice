# Declared public endpoints

A service states what it wants reachable from outside in `.config/qits/endpoints.yml` (a variant:
`endpoints.<variant>.yml`). The deployer reads it at the release tag. It only stores and reports the
endpoints: nothing is exposed because of this file yet. `public.yml`, the path prefixes on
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
- An application that is stopped keeps its endpoints. A retired one has none. A renamed one hands
  them to its successor.
- An endpoint is the same one across versions. Another path, port, project or set of cookies is
  another endpoint.

## What is reported

A refusal never fails a deployment. The reason is on the deployment (`qits deployments list`) and in
`GET /deployments/api/endpoints`, which also lists the files that are invalid or could not be read.
While a file could not be read, the application keeps the endpoints it had. An invalid file declares
none, so its deployment gives them up.
