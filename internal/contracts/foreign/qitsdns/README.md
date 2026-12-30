# qits-dns golden masters (copy)

- Copy of the golden masters of qits-dns-service, release `2026.1230.31455`.
- A copy, because qits-dns-service publishes them for Maven and npm only. With `go` in the `golden-masters` part of its
  `.config/qits/release.yml` this becomes the module `qits.wohlben.eu/qits-dns-golden-masters`, and this directory goes.
- What this service calls: the names of an application that is moved to another node (`dnsPact` in
  `internal/contracts/peer_pacts_test.go`, qits-5939).
- Refresh it by hand when the call changes, from a clone of qits-dns-service:

      rm -rf golden-masters && git -C <clone> archive <version> golden-masters | tar x
