<p align="center">
  <img alt="Snodra Server mascot" src="docs/assets/brand/svg/snodra-server.svg" width="160">
</p>

<h1 align="center">Snodra Server</h1>

<p align="center">
  The router of the Snodra suite: commands and queries reach the live handler that owns them, in any language, without a broker in the path.
</p>

<p align="center">
  <a href="https://github.com/snodra/snodra-server/actions/workflows/ci.yml"><img alt="ci" src="https://github.com/snodra/snodra-server/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://github.com/snodra/snodra-server/releases"><img alt="release" src="https://img.shields.io/github/v/release/snodra/snodra-server"></a>
  <a href="https://hub.docker.com/r/snodra/snodra-server"><img alt="docker" src="https://img.shields.io/docker/v/snodra/snodra-server?label=docker"></a>
  <img alt="Rust" src="https://img.shields.io/badge/Rust-1.99.1-000000?logo=rust&logoColor=white">
  <img alt="tonic" src="https://img.shields.io/badge/tonic-gRPC-244c5a">
  <a href="https://snodra.damoreira.com/docs/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

A single stateless gRPC process. Services register the command and query types they handle and open a
long-lived stream; a sender asks the server for a type and gets answered by whichever instance is live.
Nothing is stored and nothing is queued: Kafka carries the events, the services' own databases carry the
state, and the server only routes.

- **Commands and queries** routed by type, with consistent-hash or round-robin across instances.
- **Deadlines, retries and flow control** enforced at the router, not in every client.
- **Multi-server** without server-to-server traffic: every instance is independent.
- **Authentication** by static token, an OAuth2/OIDC JWT or mTLS, with per-service ACLs.
- **Dashboard**: live topology, types, the schema catalogue (usage per contract, a comparison of the live versions of a type, and the recent registrations refused for a schema conflict), processors and streams, served from the same binary; with the `snodra-catalog` add-on the Catalogue page also shows each contract's lifecycle and last compatibility check, the recorded history, the audit, and (with a write credential) the policy, lifecycle and accept actions, plus the event browser's Events page, which appears only when the separate `snodra/snodra-event-browser` service is registered.
- **Schema catalogue**: on by default, the hub keeps the contracts the connected services declare and routes a request to the instances that serve the version it names. `SNODRA_SERVER_CATALOG=off` removes it: contracts are ignored, routing goes by type name alone, and the catalogue views are empty. Tooling reads it over the gRPC `Catalog` service: `List` (each contract's shared, subscription and override flags and its schema hashes; with `include_events`, the event contracts too), `Get`, `GetEvent` (one event contract), and `Watch`, a stream of the live catalogue and then every change to it ([Schema catalogue](https://snodra.damoreira.com/docs/server/catalog/#grpc)). The topology names each type's live contract versions. Each live contract counts the requests the hub routed to it and when the last one was, in the catalogue views and in `snodra_server_catalog_requests_total` ([Usage](https://snodra.damoreira.com/docs/server/catalog/#usage)). With it on the hub refuses a `Register` that carries no contracts. Every official library declares them (Kotlin from 0.8.0, Rust and Python from 0.10.0, Go from 0.9.0, TypeScript from 0.1.1; use the latest release of each), as do the event browser from 0.3.4 and the conformance runner from v0.5.0; a service on an earlier release needs `SNODRA_SERVER_CATALOG=off` until it is upgraded, which is not safe during a rolling upgrade that mixes hubs with it on and off. Services in different languages that serve one type must declare the same checked-in schema for it, because the generators differ ([Message contracts](https://snodra.damoreira.com/docs/library-authors/contracts/#services-in-different-languages)). With the [`snodra-catalog`](https://github.com/snodra/snodra-catalog) add-on connected, the hub checks every new contract against the recorded history before it registers it, records what it accepted, refuses retired contracts and sends instances a `Notice` about deprecated or incompatible ones; without the add-on, registrations are accepted unchecked (`SNODRA_SERVER_CATALOG_ADDON=required` refuses them instead) ([The snodra-catalog add-on](https://snodra.damoreira.com/docs/server/catalog/#the-snodra-catalog-add-on)); a lifecycle change reaches `Watch` as `CHANGED`. Install and operate it from [snodra-catalog](https://snodra.damoreira.com/docs/tools/catalog/).
- **One protocol, five clients**: the Kotlin, Rust, Go, Python and TypeScript libraries speak `snodra.hub.v1`.

## Run it

```sh
docker run --rm -p 7000:7000 -p 7001:7001 snodra/snodra-server:0.15.0
```

gRPC is on `7000`, the dashboard on <http://localhost:7001>. With no configuration it accepts anonymous
clients, which is the quickest way to try it; production settings are in the
[server configuration](https://snodra.damoreira.com/docs/server/configuration/server/).

From the repository:

```sh
cargo run                 # gRPC :7000, dashboard :7001
cargo test                # unit and in-process integration tests
```

## Configuration

Everything is environment or flags, prefixed `SNODRA_SERVER_` — listen address, TLS, token file, JWT
issuer, ACL file, dashboard write access, OTLP, and `SNODRA_SERVER_CATALOG` (`on`, the default, or `off`).
The full table is in the
[configuration reference](https://snodra.damoreira.com/docs/server/configuration/server/).

## Documentation

Quick start, authentication modes, deployment, the dashboard and the protocol: **<https://snodra.damoreira.com/docs/>**.

`proto/hub.proto` in this repository is the protocol's source of truth; the client libraries vendor it and
check it byte for byte.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow. Design changes that
span repositories open on the server's tracker first.

## Releases

Versions are cut by CI from the commit types; nobody pushes tags. When the checks pass on a push to
`main`, the subjects since the last `v*` tag decide: any `feat` is the next minor, otherwise any `fix` or
`perf` the next patch, and anything else (`docs`, `test`, `chore`, `ci`, `refactor`, `build`, `style`)
releases nothing. CI then commits `release: X.Y.Z` (the version in `Cargo.toml`, `Cargo.lock` and this
README), tags `vX.Y.Z` and publishes the image, the GitHub release and the binaries. Pull before you
push: `main` then carries that commit.

- The macOS archives are best-effort: GitHub's macOS runners are often unavailable, so a macOS build that
  fails, runs past 45 minutes or gets no runner holds nothing back. The image and the GitHub release go out
  with the Linux and Windows archives, the release notes list the platforms attached and the run shows a
  warning. Once macOS runners are free, run the `release` workflow by hand with the tag: it builds only
  the archives the release lacks, attaches them, and pushes the same image again.
- Below 1.0.0 any `type!:` subject and any line starting `BREAKING CHANGE:` in a message count as a
  minor, never a major: 1.0.0 is declared by hand.
- A revert (`Revert "feat: ..."`, `revert:`) is not a release reason: the reverted change stays in the
  last published version until the next `feat`, `fix` or `perf`.
- Only tags shaped `vN.N.N` count; the highest one reachable from `main` is the last release.
- `scripts/next-version.sh` holds the rule; `for t in scripts/*.test.sh; do sh "$t"; done` tests it.

If a release fails half way (the tag exists, some artifacts do not), use **Re-run failed jobs** on that
run: every step is safe to repeat. Or run the `release` workflow by hand with the existing tag. **Re-run
all jobs** on a run that released does nothing, because `main` has moved to its release commit.

## License

[Apache-2.0](LICENSE) © 2026 Guilherme D'Amoreira.
