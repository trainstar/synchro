<p align="center">
  <img src="docs/public/logo.svg" alt="Synchro" width="320">
</p>

# Synchro

[![Release](https://img.shields.io/github/v/release/trainstar/synchro)](https://github.com/trainstar/synchro/releases/latest)
[![CI](https://github.com/trainstar/synchro/actions/workflows/ci.yml/badge.svg?branch=master&event=push)](https://github.com/trainstar/synchro/actions/workflows/ci.yml?query=branch%3Amaster)

**Offline-first SQLite for apps backed by PostgreSQL.** Write to a local table in Swift, Kotlin, or React Native. When the device reconnects, Synchro pushes the edit to PostgreSQL and brings other devices up to date.

[Quickstart](https://trainstar.github.io/synchro/getting-started/quickstart/) · [Why Synchro](https://trainstar.github.io/synchro/architecture/why-synchro/) · [Benchmarks](https://trainstar.github.io/synchro/verification/benchmarks/)

- **One database to operate.** The `synchro_pg` extension keeps sync state alongside your tables. Run a stateless Go HTTP adapter in front. Self-host under the [MIT license](LICENSE) with no vendor account, per-user fees, synced-row tiers, or second sync database.
- **No custom write API for synced CRUD.** Configure table membership and PostgreSQL row-level security (RLS). The extension applies writes in ACID transactions, deduplicates retries, detects stale versions with compare-and-swap, and prevents stale edits from reviving deleted rows. Group related changes in an [atomic write transaction](https://trainstar.github.io/synchro/clients/application-sql/#atomic-write-transactions) to commit them together.
- **Local reads and writes work offline.** The native SDKs commit each edit and its queued mutation together in SQLite. React Native uses those same engines.

## Get started

With Git and Docker Compose, run the two-client Notes demo from the repository root.

```sh
docker compose up -d --build
docker compose --profile demo run --rm demo
```

Watch one client go offline while the other edits the same note. Both finish with the online edit. Run `docker compose down -v` to remove the demo stack **and its disposable database volume**.

To try your own app, follow the [first-sync tutorial](https://trainstar.github.io/synchro/getting-started/quickstart/). [Set up PostgreSQL and the adapter](https://trainstar.github.io/synchro/getting-started/server-setup/), [install a client](https://trainstar.github.io/synchro/clients/consumption/), and [connect your authentication system](https://trainstar.github.io/synchro/architecture/auth-integration/). These guides cover Synchro `0.4.0-rc.5`. Use the matching local builds until publication. Older packages can differ.

## How it compares

In three alternating pairs on one machine, the Synchro adapter used **17.86 MiB** at 50,000 rows. PowerSync 1.32.4 used **369 MiB** (20.7× as much). Including PostgreSQL, sampled peak memory through that test was 253.72 vs 501.50 MiB (about 2×). The benchmark needed 0 lines of custom write API code for Synchro and 175 for PowerSync.

| Median time | Synchro | PowerSync 1.32.4 |
| --- | ---: | ---: |
| First 1,000 rows, end to end | 63.70 ms | 92.89 ms |
| One live change to SQLite, p50 | 39.47 ms | 10.14 ms |
| Service probe passes after restart | 194.81 ms | 1,666.13 ms |
| SQLite catches up after restart | 212.26 ms | 39,706.76 ms |

Synchro finished the small initial sync 1.46× faster and converged 187× faster after service restart. PowerSync delivered live changes sooner, handled larger initial loads and batched writes faster, and sent fewer bytes per row. See the [full results and measurement limits](https://trainstar.github.io/synchro/verification/benchmarks/) before sizing a deployment.

## Supported environments

You need PostgreSQL with permission to install and preload the extension. It builds for versions 16 through 18. The release support matrix is narrower. There is no browser or WebAssembly client.

| Component | Supported environment |
| --- | --- |
| PostgreSQL extension and Go tools | PostgreSQL 18, Ubuntu 24.04, Linux x64 |
| Swift client | iOS 17 and current stable iOS, Swift 6 toolchain |
| Kotlin client | Android API 24 and current stable Android |
| React Native bridge | React Native 0.82.1 and 0.88.x, current stable iOS and Android |

macOS hosts Apple development and validation. It is not a supported PostgreSQL deployment target.
See the [support policy](https://trainstar.github.io/synchro/reference/support-policy/) for dependency constraints and support boundaries.

## Documentation

| Goal | Guide |
| --- | --- |
| Understand component responsibilities | [Architecture](https://trainstar.github.io/synchro/architecture/overview/) |
| Assign private and shared data | [Scope modeling](https://trainstar.github.io/synchro/architecture/scope-modeling/) |
| Bundle an initial SQLite database | [Portable seeds](https://trainstar.github.io/synchro/architecture/portable-seeds/) |
| Use the client SQL APIs | [Application SQL limits](https://trainstar.github.io/synchro/clients/application-sql/) |
| Apply a group of writes all together or not at all | [Atomic write transactions](https://trainstar.github.io/synchro/clients/application-sql/#atomic-write-transactions) |
| Assign scopes from application data | [Assignment function](https://trainstar.github.io/synchro/architecture/scope-modeling/#assignment-function) |
| Configure and operate the server | [Configuration](https://trainstar.github.io/synchro/operations/configuration/) |
| Implement or inspect protocol behavior | [Wire protocol](https://trainstar.github.io/synchro/spec/01-wire-protocol/) and [client contract](https://trainstar.github.io/synchro/spec/02-client-contract/) |
| Understand validation evidence | [Testing evidence](https://trainstar.github.io/synchro/verification/overview/) |
| Review the changes in each release | [CHANGELOG.md](CHANGELOG.md) |
| Prepare or recover a release | [RELEASE.md](RELEASE.md) |

The server assigns private and shared scopes from identity, grants, and application data. Clients cannot supply arbitrary replication predicates.

## Development and contributions

Run checks through the Makefile. Follow [local development](https://trainstar.github.io/synchro/getting-started/development/) to set up disposable test fixtures and see the [client overview](clients/README.md) for package locations. Keep application data out of integration tests.

Report reproducible problems through [GitHub Issues](https://github.com/trainstar/synchro/issues). Include the version, platform, steps, and expected result. Omit credentials and private data.

Target focused pull requests at the protected `master` branch. Run the applicable Make checks and add an entry under `Unreleased` in `CHANGELOG.md` for changes visible to applications or operators.

## License

[MIT](LICENSE)
