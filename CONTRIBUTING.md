# Contributing to Synchro

Thank you for contributing to Synchro. We keep the codebase direct, fast, and easy to verify.

## Quick Local Setup

Start PostgreSQL 18 with `synchro_pg`, `synchrod-pg`, and the two-client Notes demo using Docker:

```sh
docker compose up -d --build
docker compose --profile demo run --rm demo
```

See [examples/notes/README.md](examples/notes/README.md) for details.

## Common Verification Commands

Run `make help` for the full list of common targets. The primary local checks are:

| Area | Command |
| --- | --- |
| PostgreSQL extension (Rust / `pgrx`) | `make lint-rust test-rust` |
| PostgreSQL 16/17/18 compile check | `make test-pg-compat` |
| Go adapter (`synchrod-pg`) | `make lint-go test-adapter` |
| Kotlin SDK (Android / Robolectric) | `make test-kotlin-unit` |
| Swift SDK (macOS / Swift 6) | `make test-swift-unit` |
| React Native SDK | `make lint-rn test-rn-unit` |
| Docs & wire contract checks | `make audit-docs test-docs-contract` |

## Branch and Pull Request Workflow

1. Create a short-lived branch from `master`.
2. Make focused changes with tests covering the behavior or bug fix.
3. Run the relevant local lint and test targets before opening a PR.
4. Target your pull request at `master` and fill in the PR template concisely.
5. Add a user-facing note under `## [Unreleased]` in `CHANGELOG.md` for observable behavior changes.

## Design Principles

- **Keep it simple**: prefer clear, direct code and PostgreSQL-native primitives over unnecessary abstraction layers.
- **No skipped tests**: keep test suites deterministic and passing with zero skipped assertions.
- **Contract parity**: changes affecting wire protocol, integrity digests, or client state machines must update the specification docs under `docs/src/content/docs/spec/` and pass `make test-docs-contract`.
