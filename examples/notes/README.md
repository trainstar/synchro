# Synchro Quickstart: Two-Client Notes Demo

Run a local PostgreSQL 18 + `synchro_pg` + `synchrod-pg` stack and synchronize two independent SQLite clients in under five minutes.

## Prerequisites

- Git
- Docker with Docker Compose v2

No local Rust, Go, or PostgreSQL installation is required.

## 1. Start PostgreSQL and synchrod-pg

From the repository root:

```bash
docker compose up -d --build
```

Wait until both services report healthy:

```bash
docker compose ps
```

The PostgreSQL container initializes `synchro_notes`, loads `synchro_pg`, creates `public.notes`, registers the table in each user's personal scope (`user:<sub_claim>`), and starts the WAL materialization worker automatically.

## 2. Run the two-client sync demo

```bash
docker compose --profile demo run --rm demo
```

This starts two independent local SQLite clients (`client_a.sqlite` and `client_b.sqlite`) and exercises:

1. `POST /sync/connect` and `POST /sync/rebuild` into local SQLite.
2. Real-time `GET /sync/events` SSE wakeups backed by PostgreSQL `LISTEN/NOTIFY`.
3. `POST /sync/push` from Client A triggering an immediate `invalidate` wakeup and `POST /sync/pull` convergence on Client B.
4. An offline edit on Client A racing with an online edit on Client B, demonstrating server-side compare-and-swap conflict detection and convergence.

## 3. Reset or tear down

Stop containers while preserving the PostgreSQL volume:

```bash
docker compose down
```

Stop containers and wipe the PostgreSQL volume so `examples/notes/init.sql` runs fresh next time:

```bash
docker compose down -v
```
