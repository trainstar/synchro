# Multi-stage PostgreSQL + synchro_pg extension image.
# Supports PG_MAJOR=16, 17, or 18 on linux/amd64 and linux/arm64.
ARG PG_MAJOR=18

FROM postgres:${PG_MAJOR}-bookworm AS builder
ARG PG_MAJOR
ARG CARGO_PGRX_VERSION=0.17.0

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    clang \
    curl \
    libclang-dev \
    pkg-config \
    postgresql-server-dev-${PG_MAJOR} \
    && rm -rf /var/lib/apt/lists/*

ENV RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/usr/local/cargo \
    PATH=/usr/local/cargo/bin:$PATH

RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
    | sh -s -- -y --profile minimal --default-toolchain stable \
    && cargo install --locked cargo-pgrx --version "${CARGO_PGRX_VERSION}" \
    && cargo pgrx init --pg${PG_MAJOR}="/usr/lib/postgresql/${PG_MAJOR}/bin/pg_config"

WORKDIR /src
COPY extensions ./extensions

WORKDIR /src/extensions/synchro-pg
RUN cargo pgrx package \
    --pg-config "/usr/lib/postgresql/${PG_MAJOR}/bin/pg_config" \
    --no-default-features \
    --features "pg${PG_MAJOR}" \
    --out-dir /staging

FROM postgres:${PG_MAJOR}-bookworm AS runtime
ARG PG_MAJOR

COPY --from=builder /staging/usr/lib/postgresql/${PG_MAJOR}/lib/ /usr/lib/postgresql/${PG_MAJOR}/lib/
COPY --from=builder /staging/usr/share/postgresql/${PG_MAJOR}/extension/ /usr/share/postgresql/${PG_MAJOR}/extension/

LABEL org.opencontainers.image.title="synchro-postgres" \
      org.opencontainers.image.description="PostgreSQL with the synchro_pg offline-first sync extension"
