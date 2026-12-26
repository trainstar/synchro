# Multi-stage synchrod-pg sync adapter image (linux/amd64 and linux/arm64).
FROM golang:1.25-bookworm AS builder

WORKDIR /src/api/go
COPY api/go/go.mod api/go/go.sum ./
RUN go mod download

COPY api/go/ ./
ARG TARGETOS=linux
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/synchrod-pg ./cmd/synchrod-pg

FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home --shell /usr/sbin/nologin synchro

COPY --from=builder /out/synchrod-pg /usr/local/bin/synchrod-pg

USER synchro
EXPOSE 8080

HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=12 \
    CMD curl -fsS http://127.0.0.1:8080/ready || exit 1

ENTRYPOINT ["/usr/local/bin/synchrod-pg"]
