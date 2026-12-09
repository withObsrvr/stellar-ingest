FROM golang:1.26.11-bookworm@sha256:ea47ee45f1284d60f9cc09cb2c3bb4f508c256b640bd8bb30342ff13d1adcb52 AS builder

# Install build dependencies (CGO required for DuckDB)
RUN apt-get update && apt-get install -y --no-install-recommends \
    git make gcc g++ && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /build

# Copy go module files first for layer caching
COPY go.mod go.sum ./
RUN GOWORK=off go mod download

# Copy source code
COPY . .

# Build binary with version from build arg. The legacy executable name is the
# same program under a transitional alias; see docs/compatibility.md.
ARG VERSION=dev
ARG BUILD_DATE=""
RUN CGO_ENABLED=1 GOWORK=off go build -trimpath -ldflags "-X github.com/withObsrvr/stellar-ingest/internal/domain.Version=${VERSION} -X github.com/withObsrvr/stellar-ingest/internal/domain.BuildDate=${BUILD_DATE}" -o stellar-ingest ./cmd/stellar-ingest && \
    cp stellar-ingest stellar-history-loader

FROM debian:bookworm-slim

# BUILD-4: an image must say where it came from, so a running container can be
# traced back to a commit without guessing from a tag.
ARG VERSION=dev
# REVISION falls back to VERSION, which every build here already sets to the
# commit. Defaulting it to a literal "unknown" meant a plain `docker build`
# -- which is what CI runs -- produced an image whose revision annotation
# named no commit at all, and BUILD-4 exists precisely so a running container
# can be traced back to one.
ARG REVISION=
LABEL org.opencontainers.image.source="https://github.com/withObsrvr/stellar-ingest" \
      org.opencontainers.image.revision="${REVISION:-${VERSION}}" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.title="stellar-ingest" \
      org.opencontainers.image.description="Stellar ledger ingestion: acquire, decode Bronze, validate, publish" \
      org.opencontainers.image.licenses="Apache-2.0"

# Install runtime dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates tzdata && \
    rm -rf /var/lib/apt/lists/*

# Create non-root user
RUN groupadd -g 1000 stellar && \
    useradd -u 1000 -g stellar -s /bin/bash -m stellar

WORKDIR /app

# Copy both executable names
COPY --from=builder /build/stellar-ingest /usr/local/bin/stellar-ingest
COPY --from=builder /build/stellar-history-loader /usr/local/bin/stellar-history-loader

# Bronze DDL, referenced by --ducklake-schema-sql
# Both SQL files, from internal/adapters where they live beside the code that
# embeds them. The views file was never copied here; it is needed for the same
# reason the schema is.
COPY --from=builder /build/internal/adapters/v3_bronze_schema.sql /app/v3_bronze_schema.sql
COPY --from=builder /build/internal/adapters/v3_bronze_views.sql /app/v3_bronze_views.sql

# Create output directory
RUN mkdir -p /data/output && chown -R stellar:stellar /app /data

USER stellar

ENTRYPOINT ["stellar-ingest"]
