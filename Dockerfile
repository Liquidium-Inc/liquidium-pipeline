# syntax=docker/dockerfile:1.7
FROM lukemathwalker/cargo-chef:0.1.78-rust-1-alpine AS chef

RUN apk add --no-cache musl-dev pkgconfig openssl-dev sqlite-dev

WORKDIR /app

FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY core ./core
COPY connectors ./connectors
COPY commons ./commons
COPY pipeline ./pipeline
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
ARG TARGETARCH
ENV RUSTFLAGS="-C target-feature=-crt-static"

COPY --from=planner /app/recipe.json recipe.json
RUN --mount=type=cache,id=cargo-registry-${TARGETARCH},target=/usr/local/cargo/registry \
    --mount=type=cache,id=cargo-git-${TARGETARCH},target=/usr/local/cargo/git \
    cargo chef cook --locked --release --package liquidium-pipeline --features plain-logs --recipe-path recipe.json

COPY Cargo.toml Cargo.lock ./
COPY core ./core
COPY connectors ./connectors
COPY commons ./commons
COPY pipeline ./pipeline
RUN --mount=type=cache,id=cargo-registry-${TARGETARCH},target=/usr/local/cargo/registry \
    --mount=type=cache,id=cargo-git-${TARGETARCH},target=/usr/local/cargo/git \
    cargo build --locked --release -p liquidium-pipeline --features plain-logs

FROM alpine:3.24

LABEL org.opencontainers.image.source=https://github.com/Liquidium-Inc/liquidium-pipeline

RUN apk add --no-cache ca-certificates libc6-compat openssl libgcc sqlite-libs \
    && adduser -D liquidator \
    && mkdir -p /data /secrets \
    && chown liquidator:liquidator /data /secrets

COPY --from=builder --chown=liquidator:liquidator /app/target/release/liquidator /usr/local/bin/liquidator

USER liquidator
WORKDIR /data

ENV DB_PATH=/data/wal.db \
    MNEMONIC_FILE=/secrets/key

ENTRYPOINT ["liquidator"]
