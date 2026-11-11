FROM rust:1-slim-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock chainbell.example.toml ./
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked \
    && cp target/release/chainbell /chainbell \
    && mkdir /data

# Distroless: no shell, no package manager, runs as an unprivileged user.
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder /chainbell /usr/local/bin/chainbell
COPY --from=builder --chown=nonroot:nonroot /data /data
ENV CHAINBELL_DB=/data/chainbell.db \
    CHAINBELL_BIND=0.0.0.0:8080
VOLUME /data
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s \
    CMD ["/usr/local/bin/chainbell", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/chainbell"]
