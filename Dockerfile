FROM rust:1-slim-bookworm AS builder

WORKDIR /src

ARG CARGO_BUILD_JOBS=4

# Build manifests first to cache dependency compilation where possible
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN --mount=type=cache,id=jocko-compat-registry,target=/usr/local/cargo/registry \
    cargo build --locked --release -j "$CARGO_BUILD_JOBS" -p jocko && \
    cp /src/target/release/jocko /usr/local/bin/jocko

FROM debian:bookworm-slim

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates curl && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /usr/local/bin/jocko /usr/local/bin/jocko

EXPOSE 9092 9093 9095
VOLUME ["/var/lib/jocko"]

ENTRYPOINT ["jocko"]
CMD ["broker", "--data-dir", "/var/lib/jocko", "--bootstrap"]
