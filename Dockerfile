FROM rust:1.99.1-slim-trixie AS builder

WORKDIR /build

# Build dependencies first so source-only changes reuse this layer.
COPY Cargo.toml Cargo.lock ./
RUN mkdir src \
    && echo 'fn main() {}' > src/main.rs \
    && touch src/lib.rs \
    && cargo build --release --locked \
    && rm -rf src target/release/dev-events-hosted-git-publisher* \
        target/release/deps/dev_events_hosted_git_publisher* \
        target/release/.fingerprint/dev-events-hosted-git-publisher-*

COPY src ./src
RUN cargo build --release --locked

FROM debian:trixie-20261123-slim

ARG VERSION=dev
LABEL org.opencontainers.image.title="dev-events-hosted-git-publisher" \
      org.opencontainers.image.description="Publishes hosted Git push and pull-request events to MQTT" \
      org.opencontainers.image.source="https://github.com/madrigal-eschat/dev-events-hosted-git-publisher" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.licenses="Apache-2.0"

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin publisher \
    && mkdir /data \
    && chown publisher:publisher /data

COPY --from=builder /build/target/release/dev-events-hosted-git-publisher /usr/local/bin/dev-events-hosted-git-publisher

USER publisher
WORKDIR /data
VOLUME /data
EXPOSE 8080

# Mount the configuration at /etc/dev-events/config.toml.
ENTRYPOINT ["dev-events-hosted-git-publisher"]
CMD ["--config", "/etc/dev-events/config.toml"]
