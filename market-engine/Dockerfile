FROM rust:1.89.0-bookworm@sha256:948f9b08a66e7fe01b03a98ef1c7568292e07ec2e4fe90d88c07bb14563c84ff AS builder

WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --locked --release --bin market-engine \
    && strip /build/target/release/market-engine

FROM debian:bookworm-slim@sha256:88200866dfff7ea7f5cbcb6ec7c8a701889efe6fe859fe64d6990e4b07ea4171 AS runtime

RUN apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 gatequant \
    && useradd --no-create-home --uid 10002 --gid 10001 --shell /usr/sbin/nologin marketengine \
    && install -d -o 10002 -g 10001 -m 0750 /run/gate-quant

COPY --from=builder /build/target/release/market-engine /usr/local/bin/market-engine

ENV MARKET_ENGINE_SOCKET_PATH=/run/gate-quant/market-engine.sock
USER 10002:10001
ENTRYPOINT ["/usr/local/bin/market-engine"]
