# SovereignDNA Phase-4 LIVE FL node — deployable container image.
# Multi-stage: compile the std+serde node/broker, ship a slim runtime.
# SYNTHETIC DATA ONLY. No GPL `rings` crate is linked (process-separation boundary).
#
# Build:  docker build -t fl-node:0.1.0 .
# Broker: docker run -p 8645:8645 fl-node:0.1.0 broker 0.0.0.0:8645
# Node:   docker run -e FL_BROKER=<broker-ip>:8645 -e FL_NODE_INDEX=1 -e FL_NODES=3 fl-node:0.1.0 node

# ---- builder ----
FROM rust:1.83-slim-bookworm AS builder
WORKDIR /build
# Cache deps first
COPY Cargo.toml ./
RUN mkdir -p src/bin \
 && echo 'fn main(){}' > src/bin/broker.rs \
 && echo 'fn main(){}' > src/bin/node.rs \
 && echo '' > src/lib.rs \
 && cargo build --release 2>/dev/null || true
# Real sources
COPY src ./src
# touch: copied sources can carry mtimes OLDER than the stub-stage artifacts
# (e.g. via `gcloud builds submit` tarballs), which makes cargo skip rebuilding
# the bins and ship the `fn main(){}` stubs. Force-dirty them.
RUN touch src/lib.rs src/bin/*.rs \
 && cargo build --release --bins \
 && cargo test --release --lib

# ---- runtime ----
FROM debian:bookworm-slim AS runtime
RUN useradd -r -u 10001 flnode
WORKDIR /app
COPY --from=builder /build/target/release/broker /usr/local/bin/broker
COPY --from=builder /build/target/release/node   /usr/local/bin/node
# Small dispatcher: first arg selects the binary.
COPY --from=builder /build/target/release/broker /usr/local/bin/broker
USER flnode
EXPOSE 8645
# Default to broker; override CMD with `node` + FL_* env for a participant.
ENTRYPOINT ["/bin/sh","-c","exec /usr/local/bin/\"$0\" \"$@\""]
CMD ["broker", "0.0.0.0:8645"]
