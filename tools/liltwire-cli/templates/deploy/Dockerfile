# syntax=docker/dockerfile:1.20
FROM rust:1.100.1-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake && rm -rf /var/lib/apt/lists/*
# Keep the source allowlist in sync with the named context in DEPLOY.md.
COPY --parents --from=liltwire /Cargo.toml /crates/*/Cargo.toml /crates/*/build.rs /crates/*/proto/*.proto \
    /crates/*/src/*.rs /crates/*/src/*/*.rs /crates/liltwire-adapters/src/online/leases.lua \
    /crates/*/examples/*.rs /tools/*/Cargo.toml /tools/*/src/*.rs /framework/
WORKDIR /game
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
ARG GAME_FEATURES=""
RUN sed -i 's|^liltwire-app = .*|liltwire-app = { path = "/framework/crates/liltwire-app" }|' Cargo.toml \
    && cargo build --locked --release --bins -j 4 --features "$GAME_FEATURES" \
    && mkdir /out \
    && for bin in play monolith gateway world; do \
         if [ -f "target/release/$bin" ]; then install "target/release/$bin" /out/; fi; \
       done

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/* && mkdir -p /game/config
WORKDIR /game
COPY --from=build /out/ /usr/local/bin/
COPY game.toml rules.toml ./
USER 10001:10001
STOPSIGNAL SIGINT
CMD ["play"]
