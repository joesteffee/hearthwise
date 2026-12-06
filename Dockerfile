# syntax=docker/dockerfile:1
FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY vendor ./vendor
COPY src ./src
# src/web.rs embeds the UI with include_str!("../static/..."), so the assets
# must be present at build time or the lib fails to compile.
COPY static ./static
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates libssl3 \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/hearthwise /usr/local/bin/hearthwise
EXPOSE 3000 3001 51826
VOLUME /data
CMD ["hearthwise", "serve", "--config", "/etc/hearthwise/hearthwise.yaml"]
