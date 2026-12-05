# syntax=docker/dockerfile:1
FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY vendor ./vendor
COPY src ./src
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates libssl3 \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/hearthwise /usr/local/bin/hearthwise
EXPOSE 3000 3001 51826
VOLUME /data
CMD ["hearthwise", "serve", "--config", "/etc/hearthwise/hearthwise.yaml"]
