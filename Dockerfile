FROM rust:1-slim-bookworm AS build
WORKDIR /src
RUN apt-get update && apt-get install -y --no-install-recommends build-essential \
    && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked --jobs 1

FROM ghcr.io/olluorg/tg-media-bot:latest
LABEL org.opencontainers.image.source="https://github.com/olluorg/nanochaudio"
COPY --from=build /src/target/release/sleep-bot /usr/local/bin/sleep-bot
ENTRYPOINT ["/usr/local/bin/sleep-bot"]
CMD ["/data/config.json"]
