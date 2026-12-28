# Stage 1: Build web UI
FROM node:24-alpine AS web-builder
WORKDIR /app/web
RUN corepack enable && corepack prepare pnpm@latest --activate
COPY web/package.json web/pnpm-lock.yaml* ./
RUN pnpm install --frozen-lockfile || pnpm install
COPY web/ ./
RUN pnpm build

# Stage 2: Build Rust workspace
FROM rust:1-bookworm AS rust-builder
WORKDIR /app
COPY Cargo.toml Cargo.lock* ./
COPY crates ./crates
RUN cargo build --release --bin soundex-api --bin soundex-ingest

# Stage 3: Minimal runtime
FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=rust-builder /app/target/release/soundex-api /usr/local/bin/soundex-api
COPY --from=rust-builder /app/target/release/soundex-ingest /usr/local/bin/soundex-ingest
COPY --from=web-builder /app/web/dist /app/web/dist
COPY crates/soundex-db/migrations /app/migrations
EXPOSE 8080
CMD ["soundex-api"]
