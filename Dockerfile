# Stage 1: Build web UI
FROM node:24-alpine AS web-builder
WORKDIR /app
RUN corepack enable && corepack prepare pnpm@latest --activate
COPY package.json pnpm-workspace.yaml pnpm-lock.yaml* ./
COPY apps/web/package.json ./apps/web/
RUN pnpm install --frozen-lockfile || pnpm install
COPY apps/web ./apps/web
RUN pnpm --filter @soundex/web build

# Stage 2: Build Rust workspace
FROM rust:1-bookworm AS rust-builder
WORKDIR /app
COPY Cargo.toml Cargo.lock* ./
COPY apps/api ./apps/api
COPY apps/ingest ./apps/ingest
COPY packages ./packages
RUN cargo build --release --bin soundex-api --bin soundex-ingest

# Stage 3: Minimal runtime
FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=rust-builder /app/target/release/soundex-api /usr/local/bin/soundex-api
COPY --from=rust-builder /app/target/release/soundex-ingest /usr/local/bin/soundex-ingest
COPY --from=web-builder /app/apps/web/dist /app/apps/web/dist
COPY packages/db/migrations /app/migrations
EXPOSE 8080
CMD ["soundex-api"]
