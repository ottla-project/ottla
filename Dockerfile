FROM node:22-bookworm-slim AS web
WORKDIR /web
RUN corepack enable
COPY web/package.json web/pnpm-lock.yaml web/pnpm-workspace.yaml ./
COPY web/codegen/package.json codegen/
# The client is generated and committed; the build needs no codegen.
RUN pnpm install --frozen-lockfile --filter ottla-web
COPY web ./
RUN pnpm build

FROM rust:1-bookworm AS build
# aws-lc-sys (rustls) builds with cmake.
RUN apt-get update && apt-get install -y --no-install-recommends cmake && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY --from=web /web/dist web/dist
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/src/target \
    cargo build --release --locked -p ottla-server && cp target/release/ottla /ottla

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /ottla /usr/local/bin/ottla
ENV OTTLA_CONFIG=/etc/ottla/ottla.toml
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/ottla"]
