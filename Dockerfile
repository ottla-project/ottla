FROM node:22-bookworm-slim@sha256:bb1bfa8eeb0ecbb463fc52f1b689d147b73f53cc57ab6cf0d22eb27504e27070 AS web
WORKDIR /web
RUN corepack enable
COPY web/package.json web/pnpm-lock.yaml web/pnpm-workspace.yaml ./
COPY web/codegen/package.json codegen/
# The client is generated and committed; the build needs no codegen.
RUN pnpm install --frozen-lockfile --filter ottla-web
COPY web ./
RUN pnpm build

FROM rust:1-bookworm@sha256:e8e9a26557403bec5a37ba8b0c3f57ec0992f984ade7dee820071ab418a86b85 AS rust

FROM rust AS tools
RUN cargo install --locked --features cli cargo-about@0.9.3 && cargo install --locked cargo-auditable@0.7.8

FROM rust AS build
# aws-lc-sys (rustls) builds with cmake; jq writes the notices.
RUN apt-get update && apt-get install -y --no-install-recommends cmake jq && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY --from=tools /usr/local/cargo/bin/cargo-about /usr/local/cargo/bin/cargo-auditable /usr/local/cargo/bin/
COPY Cargo.toml Cargo.lock about.toml about.hbs ./
COPY scripts scripts
COPY crates crates
COPY --from=web /web/dist web/dist
# The crate list that cargo auditable leaves in the binary is what image scanners and the SBOM read.
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/src/target \
    cargo auditable build --release --locked -p ottla-server && cp target/release/ottla /ottla && \
    scripts/notices.sh > /THIRD_PARTY_LICENSES

FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f
COPY --from=build /ottla /usr/local/bin/ottla
COPY LICENSE /usr/share/doc/ottla/LICENSE
COPY --from=build /THIRD_PARTY_LICENSES /usr/share/doc/ottla/THIRD_PARTY_LICENSES
# By number: Kubernetes cannot tell that a name is not root, and runAsNonRoot refuses it.
USER 65532
ENV OTTLA_CONFIG=/etc/ottla/ottla.toml
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/ottla"]
